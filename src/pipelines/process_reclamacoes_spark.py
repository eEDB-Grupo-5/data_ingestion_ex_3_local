import logging
from src import config
from src.utils import normalize_column_names
from src.spark_connection import get_spark_session
import pyspark.sql.functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

logger = logging.getLogger(__name__)

def run():
    logger.info("--- Running Reclamacoes ETL ---")

    # Set up Spark with S3 credentials
    spark = get_spark_session(app_name="ReclamacoesETL")
    df_reclamacoes = spark.read.csv(
        f"s3a://{config.S3_BUCKET}/raw-data/reclamacoes/*.csv", 
        sep=';',
        header=True,
        encoding='iso-8859-1'
    )

    normalized_columns = normalize_column_names(df_reclamacoes.columns)
    for old, new in normalized_columns.items():
        df_reclamacoes = df_reclamacoes.withColumnRenamed(old, new)

    logger.info(f"Columns after normalization: {df_reclamacoes.columns}")

    df_reclamacoes = df_reclamacoes \
    .withColumn(
        "CNPJ_IF",
        F.when(F.trim(F.col("CNPJ_IF")) != "", F.lpad(F.col("CNPJ_IF").cast("string"), 8, "0")).otherwise(None)
    ).withColumn(
        "QUANTIDADE_DE_CLIENTES_CCS",
        F.when(F.trim(F.col("QUANTIDADE_DE_CLIENTES_CCS")) != "", F.col("QUANTIDADE_DE_CLIENTES_CCS").cast("int")).otherwise(None)
    ).withColumn(
        "QUANTIDADE_DE_CLIENTES_SCR",
        F.when(F.trim(F.col("QUANTIDADE_DE_CLIENTES_SCR")) != "", F.col("QUANTIDADE_DE_CLIENTES_SCR").cast("int")).otherwise(None)
    ).withColumn(
        "QUANTIDADE_TOTAL_DE_CLIENTES_CCS_E_SCR",
        F.when(F.trim(F.col("QUANTIDADE_TOTAL_DE_CLIENTES_CCS_E_SCR")) != "", F.col("QUANTIDADE_TOTAL_DE_CLIENTES_CCS_E_SCR").cast("int")).otherwise(None)
    )

    df_reclamacoes = df_reclamacoes.dropDuplicates()

    output_path = f"s3a://{config.S3_BUCKET}/trust-data/reclamacoes/reclamacoes.parquet"
    df_reclamacoes.write.mode("overwrite").parquet(output_path)

    df_reclamacoes.write \
        .format("jdbc") \
        .option("url", config.POSTGRES_JDBC_CONNECTION) \
        .option("dbtable", "trust_reclamacoes") \
        .option("user", config.DB_USER) \
        .option("password", config.DB_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()


    logger.info(f"Reclamacoes ETL complete.")

    spark.stop()
