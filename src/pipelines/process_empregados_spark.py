import logging

from src import config
from src.utils import normalize_column_names
from src.spark_connection import get_spark_session
import pyspark.sql.functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

logger = logging.getLogger(__name__)
 
def run():
    logger.info("--- Running Empregados ETL ---")

    # Set up Spark with S3 credentials
    spark = get_spark_session(app_name="EmpregadosETL")

    df_empregados = spark.read.csv(
        f"s3a://{config.S3_BUCKET}/raw-data/empregados/glassdoor_consolidado_join_match_v2.csv", 
        sep='|',
        header=True,
        encoding='utf8'
    )

    # Normalize column names
    normalized_columns = normalize_column_names(df_empregados.columns)
    for old, new in normalized_columns.items():
        df_empregados = df_empregados.withColumnRenamed(old, new)


    df_empregados_less = spark.read.csv(
        f"s3a://{config.S3_BUCKET}/raw-data/empregados/glassdoor_consolidado_join_match_less_v2.csv", 
        sep='|',
        header=True,
        encoding='utf8'
    )

    # Normalize column names
    normalized_columns = normalize_column_names(df_empregados_less.columns)
    for old, new in normalized_columns.items():
        df_empregados_less = df_empregados_less.withColumnRenamed(old, new)

    df_empregados_complete = df_empregados.unionByName(df_empregados_less, allowMissingColumns=True)

    # Normalize CNPJ to have 8 digits with leading zeros
    df_empregados_complete = df_empregados_complete.withColumn("CNPJ", F.lpad(F.col("CNPJ").cast("string"), 8, "0"))

    # remove duplicates
    df_empregados_complete = df_empregados_complete.dropDuplicates()

    # Write directly to S3 as Parquet
    output_path = f"s3a://{config.S3_BUCKET}/trust-data/empregados/empregados.parquet"
    df_empregados_complete.write.mode("overwrite").parquet(output_path)

    df_empregados_complete.write \
        .format("jdbc") \
        .option("url", config.POSTGRES_JDBC_CONNECTION) \
        .option("dbtable", "trust_empregados") \
        .option("user", config.DB_USER) \
        .option("password", config.DB_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    logger.info(f"Empregados ETL complete.")

    spark.stop()
