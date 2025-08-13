import logging
from src import config
from src.utils import normalize_column_names
from src.spark_connection import get_spark_session

import pyspark.sql.functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

def run():
    logger.info("--- Running Bancos ETL---")

    # Set up Spark with S3 credentials
    spark = get_spark_session(app_name="BancosETL")

    # Read TSV files
    df_bancos = spark.read.csv(
        f"s3a://{config.S3_BUCKET}/raw-data/bancos/*.tsv",
        sep="\t",
        header=True,
        encoding="utf-8"
    )

    # Normalize column names
    normalized_columns = normalize_column_names(df_bancos.columns)
    for old, new in normalized_columns.items():
        df_bancos = df_bancos.withColumnRenamed(old, new)

    # Normalize CNPJ to have 8 digits with leading zeros
    df_bancos = df_bancos.withColumn("CNPJ", F.lpad(F.col("CNPJ").cast("string"), 8, "0"))

    # Remove duplicates
    df_bancos = df_bancos.dropDuplicates()

    # Write directly to S3 as Parquet
    output_path = f"s3a://{config.S3_BUCKET}/trust-data/bancos/bancos.parquet"
    df_bancos.write.mode("overwrite").parquet(output_path)

    df_bancos.write \
        .format("jdbc") \
        .option("url", config.POSTGRES_JDBC_CONNECTION) \
        .option("dbtable", "trust_bancos") \
        .option("user", config.DB_USER) \
        .option("password", config.DB_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    logger.info(f"Bancos ETL complete.")

    spark.stop()
