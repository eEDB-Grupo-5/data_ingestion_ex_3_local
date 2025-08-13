from src import config
from pyspark.sql import SparkSession

def get_spark_session(app_name: str ="DefaultSparkApp") -> SparkSession:
    """
    Returns a SparkSession configured for S3 access using credentials from config.
    """
    s3_jars = [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262"
    ]

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.access.key", config.STORAGE_OPTIONS["aws_access_key_id"])
        .config("spark.hadoop.fs.s3a.secret.key", config.STORAGE_OPTIONS["aws_secret_access_key"])
        .config("spark.hadoop.fs.s3a.endpoint", config.STORAGE_OPTIONS["aws_endpoint_url"])
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.parquet.mergeSchema", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.jars.packages", ",".join(s3_jars))
        .config("spark.jars", "/opt/airflow/jars/postgresql-42.7.7.jar")
    )

    return builder.getOrCreate()
