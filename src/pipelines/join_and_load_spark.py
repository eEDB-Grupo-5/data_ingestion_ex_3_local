import logging
from src import config
from src.spark_connection import get_spark_session

import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, DoubleType

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

def run():
    logger.info("--- Running Final Join and Load ETL ---")

    spark = get_spark_session(app_name="JoinAndLoadETL")

    # Read trusted data from S3
    bancos = spark.read.parquet(f"s3a://{config.S3_BUCKET}/trust-data/bancos/bancos.parquet").alias("bancos")
    empregados = spark.read.parquet(f"s3a://{config.S3_BUCKET}/trust-data/empregados/empregados.parquet").alias("empregados")
    reclamacoes = spark.read.parquet(f"s3a://{config.S3_BUCKET}/trust-data/reclamacoes/reclamacoes.parquet").alias("reclamacoes")

    # First join: bancos x empregados on CNPJ
    df_bancos_empregados_1 = bancos.join(
        empregados,
        F.col("bancos.CNPJ") == F.col("empregados.CNPJ"),
        how="left"
    ).select(
        F.col("bancos.SEGMENTO"),
        F.col("bancos.CNPJ"),
        F.col("bancos.NOME"),
        F.col("empregados.EMPLOYER_NAME"),
        F.col("empregados.REVIEWS_COUNT"),
        F.col("empregados.CULTURE_COUNT"),
        F.col("empregados.SALARIES_COUNT"),
        F.col("empregados.BENEFITS_COUNT"),
        F.col("empregados.EMPLOYERWEBSITE"),
        F.col("empregados.EMPLOYERHEADQUARTERS"),
        F.col("empregados.EMPLOYERFOUNDED"),
        F.col("empregados.EMPLOYERINDUSTRY"),
        F.col("empregados.EMPLOYERREVENUE"),
        F.col("empregados.URL"),
        F.col("empregados.GERAL"),
        F.col("empregados.CULTURA_E_VALORES"),
        F.col("empregados.DIVERSIDADE_E_INCLUSAO"),
        F.col("empregados.QUALIDADE_DE_VIDA"),
        F.col("empregados.ALTA_LIDERANCA"),
        F.col("empregados.REMUNERACAO_E_BENEFICIOS"),
        F.col("empregados.OPORTUNIDADES_DE_CARREIRA"),
        F.col("empregados.RECOMENDAM_PARA_OUTRAS_PESSOAS"),
        F.col("empregados.PERSPECTIVA_POSITIVA_DA_EMPRESA"),
        F.col("empregados.MATCH_PERCENT")
    )

    # Second join: bancos x empregados on SEGMENTO and NOME
    df_bancos_empregados_2 = bancos.join(
        empregados,
        (F.col("bancos.SEGMENTO") == F.col("empregados.SEGMENTO")) & (F.col("bancos.NOME") == F.col("empregados.NOME")),
        how="left"
    ).select(
        F.col("bancos.SEGMENTO"),
        F.col("bancos.CNPJ"),
        F.col("bancos.NOME"),
        F.col("empregados.EMPLOYER_NAME"),
        F.col("empregados.REVIEWS_COUNT"),
        F.col("empregados.CULTURE_COUNT"),
        F.col("empregados.SALARIES_COUNT"),
        F.col("empregados.BENEFITS_COUNT"),
        F.col("empregados.EMPLOYERWEBSITE"),
        F.col("empregados.EMPLOYERHEADQUARTERS"),
        F.col("empregados.EMPLOYERFOUNDED"),
        F.col("empregados.EMPLOYERINDUSTRY"),
        F.col("empregados.EMPLOYERREVENUE"),
        F.col("empregados.URL"),
        F.col("empregados.GERAL"),
        F.col("empregados.CULTURA_E_VALORES"),
        F.col("empregados.DIVERSIDADE_E_INCLUSAO"),
        F.col("empregados.QUALIDADE_DE_VIDA"),
        F.col("empregados.ALTA_LIDERANCA"),
        F.col("empregados.REMUNERACAO_E_BENEFICIOS"),
        F.col("empregados.OPORTUNIDADES_DE_CARREIRA"),
        F.col("empregados.RECOMENDAM_PARA_OUTRAS_PESSOAS"),
        F.col("empregados.PERSPECTIVA_POSITIVA_DA_EMPRESA"),
        F.col("empregados.MATCH_PERCENT")
    )

    # Union and deduplicate
    df_bancos_empregados = df_bancos_empregados_1.unionByName(df_bancos_empregados_2).dropDuplicates()
    df_bancos_empregados = df_bancos_empregados.alias("bemp")

    # Filter reclamacoes where CNPJ_IF is not empty
    df_reclamacoes = reclamacoes.filter(F.col("reclamacoes.CNPJ_IF").isNotNull() & (F.col("reclamacoes.CNPJ_IF") != ""))

    # --- Adapt the cast for numeric columns ---
    cast_columns = {
        "ANO": IntegerType(),
        "TRIMESTRE": IntegerType(),
        "INDICE": DoubleType(),
        "QUANTIDADE_DE_RECLAMACOES_REGULADAS_PROCEDENTES": IntegerType(),
        "QUANTIDADE_DE_RECLAMACOES_REGULADAS_OUTRAS": IntegerType(),
        "QUANTIDADE_DE_RECLAMACOES_NAO_REGULADAS": IntegerType(),
        "QUANTIDADE_TOTAL_DE_RECLAMACOES": IntegerType(),
        "QUANTIDADE_TOTAL_DE_CLIENTES_CCS_E_SCR": IntegerType(),
        "QUANTIDADE_DE_CLIENTES_CCS": IntegerType(),
        "QUANTIDADE_DE_CLIENTES_SCR": IntegerType(),
    }

    for col, dtype in cast_columns.items():
        if col in df_reclamacoes.columns:
            df_reclamacoes = df_reclamacoes.withColumn(
                col,
                F.when(
                    F.col(f"reclamacoes.{col}").isNotNull() & (F.col(f"reclamacoes.{col}") != ""),
                    F.col(f"reclamacoes.{col}").cast(dtype)
                ).otherwise(None)
            )

    df_reclamacoes = df_reclamacoes.alias("reclamacoes")

    # Final join with aliases and F.col("alias.col_name")
    df_final = df_bancos_empregados.join(
        df_reclamacoes,
        F.col("bemp.CNPJ") == F.col("reclamacoes.CNPJ_IF"),
        how="left"
    ).select(
        F.col("bemp.SEGMENTO"),
        F.col("bemp.CNPJ"),
        F.col("bemp.NOME"),
        F.col("bemp.EMPLOYER_NAME"),
        F.col("bemp.REVIEWS_COUNT"),
        F.col("bemp.CULTURE_COUNT"),
        F.col("bemp.SALARIES_COUNT"),
        F.col("bemp.BENEFITS_COUNT"),
        F.col("bemp.EMPLOYERWEBSITE"),
        F.col("bemp.EMPLOYERHEADQUARTERS"),
        F.col("bemp.EMPLOYERFOUNDED"),
        F.col("bemp.EMPLOYERINDUSTRY"),
        F.col("bemp.EMPLOYERREVENUE"),
        F.col("bemp.URL"),
        F.col("bemp.GERAL"),
        F.col("bemp.CULTURA_E_VALORES"),
        F.col("bemp.DIVERSIDADE_E_INCLUSAO"),
        F.col("bemp.QUALIDADE_DE_VIDA"),
        F.col("bemp.ALTA_LIDERANCA"),
        F.col("bemp.REMUNERACAO_E_BENEFICIOS"),
        F.col("bemp.OPORTUNIDADES_DE_CARREIRA"),
        F.col("bemp.RECOMENDAM_PARA_OUTRAS_PESSOAS"),
        F.col("bemp.PERSPECTIVA_POSITIVA_DA_EMPRESA"),
        F.col("bemp.MATCH_PERCENT"),
        F.col("reclamacoes.ANO"),
        F.col("reclamacoes.TRIMESTRE"),
        F.col("reclamacoes.CATEGORIA"),
        F.col("reclamacoes.TIPO"),
        F.col("reclamacoes.INSTITUICAO_FINANCEIRA"),
        F.col("reclamacoes.INDICE"),
        F.col("reclamacoes.QUANTIDADE_DE_RECLAMACOES_REGULADAS_PROCEDENTES"),
        F.col("reclamacoes.QUANTIDADE_DE_RECLAMACOES_REGULADAS_OUTRAS"),
        F.col("reclamacoes.QUANTIDADE_DE_RECLAMACOES_NAO_REGULADAS"),
        F.col("reclamacoes.QUANTIDADE_TOTAL_DE_RECLAMACOES"),
        F.col("reclamacoes.QUANTIDADE_TOTAL_DE_CLIENTES_CCS_E_SCR"),
        F.col("reclamacoes.QUANTIDADE_DE_CLIENTES_CCS"),
        F.col("reclamacoes.QUANTIDADE_DE_CLIENTES_SCR")
    )

    logger.info(f"Total rows after join: {df_final.count()}")

    destination_path = f"s3a://{config.S3_BUCKET}/delivery-data/joined_data.parquet"
    df_final.write.mode("overwrite").parquet(destination_path)

    logging.info("Loading final report to PostgreSQL...")
    df_final.write \
        .format("jdbc") \
        .option("url", config.POSTGRES_JDBC_CONNECTION) \
        .option("dbtable", "JOINED_EMPREGADOS_BANCOS_RECLAMACOES") \
        .option("user", config.DB_USER) \
        .option("password", config.DB_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    logger.info(f"Saved {df_final.count()} final rows to {destination_path}")

    spark.stop()
