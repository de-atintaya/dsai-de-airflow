# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

# Los catálogos de los dos data products los crea el docente con su solicitud; cada capa Medallion es un esquema.
for cat in [catalog, catalog_aar]:
    for esquema in ["bronze", "silver", "gold"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.{esquema}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.silver.dq_log (
  tabla STRING, filas_entrada BIGINT, filas_validas BIGINT, filas_rechazadas BIGINT, ejecutado_en TIMESTAMP)
""")

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
