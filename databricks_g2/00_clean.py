# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Limpieza (Grupo 2 · Mora de créditos)
# MAGIC Borra todas las tablas del pipeline para volver a ejecutarlo desde cero.
# MAGIC Es un notebook auxiliar: los notebooks 01, 02 y 03 ya recrean sus propias tablas.
# MAGIC
# MAGIC **Parámetros (widgets):** `catalogo`, `prefijo`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "g2_catalog", "Catálogo")
dbutils.widgets.text("prefijo", "mro", "Prefijo de tablas")

my_catalog = dbutils.widgets.get("catalogo").strip()
my_prefix = dbutils.widgets.get("prefijo").strip()

# COMMAND ----------

tablas = [
    f'{my_catalog}.bronze.{my_prefix}_agencies',
    f'{my_catalog}.bronze.{my_prefix}_loans',
    f'{my_catalog}.bronze.{my_prefix}_installments',
    f'{my_catalog}.bronze.{my_prefix}_payments',
    f'{my_catalog}.silver.{my_prefix}_agencias',
    f'{my_catalog}.silver.{my_prefix}_creditos',
    f'{my_catalog}.silver.{my_prefix}_cuotas',
    f'{my_catalog}.silver.{my_prefix}_pagos',
    f'{my_catalog}.gold.{my_prefix}_recaudacion_agencia',
    f'{my_catalog}.gold.{my_prefix}_cartera_agencia',
]

# COMMAND ----------

for t in tablas:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
    print(f"Eliminada (si existía): {t}")
