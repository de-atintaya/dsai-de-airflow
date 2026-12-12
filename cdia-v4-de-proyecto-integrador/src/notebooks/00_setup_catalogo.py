# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup del catálogo y esquemas (Unity Catalog)
# MAGIC
# MAGIC **Pipeline Medallion G1 · Luz del Sur · Clientes Libres y Maxímetros**
# MAGIC
# MAGIC 1. Crea el catálogo `g1_catalog` solo si no existe (`CREATE CATALOG IF NOT EXISTS`).
# MAGIC 2. Crea los esquemas `bronze`, `silver` y `gold` con su `COMMENT`.
# MAGIC 3. Crea las tablas Bronze y Silver desde el DDL versionado (`src/sql`) y re-aplica los
# MAGIC    `COMMENT` de tabla y de **cada columna**, para que Unity Catalog quede siempre alineado
# MAGIC    con el código (gobierno como código).

# COMMAND ----------

import os
import re
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..")))

from g1lds import sql_runner  # noqa: E402
from g1lds.config import get_params  # noqa: E402

params = get_params(dbutils)  # noqa: F821 (dbutils lo inyecta Databricks)
catalog = params["catalog"]
print({k: v for k, v in params.items()})

# COMMAND ----------

# MAGIC %md ## 1. Catálogo

# COMMAND ----------

catalog_exists = spark.sql(f"SHOW CATALOGS LIKE '{catalog}'").count() > 0  # noqa: F821
if catalog_exists:
    print(f"El catálogo {catalog} ya existe: se reutiliza.")
else:
    # En este metastore la creación requiere una ubicación administrada; por eso se ejecuta
    # únicamente cuando el catálogo no existe (la plataforma de datos lo crea por defecto).
    spark.sql(  # noqa: F821
        f"CREATE CATALOG IF NOT EXISTS {catalog} "
        "COMMENT 'Catálogo del Grupo 1: Data Products de medición eléctrica (Clientes Libres y Maxímetros) en arquitectura Medallion.'"
    )
    print(f"Catálogo {catalog} creado.")

# COMMAND ----------

# MAGIC %md ## 2. Esquemas Medallion

# COMMAND ----------

schema_sql = sql_runner.read_sql("00_esquemas.sql")
sql_runner.run_sql(spark, schema_sql, params)  # noqa: F821

# CREATE SCHEMA IF NOT EXISTS no actualiza el comentario de un esquema existente: se re-aplica.
schema_comment = re.compile(r"CREATE\s+SCHEMA\s+IF\s+NOT\s+EXISTS\s+(\S+)\s+COMMENT\s+'((?:[^']|'')*)'", re.IGNORECASE)
for stmt in sql_runner.split_statements(sql_runner.render(schema_sql, params)):
    match = schema_comment.search(stmt)
    if not match:
        continue
    schema_name, comment = match.group(1), match.group(2)
    try:
        spark.sql(f"COMMENT ON SCHEMA {schema_name} IS '{comment}'")  # noqa: F821
        print(f"[COMMENT] {schema_name}")
    except Exception as exc:  # el esquema puede pertenecer a otro integrante del grupo
        print(f"[AVISO] No se pudo comentar {schema_name} (se requiere ser owner): {str(exc).splitlines()[0]}")

# COMMAND ----------

# MAGIC %md ## 3. Tablas Bronze y Silver (DDL + COMMENT por columna)

# COMMAND ----------

total = 0
for ddl_file in ["bronze/01_ddl_bronze.sql", "silver/01_ddl_silver.sql"]:
    ddl = sql_runner.read_sql(ddl_file)
    sql_runner.run_sql(spark, ddl, params)  # noqa: F821
    total += sql_runner.sync_comments(spark, ddl, params)  # noqa: F821
print(f"Comentarios aplicados (tablas + columnas): {total}")

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {catalog}.{params['silver_schema']}"))  # noqa: F821
