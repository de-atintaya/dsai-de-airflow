# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze · Ingesta cruda desde ADLS Gen2
# MAGIC
# MAGIC Lee un CSV de la zona Raw (`raw/airflow/G1/mediciones/fecha_carga=YYYY-MM-DD/`) y lo
# MAGIC carga **sin transformar** en `g1_catalog.bronze`, agregando metadatos de ingesta.
# MAGIC
# MAGIC | Control | Qué hace |
# MAGIC |---|---|
# MAGIC | Separador | Se detecta en la cabecera (`;` Clientes Libres, `,` Maxímetros) |
# MAGIC | Contrato de esquema | Si falta una columna esperada → **ERROR** (no se carga) |
# MAGIC | Evolución de esquema | Columnas nuevas → se agregan a Bronze (`mergeSchema`) con `COMMENT` automático y **ALERTA** |
# MAGIC | Datos mal formados | Se conservan en `_rescued_data` (no se pierde información) |
# MAGIC | Idempotencia | `replaceWhere fecha_carga = …`: reprocesar una fecha no duplica filas |
# MAGIC | Reconciliación | Filas leídas del CSV = filas escritas en Bronze |
# MAGIC
# MAGIC Parámetro de tarea `fuente`: `clientes_libres` o `maximetros`.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..")))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from g1lds import calidad  # noqa: E402
from g1lds.config import FUENTES, fq, get_params, resolver_fecha_carga_raw  # noqa: E402

params = get_params(dbutils, extra={"fuente": "clientes_libres"})  # noqa: F821
fuente = params["fuente"]
if fuente not in FUENTES:
    raise ValueError(f"Fuente desconocida: {fuente}. Opciones: {list(FUENTES)}")
cfg = FUENTES[fuente]

fecha_carga = resolver_fecha_carga_raw(dbutils, params["storage_root"], params["fecha_carga"])  # noqa: F821
archivo = params[cfg["archivo_param"]]
ruta = f"{params['storage_root'].rstrip('/')}/fecha_carga={fecha_carga}/{archivo}"
tabla_bronze = fq(params, "bronze", cfg["tabla_bronze"])
tabla_dq = fq(params, "silver", "dq_resultados")
print(f"Fuente: {fuente}\nArchivo: {ruta}\nDestino: {tabla_bronze}\nfecha_carga: {fecha_carga}")

# COMMAND ----------

# MAGIC %md ## 1. Verificación del archivo y detección de separador / cabecera

# COMMAND ----------

info = dbutils.fs.ls(ruta)  # noqa: F821  (falla si el archivo no existe)
print(f"Tamaño: {info[0].size / 1024 / 1024:,.1f} MB")

linea_cabecera = spark.read.text(ruta).limit(1).collect()[0][0]  # noqa: F821
linea_cabecera = linea_cabecera.lstrip("﻿").strip()
separador = ";" if linea_cabecera.count(";") > linea_cabecera.count(",") else ","
columnas_archivo = [c.strip().strip('"') for c in linea_cabecera.split(separador)]
print(f"Separador detectado: {separador!r} | columnas: {columnas_archivo}")

esperadas = cfg["columnas_esperadas"]
faltantes = [c for c in esperadas if c not in columnas_archivo]
nuevas = [c for c in columnas_archivo if c not in esperadas]

resultados = [
    calidad.resultado(
        "bronze", tabla_bronze, f"B01_COLUMNAS_FALTANTES_{fuente.upper()}",
        "Columnas del contrato de la fuente ausentes en la cabecera del CSV", len(faltantes), "= 0", not faltantes,
    ),
    calidad.resultado(
        "bronze", tabla_bronze, f"B02_EVOLUCION_ESQUEMA_{fuente.upper()}",
        "Columnas nuevas en el CSV (se agregan a Bronze por evolución de esquema)", len(nuevas), "= 0", not nuevas,
        severidad_falla="ALERTA",
    ),
    calidad.resultado(
        "bronze", tabla_bronze, f"B03_SEPARADOR_{fuente.upper()}",
        f"Separador detectado igual al esperado ({cfg['separador_esperado']!r})", 1 if separador == cfg["separador_esperado"] else 0,
        "= 1", separador == cfg["separador_esperado"], severidad_falla="ALERTA",
    ),
]
if faltantes:
    calidad.registrar(spark, tabla_dq, params["run_id"], fecha_carga, resultados)  # noqa: F821
    raise ValueError(f"El CSV no cumple el contrato de columnas. Faltan: {faltantes}")

# COMMAND ----------

# MAGIC %md ## 2. Lectura (todo como STRING) + metadatos de ingesta

# COMMAND ----------

esquema = StructType([StructField(c, StringType(), True) for c in columnas_archivo])
df = (
    spark.read.format("csv")  # noqa: F821
    .option("header", "true")
    .option("sep", separador)
    .option("encoding", "UTF-8")
    .option("mode", "PERMISSIVE")
    .option("rescuedDataColumn", "_rescued_data")
    .schema(esquema)
    .load(ruta)
)
if "_rescued_data" not in df.columns:
    df = df.withColumn("_rescued_data", F.lit(None).cast("string"))

df = (
    df.withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_source_file_modified_at", F.col("_metadata.file_modification_time"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("fecha_carga", F.lit(fecha_carga).cast("date"))
)

# COMMAND ----------

# MAGIC %md ## 3. Escritura idempotente en Bronze (replaceWhere por fecha_carga)

# COMMAND ----------

(
    df.write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"fecha_carga = DATE'{fecha_carga}'")
    .option("mergeSchema", "true")
    .saveAsTable(tabla_bronze)
)

# Evolución de esquema: las columnas nuevas también quedan documentadas en Unity Catalog.
for col in nuevas:
    spark.sql(  # noqa: F821
        f"ALTER TABLE {tabla_bronze} ALTER COLUMN `{col}` COMMENT "
        f"'Columna nueva detectada automáticamente por evolución de esquema en fecha_carga={fecha_carga}. Pendiente de descripción funcional por el owner del dominio.'"
    )
    print(f"[EVOLUCION] Columna nueva agregada y comentada: {col}")

# COMMAND ----------

# MAGIC %md ## 4. Reconciliación y métricas de la carga

# COMMAND ----------

metricas = (
    spark.table(tabla_bronze)  # noqa: F821
    .where(F.col("fecha_carga") == F.lit(fecha_carga).cast("date"))
    .agg(
        F.count("*").alias("filas_bronze"),
        F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("filas_rescatadas"),
        F.countDistinct("numero_cliente").alias("suministros"),
    )
    .collect()[0]
)
filas_csv = spark.read.format("csv").option("header", "true").option("sep", separador).schema(esquema).load(ruta).count()  # noqa: F821
filas_bronze = metricas["filas_bronze"]
filas_rescatadas = metricas["filas_rescatadas"] or 0

resultados += [
    calidad.resultado(
        "bronze", tabla_bronze, f"B04_RECONCILIACION_{fuente.upper()}",
        "Filas del CSV menos filas escritas en Bronze para la fecha_carga", filas_csv - filas_bronze, "= 0", filas_csv == filas_bronze,
    ),
    calidad.resultado(
        "bronze", tabla_bronze, f"B05_FILAS_RESCATADAS_{fuente.upper()}",
        "Filas con datos rescatados (_rescued_data no nulo)", filas_rescatadas, "= 0", filas_rescatadas == 0, severidad_falla="ALERTA",
    ),
    calidad.resultado(
        "bronze", tabla_bronze, f"B06_VOLUMEN_{fuente.upper()}",
        "Filas cargadas en Bronze (el archivo no debe venir vacío)", filas_bronze, "> 0", filas_bronze > 0,
    ),
]
calidad.registrar(spark, tabla_dq, params["run_id"], fecha_carga, resultados)  # noqa: F821
print(f"Filas CSV: {filas_csv:,} | Filas Bronze: {filas_bronze:,} | Suministros: {metricas['suministros']:,}")

dbutils.jobs.taskValues.set(key="fecha_carga", value=fecha_carga)  # noqa: F821
dbutils.jobs.taskValues.set(key="filas_bronze", value=int(filas_bronze))  # noqa: F821
calidad.fallar_si_hay_errores(resultados, f"bronze_{fuente}")
