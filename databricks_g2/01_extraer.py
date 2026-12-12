# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: lectura desde el Data Lake (Grupo 2 · Mora de créditos)
# MAGIC Lee los CSV que el DAG de Airflow `g2_utec` cargó en `datalake/raw/airflow/G2/`
# MAGIC y los guarda **sin transformar** en el esquema `bronze` del catálogo.
# MAGIC
# MAGIC Se usan 4 de los 5 archivos. `customers` no se necesita para los indicadores
# MAGIC y contiene datos personales, así que se deja fuera.
# MAGIC
# MAGIC **Parámetros (widgets):** `catalogo`, `prefijo`, `fecha_corte` (AAAAMMDD) y `ruta_raw`.
# MAGIC Desde un Job se envían como parámetros con los mismos nombres.

# COMMAND ----------

import re

dbutils.widgets.text("catalogo", "g2_catalog", "Catálogo")
dbutils.widgets.text("prefijo", "mro", "Prefijo de tablas")
dbutils.widgets.text("fecha_corte", "20261021", "Fecha de corte (AAAAMMDD)")
dbutils.widgets.text("ruta_raw", "abfss://datalake@stmcdiade.dfs.core.windows.net/raw/airflow/G2", "Carpeta Raw")

my_catalog = dbutils.widgets.get("catalogo").strip()
my_prefix = dbutils.widgets.get("prefijo").strip()
fecha_corte = dbutils.widgets.get("fecha_corte").strip()
ruta_raw = dbutils.widgets.get("ruta_raw").strip().rstrip('/')

# Validación de parámetros antes de usarlos en las consultas
if not re.fullmatch(r"[A-Za-z0-9_]+", my_catalog) or not re.fullmatch(r"[A-Za-z0-9_]+", my_prefix):
    raise ValueError("catalogo y prefijo solo pueden tener letras, números y guion bajo")
if not re.fullmatch(r"\d{8}", fecha_corte):
    raise ValueError(f"fecha_corte debe tener el formato AAAAMMDD, se recibió '{fecha_corte}'")
if not ruta_raw.startswith("abfss://") or "'" in ruta_raw:
    raise ValueError(f"ruta_raw debe ser una ruta abfss:// válida, se recibió '{ruta_raw}'")

print(f"Catálogo: {my_catalog} | prefijo: {my_prefix} | fecha de corte: {fecha_corte}")
print(f"Origen: {ruta_raw}")

# COMMAND ----------

# archivo de origen -> (tabla bronze, esquema, columna clave que no puede venir vacía)
fuentes = {
    'agencies': (
        f'{my_catalog}.bronze.{my_prefix}_agencies',
        'agencia_id STRING, nombre_agencia STRING, region STRING, administrador STRING, correo_administrador STRING',
        'agencia_id',
    ),
    'loans': (
        f'{my_catalog}.bronze.{my_prefix}_loans',
        'credito_id STRING, cliente_id STRING, agencia_id STRING, producto STRING, moneda STRING, '
        'monto_desembolsado DOUBLE, tasa_anual DOUBLE, plazo_meses INT, fecha_desembolso DATE',
        'credito_id',
    ),
    'installments': (
        f'{my_catalog}.bronze.{my_prefix}_installments',
        'credito_id STRING, numero_cuota INT, fecha_vencimiento DATE, monto_capital DOUBLE, '
        'monto_interes DOUBLE, monto_cuota DOUBLE',
        'credito_id',
    ),
    'payments': (
        f'{my_catalog}.bronze.{my_prefix}_payments',
        'pago_id STRING, credito_id STRING, numero_cuota INT, fecha_pago DATE, monto_pagado DOUBLE, canal STRING',
        'pago_id',
    ),
}

# COMMAND ----------

# Carga de cada archivo a su tabla Bronze, agregando columnas de auditoría
for entidad, (tabla, esquema, _) in fuentes.items():
    archivo = f'{ruta_raw}/{entidad}_{fecha_corte}.csv'
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {tabla} AS
        SELECT
            *,
            '{entidad}_{fecha_corte}.csv' AS archivo_origen,
            current_timestamp() AS inserted_at
        FROM read_files(
            '{archivo}',
            format => 'csv',
            header => true,
            schema => '{esquema}'
        )
        """
    )
    print(f"Cargado: {archivo} -> {tabla}")

# COMMAND ----------

# Validación de calidad: cada tabla debe tener filas y su clave no puede venir nula
resultados = []
for entidad, (tabla, _, clave) in fuentes.items():
    filas = spark.table(tabla).count()
    nulos = spark.table(tabla).filter(f"{clave} IS NULL").count()
    resultados.append((tabla, filas, clave, nulos))
    if filas == 0:
        raise ValueError(f"{tabla} está vacía: revisa que el archivo exista en Raw")
    if nulos > 0:
        raise ValueError(f"{tabla} tiene {nulos} filas con {clave} nulo")

display(spark.createDataFrame(resultados, ['tabla', 'filas', 'clave', 'claves_nulas']))
print('Datos validados: todas las tablas tienen filas y ninguna clave nula')

# COMMAND ----------

# spark.sql(f"SELECT * FROM {my_catalog}.bronze.{my_prefix}_payments").display()
