# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

# Bronze: copia fiel de la zona Raw. Todo queda como texto y se agregan 2 columnas de trazabilidad:
# el archivo de origen y la hora de carga. COPY INTO es idempotente: no vuelve a cargar archivos ya leídos.
for tipo in ["charts", "tracks", "artists"]:
    tabla = f"{catalog}.bronze.{tipo}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tabla}")
    spark.sql(f"""
        COPY INTO {tabla}
        FROM (SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
              FROM '{RAW}/spotify/{tipo}/')
        FILEFORMAT = CSV
        PATTERN = 'fecha=*/*.csv'
        FORMAT_OPTIONS ('header' = 'true', 'multiLine' = 'true', 'mergeSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """)
    print(tipo, spark.table(tabla).count())

# COMMAND ----------

# Registro de cargas que escribe Airflow (_control). Se reemplaza completo porque Airflow reescribe el archivo.
(spark.read.option("header", "true").csv(f"{RAW}/_control/registro_cargas.csv")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.bronze.registro_cargas"))

# COMMAND ----------

# Reconciliación: las filas en Bronze deben ser las que Airflow dijo que cargó
dif = spark.sql(f"""
    WITH b AS (
      SELECT 'charts' tipo, regexp_extract(_source_file, '[^/]+$', 0) archivo, count(*) filas FROM {catalog}.bronze.charts GROUP BY 2
      UNION ALL SELECT 'tracks', regexp_extract(_source_file, '[^/]+$', 0), count(*) FROM {catalog}.bronze.tracks GROUP BY 2
      UNION ALL SELECT 'artists', regexp_extract(_source_file, '[^/]+$', 0), count(*) FROM {catalog}.bronze.artists GROUP BY 2)
    SELECT r.archivo, r.filas AS filas_airflow, b.filas AS filas_bronze
    FROM {catalog}.bronze.registro_cargas r
    LEFT JOIN b ON b.archivo = r.archivo AND b.tipo = r.tipo
    WHERE r.estado = 'cargado' AND (b.filas IS NULL OR b.filas <> CAST(r.filas AS BIGINT))
""")
display(dif)
assert dif.count() == 0, "Hay archivos cargados por Airflow que no coinciden con Bronze"
