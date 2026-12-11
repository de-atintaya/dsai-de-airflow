# Databricks notebook source
# MAGIC %md
# MAGIC # 00_verificar_datalake — G05 · Data Product `g05_cal_resistencia`
# MAGIC Comprueba que el consolidado que sube Airflow está en el Data Lake y que Databricks puede leerlo.
# MAGIC **Solo lee**: no crea ni borra nada. No forma parte del job.
# MAGIC
# MAGIC Ejecutarlo antes de `01_bronze_ensayos`. Cómputo: clúster del curso.

# COMMAND ----------

# MAGIC %run ./00_parametros

# COMMAND ----------

# 1) Qué hay en la carpeta del grupo. Deben aparecer los archivos ensayos_resistencia_consolidado_AAAAMMDD.csv
display(dbutils.fs.ls(source_path))

# COMMAND ----------

# 2) Lectura real, igual que en Bronze: filas y plantas por archivo. Lo esperado es 1 030 filas y 12 plantas.
display(spark.sql(
    f"""
    SELECT
        _metadata.file_name       AS archivo,
        COUNT(*)                  AS filas,
        COUNT(DISTINCT planta_id) AS plantas
    FROM read_files(
        '{source_path}{source_files}',
        format => 'csv',
        header => true,
        inferColumnTypes => false
    )
    GROUP BY _metadata.file_name
    ORDER BY archivo
    """
))

# COMMAND ----------

# 3) Columnas que necesita el pipeline. Si falta alguna, corregir el DAG o el nombre en 00_parametros.
columnas = spark.sql(
    f"""
    SELECT *
    FROM read_files(
        '{source_path}{source_files}',
        format => 'csv',
        header => true,
        inferColumnTypes => false
    )
    LIMIT 0
    """
).columns
necesarias = ['id_ensayo', 'planta_id', 'planta_nombre', 'ciudad', 'departamento'] + list(COL.values())
faltan = [c for c in necesarias if c not in columnas]
print('Columnas del archivo:', columnas)
print('Faltan:', faltan if faltan else 'ninguna. El Data Lake está listo para Bronze.')
