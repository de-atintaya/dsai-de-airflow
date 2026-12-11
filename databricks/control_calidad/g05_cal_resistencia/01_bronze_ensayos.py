# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ensayos — G05 · Data Product `g05_cal_resistencia`
# MAGIC Lee del **Data Lake** los consolidados diarios que sube el DAG de Airflow `g5_consolidar_plantas`
# MAGIC (`raw/airflow/G5/ensayos_resistencia_consolidado_AAAAMMDD.csv`) y los guarda **tal cual**
# MAGIC (todo como texto) en Bronze, más dos columnas de linaje: archivo de origen y fecha de carga.
# MAGIC
# MAGIC Cada archivo diario trae la foto completa de las 12 plantas, así que Bronze acumula una foto por día.
# MAGIC Silver trabaja solo con la más reciente.
# MAGIC
# MAGIC **Va en el pipeline**: primera tarea del job. Cómputo: clúster del curso.

# COMMAND ----------

# MAGIC %run ./00_parametros

# COMMAND ----------

# Bronze = dato crudo: inferColumnTypes => false deja todas las columnas como STRING.
# Los tipos se corrigen recién en Silver. El patrón del nombre va en la ruta para leer solo los
# consolidados de ensayos y no otros archivos de la carpeta del grupo.
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {table_bronze_ensayos} AS
    SELECT
        *,
        _metadata.file_path AS source_file,
        current_timestamp() AS inserted_at
    FROM read_files(
        '{source_path}{source_files}',
        format => 'csv',
        header => true,
        inferColumnTypes => false
    )
    """
)

# COMMAND ----------

# Validación de entrada: la tabla no puede venir vacía ni con el identificador del ensayo o la planta nulos.
display(spark.sql(
    f"""
    SELECT
        CASE
            WHEN COUNT(*) = 0 THEN raise_error('Bronze vacío: no se leyó ningún archivo del Data Lake')
            WHEN COUNT_IF(id_ensayo IS NULL) > 0 THEN raise_error('id_ensayo is null')
            WHEN COUNT_IF(planta_id IS NULL) > 0 THEN raise_error('planta_id is null')
            ELSE concat('Datos validados: ', COUNT(*), ' filas de ', COUNT(DISTINCT source_file), ' archivo(s)')
        END AS resultado
    FROM {table_bronze_ensayos}
    """
))

# COMMAND ----------

# Filas y plantas por archivo diario (cada foto debe traer las 12 plantas).
display(spark.sql(
    f"""
    SELECT
        source_file,
        COUNT(*)                  AS filas,
        COUNT(DISTINCT planta_id) AS plantas
    FROM {table_bronze_ensayos}
    GROUP BY source_file
    ORDER BY source_file
    """
))

# COMMAND ----------

# spark.sql(f"""SELECT * FROM {table_bronze_ensayos} LIMIT 20""").display()
