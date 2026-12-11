# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver_ensayos — G05 · Data Product `g05_cal_resistencia`
# MAGIC Limpia la capa Bronze y deja **una fila por ensayo válido**. Solo publica si pasan los controles.
# MAGIC
# MAGIC | Paso | Qué hace |
# MAGIC |---|---|
# MAGIC | 1 | Toma la **foto más reciente** (el último archivo diario) y convierte los textos a números |
# MAGIC | 2 | Clasifica cada fila: válida, **dato inválido** o **ensayo repetido** (misma receta, edad y resistencia) |
# MAGIC | 3 | **Controles de calidad**: las 12 plantas presentes y al menos 95 % de ensayos válidos. Si uno falla, el notebook se detiene y Silver queda como estaba |
# MAGIC | 4 | Escribe los válidos en `tb_ensayos_resistencia` y los demás en `tb_ensayos_rechazados`, con su motivo |
# MAGIC | 5 | Comprueba que lo que entró = válidos + rechazados |
# MAGIC
# MAGIC El resultado de cada control queda en `silver.tb_dq_resultados`.
# MAGIC
# MAGIC **Va en el pipeline**: después de `01_bronze_ensayos`. Cómputo: clúster del curso.

# COMMAND ----------

# MAGIC %run ./00_parametros

# COMMAND ----------

# Pasos 1 y 2. Vista temporal con la foto más reciente, ya tipada y clasificada.
# TRY_CAST deja NULL cuando el texto no es un número; esa fila se rechaza como dato inválido.
spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW ensayos_clasificados AS
    WITH tipado AS (
        SELECT
            TRY_CAST(id_ensayo AS INT)                     AS id_ensayo,
            UPPER(TRIM(planta_id))                         AS planta_id,
            TRIM(planta_nombre)                            AS planta_nombre,
            TRIM(ciudad)                                   AS ciudad,
            TRIM(departamento)                             AS departamento,
            TRY_CAST(cemento_kg_m3 AS DOUBLE)              AS cemento_kg_m3,
            TRY_CAST(escoria_alto_horno_kg_m3 AS DOUBLE)   AS escoria_alto_horno_kg_m3,
            TRY_CAST(ceniza_volante_kg_m3 AS DOUBLE)       AS ceniza_volante_kg_m3,
            TRY_CAST(agua_kg_m3 AS DOUBLE)                 AS agua_kg_m3,
            TRY_CAST(superplastificante_kg_m3 AS DOUBLE)   AS superplastificante_kg_m3,
            TRY_CAST(agregado_grueso_kg_m3 AS DOUBLE)      AS agregado_grueso_kg_m3,
            TRY_CAST(agregado_fino_kg_m3 AS DOUBLE)        AS agregado_fino_kg_m3,
            TRY_CAST(edad_dias AS INT)                     AS edad_dias,
            TRY_CAST(resistencia_compresion_mpa AS DOUBLE) AS resistencia_compresion_mpa,
            source_file,
            inserted_at
        FROM {table_bronze_ensayos}
        WHERE source_file = (SELECT MAX(source_file) FROM {table_bronze_ensayos})
    ),
    revisado AS (
        SELECT
            *,
            COALESCE(
                id_ensayo IS NOT NULL
                AND planta_id IS NOT NULL
                AND cemento_kg_m3 > 0
                AND agua_kg_m3 > 0
                AND escoria_alto_horno_kg_m3 >= 0
                AND ceniza_volante_kg_m3 >= 0
                AND superplastificante_kg_m3 >= 0
                AND agregado_grueso_kg_m3 >= 0
                AND agregado_fino_kg_m3 >= 0
                AND edad_dias > 0
                AND resistencia_compresion_mpa > 0,
                false
            ) AS dato_valido,
            ROW_NUMBER() OVER (
                PARTITION BY cemento_kg_m3, escoria_alto_horno_kg_m3, ceniza_volante_kg_m3, agua_kg_m3,
                             superplastificante_kg_m3, agregado_grueso_kg_m3, agregado_fino_kg_m3,
                             edad_dias, resistencia_compresion_mpa
                ORDER BY planta_id, id_ensayo
            ) AS repeticion
        FROM tipado
    )
    SELECT
        id_ensayo, planta_id, planta_nombre, ciudad, departamento,
        cemento_kg_m3, escoria_alto_horno_kg_m3, ceniza_volante_kg_m3, agua_kg_m3,
        superplastificante_kg_m3, agregado_grueso_kg_m3, agregado_fino_kg_m3,
        edad_dias, resistencia_compresion_mpa,
        source_file, inserted_at,
        CASE
            WHEN NOT dato_valido THEN 'Dato inválido'
            WHEN repeticion > 1 THEN 'Ensayo repetido'
        END AS motivo_rechazo
    FROM revisado
    """
)

# COMMAND ----------

# Paso 3. Controles de calidad sobre la foto más reciente.
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {table_dq} AS
    SELECT
        'Las {plantas_esperadas} plantas presentes'       AS control,
        CAST(COUNT(DISTINCT planta_id) AS DOUBLE)         AS valor,
        CAST({plantas_esperadas} AS DOUBLE)               AS esperado,
        COUNT(DISTINCT planta_id) >= {plantas_esperadas}  AS cumple,
        MAX(source_file)                                  AS source_file,
        current_timestamp()                               AS inserted_at
    FROM ensayos_clasificados
    UNION ALL
    SELECT
        'Registros válidos (mínimo {minimo_validos:.0%})',
        ROUND(COUNT_IF(motivo_rechazo IS NULL) / COUNT(*), 4),
        CAST({minimo_validos} AS DOUBLE),
        COUNT_IF(motivo_rechazo IS NULL) / COUNT(*) >= {minimo_validos},
        MAX(source_file),
        current_timestamp()
    FROM ensayos_clasificados
    """
)

# COMMAND ----------

display(spark.sql(f"""SELECT control, valor, esperado, cumple, source_file FROM {table_dq}"""))

# COMMAND ----------

# Si un control no se cumple, el notebook se detiene aquí: Silver no se actualiza y Gold sigue mostrando lo último válido.
display(spark.sql(
    f"""
    SELECT
        CASE
            WHEN COUNT(*) = 0 THEN raise_error('No se evaluó ningún control de calidad')
            WHEN COUNT_IF(NOT cumple) > 0 THEN raise_error('Control de calidad no cumplido: no se actualiza Silver. Revisar tb_dq_resultados')
            ELSE concat('Controles cumplidos: ', COUNT(*))
        END AS resultado
    FROM {table_dq}
    """
))

# COMMAND ----------

# Paso 4. Válidos a Silver, el resto a rechazados con su motivo.
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {table_silver_ensayos} AS
    SELECT * EXCEPT (motivo_rechazo)
    FROM ensayos_clasificados
    WHERE motivo_rechazo IS NULL
    """
)
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {table_rechazados} AS
    SELECT *
    FROM ensayos_clasificados
    WHERE motivo_rechazo IS NOT NULL
    """
)

# COMMAND ----------

# Paso 5. Cuadre entre capas: lo que entró = válidos + rechazados.
spark.sql(
    f"""
    INSERT INTO {table_dq}
    SELECT
        'Lo que entra = válidos + rechazados',
        CAST(v.n + r.n AS DOUBLE),
        CAST(e.n AS DOUBLE),
        v.n + r.n = e.n,
        e.source_file,
        current_timestamp()
    FROM (
        SELECT COUNT(*) AS n, MAX(source_file) AS source_file
        FROM {table_bronze_ensayos}
        WHERE source_file = (SELECT MAX(source_file) FROM {table_bronze_ensayos})
    ) e
    CROSS JOIN (SELECT COUNT(*) AS n FROM {table_silver_ensayos}) v
    CROSS JOIN (SELECT COUNT(*) AS n FROM {table_rechazados}) r
    """
)

# COMMAND ----------

# Validación final: Silver no puede quedar vacía, ni con un ensayo repetido, ni descuadrada con Bronze.
display(spark.sql(
    f"""
    SELECT
        CASE
            WHEN COUNT(*) = 0 THEN raise_error('Silver vacía: ningún ensayo pasó la limpieza')
            WHEN COUNT(DISTINCT planta_id, id_ensayo) <> COUNT(*) THEN raise_error('Hay ensayos repetidos en Silver')
            WHEN (SELECT COUNT_IF(NOT cumple) FROM {table_dq}) > 0 THEN raise_error('Lo que entró no cuadra con válidos + rechazados')
            ELSE concat('Silver validada: ', COUNT(*), ' ensayos de ', COUNT(DISTINCT planta_id), ' plantas')
        END AS resultado
    FROM {table_silver_ensayos}
    """
))

# COMMAND ----------

# Resumen de la corrida. Con los datos del avance: 1 030 entran, 1 005 válidos, 25 repetidos (97,6 % válidos).
display(spark.sql(f"""SELECT control, valor, esperado, cumple FROM {table_dq}"""))

# COMMAND ----------

display(spark.sql(
    f"""
    SELECT motivo_rechazo, COUNT(*) AS ensayos
    FROM {table_rechazados}
    GROUP BY motivo_rechazo
    """
))

# COMMAND ----------

# spark.sql(f"""SELECT * FROM {table_silver_ensayos} LIMIT 20""").display()
