# Databricks notebook source
# MAGIC %md
# MAGIC # 03_silver_recetas_costo — G05 · Data Product `g05_cal_resistencia`
# MAGIC Convierte los ensayos limpios en **una fila por receta con ensayo a 28 días**, le pone costo
# MAGIC y marca las recetas candidatas a rediseño.
# MAGIC
# MAGIC | Paso | Qué hace |
# MAGIC |---|---|
# MAGIC | 1 | Guarda los supuestos de costo en `silver.tb_parametros_costo` |
# MAGIC | 2 | Agrupa los ensayos de 28 días por receta (las 7 dosificaciones) y promedia la resistencia |
# MAGIC | 3 | Clasifica cada receta en su grupo de resistencia |
# MAGIC | 4 | Marca como **candidata** el 25 % que más cemento usa por MPa en su grupo |
# MAGIC | 5 | Calcula el costo de materiales por m³ y lo compara con el de la **receta típica** del grupo (promedio de las no candidatas) |
# MAGIC
# MAGIC **Va en el pipeline**: después de `02_silver_ensayos`.
# MAGIC Cómputo: clúster del curso.

# COMMAND ----------

# MAGIC %run ./00_parametros

# COMMAND ----------

# La tabla Silver de ensayos debe tener las columnas declaradas en COL.
columnas = spark.sql(f"""SELECT * FROM {table_silver_ensayos} LIMIT 0""").columns
faltan = [c for c in COL.values() if c not in columnas]
if faltan:
    raise Exception(f'En {table_silver_ensayos} faltan las columnas {faltan}. Ajustar COL en 00_parametros.')
print('Columnas verificadas en', table_silver_ensayos)

# COMMAND ----------

# Paso 1. Supuestos de costo: se guardan para que el cálculo sea trazable.
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {table_parametros} (
        parametro   STRING    COMMENT 'Nombre del parametro de costo o de negocio',
        valor       DOUBLE    COMMENT 'Valor usado en el calculo',
        unidad      STRING    COMMENT 'Unidad del valor',
        descripcion STRING    COMMENT 'Que representa y de donde sale. Todos son supuestos del equipo',
        inserted_at TIMESTAMP COMMENT 'Fecha y hora en que se guardo el parametro'
    )
    COMMENT 'Supuestos de costo del Data Product: precios de materiales, volumen anual y adopcion. No son datos de la empresa'
    """
)
valores = ',\n        '.join(f"('{p}', {float(v)}, '{u}', '{d}', current_timestamp())" for p, v, u, d in PARAMETROS)
spark.sql(
    f"""
    INSERT INTO {table_parametros} VALUES
        {valores}
    """
)

# COMMAND ----------

# Validación: ningún parámetro puede quedar vacío ni ser menor o igual a cero.
display(spark.sql(
    f"""
    SELECT
        CASE
            WHEN COUNT(*) = 0 THEN raise_error('tb_parametros_costo quedó vacía')
            WHEN COUNT_IF(valor IS NULL OR valor <= 0) > 0 THEN raise_error('Hay parámetros de costo nulos o no positivos')
            ELSE concat('Parámetros validados: ', COUNT(*))
        END AS resultado
    FROM {table_parametros}
    """
))

# COMMAND ----------

# Pasos 2 a 5. Una fila por receta con ensayo a 28 días.
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {table_recetas} AS
    WITH p AS (
        {sql_parametros}
    ),
    ensayos AS (
        -- DISTINCT: un mismo ensayo repetido entre plantas cuenta una sola vez
        SELECT DISTINCT
            CAST({COL['cemento']} AS DOUBLE)     AS cemento_kg_m3,
            CAST({COL['escoria']} AS DOUBLE)     AS escoria_kg_m3,
            CAST({COL['ceniza']} AS DOUBLE)      AS ceniza_kg_m3,
            CAST({COL['agua']} AS DOUBLE)        AS agua_kg_m3,
            CAST({COL['aditivo']} AS DOUBLE)     AS aditivo_kg_m3,
            CAST({COL['piedra']} AS DOUBLE)      AS piedra_kg_m3,
            CAST({COL['arena']} AS DOUBLE)       AS arena_kg_m3,
            CAST({COL['edad']} AS INT)           AS edad_dias,
            CAST({COL['resistencia']} AS DOUBLE) AS resistencia_mpa
        FROM {table_silver_ensayos}
    ),
    recetas AS (
        SELECT
            cemento_kg_m3, escoria_kg_m3, ceniza_kg_m3, agua_kg_m3, aditivo_kg_m3, piedra_kg_m3, arena_kg_m3,
            AVG(resistencia_mpa) AS resistencia_28d_mpa,
            COUNT(*)             AS ensayos_28d
        FROM ensayos
        WHERE edad_dias = 28
        GROUP BY cemento_kg_m3, escoria_kg_m3, ceniza_kg_m3, agua_kg_m3, aditivo_kg_m3, piedra_kg_m3, arena_kg_m3
    ),
    medidas AS (
        SELECT
            r.*,
            CASE
                WHEN r.resistencia_28d_mpa < 21 THEN 1
                WHEN r.resistencia_28d_mpa < 28 THEN 2
                WHEN r.resistencia_28d_mpa < 35 THEN 3
                WHEN r.resistencia_28d_mpa < 45 THEN 4
                ELSE 5
            END AS grupo_orden,
            CASE
                WHEN r.resistencia_28d_mpa < 21 THEN 'Menos de 21 MPa'
                WHEN r.resistencia_28d_mpa < 28 THEN '21 a 28 MPa'
                WHEN r.resistencia_28d_mpa < 35 THEN '28 a 35 MPa'
                WHEN r.resistencia_28d_mpa < 45 THEN '35 a 45 MPa'
                ELSE '45 MPa o más'
            END AS grupo_resistencia,
            r.cemento_kg_m3 / NULLIF(r.resistencia_28d_mpa, 0) AS kg_cemento_por_mpa,
            r.cemento_kg_m3 * p.precio_cemento
                + r.escoria_kg_m3 * p.precio_escoria
                + r.ceniza_kg_m3 * p.precio_ceniza
                + r.agua_kg_m3 * p.precio_agua
                + r.aditivo_kg_m3 * p.precio_aditivo
                + r.piedra_kg_m3 * p.precio_piedra
                + r.arena_kg_m3 * p.precio_arena AS costo_m3,
            r.resistencia_28d_mpa >= p.resistencia_minima_meta_mpa AS incluye_en_meta
        FROM recetas r
        CROSS JOIN p
    ),
    umbral AS (
        SELECT
            grupo_orden,
            percentile(kg_cemento_por_mpa, 0.75) AS p75_kg_cemento_por_mpa
        FROM medidas
        GROUP BY grupo_orden
    ),
    marcadas AS (
        SELECT
            m.*,
            m.kg_cemento_por_mpa > u.p75_kg_cemento_por_mpa AS es_candidata
        FROM medidas m
        JOIN umbral u ON u.grupo_orden = m.grupo_orden
    ),
    tipica AS (
        -- Receta típica del grupo: promedio de las recetas que no son candidatas
        SELECT
            grupo_orden,
            AVG(costo_m3) AS costo_tipico_m3
        FROM marcadas
        WHERE NOT es_candidata
        GROUP BY grupo_orden
    )
    SELECT
        substr(md5(concat_ws('|',
            CAST(m.cemento_kg_m3 AS STRING), CAST(m.escoria_kg_m3 AS STRING), CAST(m.ceniza_kg_m3 AS STRING),
            CAST(m.agua_kg_m3 AS STRING), CAST(m.aditivo_kg_m3 AS STRING), CAST(m.piedra_kg_m3 AS STRING),
            CAST(m.arena_kg_m3 AS STRING))), 1, 10)                AS receta_id,
        m.grupo_orden,
        m.grupo_resistencia,
        m.cemento_kg_m3, m.escoria_kg_m3, m.ceniza_kg_m3, m.agua_kg_m3, m.aditivo_kg_m3, m.piedra_kg_m3, m.arena_kg_m3,
        m.resistencia_28d_mpa,
        m.ensayos_28d,
        m.kg_cemento_por_mpa,
        m.es_candidata,
        m.incluye_en_meta,
        m.costo_m3,
        t.costo_tipico_m3,
        m.costo_m3 - t.costo_tipico_m3                             AS sobrecosto_m3,
        ROW_NUMBER() OVER (PARTITION BY m.grupo_orden ORDER BY m.costo_m3 - t.costo_tipico_m3 DESC) AS ranking_sobrecosto,
        current_timestamp()                                        AS inserted_at
    FROM marcadas m
    JOIN tipica t ON t.grupo_orden = m.grupo_orden
    """
)

# COMMAND ----------

# Validación: tiene que haber recetas, candidatas y ningún costo nulo.
display(spark.sql(
    f"""
    SELECT
        CASE
            WHEN COUNT(*) = 0 THEN raise_error('tb_recetas_costo quedó vacía: no hay ensayos a 28 días')
            WHEN COUNT_IF(costo_m3 IS NULL OR costo_tipico_m3 IS NULL) > 0 THEN raise_error('Hay recetas sin costo')
            WHEN COUNT_IF(es_candidata) = 0 THEN raise_error('No se marcó ninguna receta candidata')
            WHEN COUNT(DISTINCT receta_id) <> COUNT(*) THEN raise_error('receta_id repetido')
            ELSE concat('Recetas validadas: ', COUNT(*), ' con ensayo a 28 días, ', COUNT_IF(es_candidata), ' candidatas')
        END AS resultado
    FROM {table_recetas}
    """
))

# COMMAND ----------

# spark.sql(f"""SELECT * FROM {table_recetas} ORDER BY grupo_orden, ranking_sobrecosto LIMIT 20""").display()
