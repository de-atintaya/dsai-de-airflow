# Databricks notebook source
# MAGIC %md
# MAGIC # 04_gold_recetas_costo — G05 · Data Product `g05_cal_resistencia`
# MAGIC Publica en Gold las vistas de consumo del ranking de recetas por costo.
# MAGIC En Gold solo hay **vistas**, y cada vista y cada columna lleva su descripción (diccionario de datos).
# MAGIC
# MAGIC | Vista | Para quién | Qué responde |
# MAGIC |---|---|---|
# MAGIC | `vw_recetas_costo` | Diseño de mezclas | Qué recetas cuestan más que la típica de su resistencia |
# MAGIC | `vw_ahorro_por_grupo` | Gerencia | Cuánto se ahorra por m³ en cada grupo de resistencia |
# MAGIC | `vw_efecto_por_material` | Gerencia y Compras | Qué precio pesa más en el ahorro |
# MAGIC | `vw_ahorro_anual` | Gerencia | Cómo se llega al ahorro anual |
# MAGIC
# MAGIC **No va en el pipeline**: las vistas se crean una sola vez y leen siempre lo último de Silver.
# MAGIC Se vuelve a ejecutar solo si cambia la definición de una vista. Cómputo: clúster del curso.

# COMMAND ----------

# MAGIC %run ./00_parametros

# COMMAND ----------

# 1. Ranking de recetas por costo (resultado principal)
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {view_recetas} (
        receta_id             COMMENT 'Identificador de la receta, derivado de sus siete dosificaciones',
        grupo_orden           COMMENT 'Orden del grupo de resistencia, de 1 (menor resistencia) a 5 (mayor)',
        grupo_resistencia     COMMENT 'Grupo de resistencia a 28 dias al que pertenece la receta',
        cemento_kg_m3         COMMENT 'Cemento en kg por m3 de concreto',
        escoria_kg_m3         COMMENT 'Escoria de alto horno en kg por m3 de concreto',
        ceniza_kg_m3          COMMENT 'Ceniza volante en kg por m3 de concreto',
        agua_kg_m3            COMMENT 'Agua en kg por m3 de concreto',
        aditivo_kg_m3         COMMENT 'Superplastificante en kg por m3 de concreto',
        piedra_kg_m3          COMMENT 'Agregado grueso en kg por m3 de concreto',
        arena_kg_m3           COMMENT 'Agregado fino en kg por m3 de concreto',
        resistencia_28d_mpa   COMMENT 'Resistencia a compresion a 28 dias en MPa, promedio de los ensayos de la receta',
        ensayos_28d           COMMENT 'Cantidad de ensayos a 28 dias de la receta',
        kg_cemento_por_mpa    COMMENT 'Kg de cemento por m3 por cada MPa de resistencia a 28 dias',
        es_candidata          COMMENT 'Verdadero si la receta esta en el 25 por ciento que mas cemento usa por MPa en su grupo',
        incluye_en_meta       COMMENT 'Verdadero si el grupo de la receta entra en la meta de ahorro',
        costo_m3              COMMENT 'Costo de materiales en soles por m3, con los precios supuestos de tb_parametros_costo',
        costo_tipico_m3       COMMENT 'Costo en soles por m3 de la receta tipica del grupo: promedio de las no candidatas',
        sobrecosto_m3         COMMENT 'Costo de la receta menos el costo tipico de su grupo, en soles por m3',
        ranking_sobrecosto    COMMENT 'Posicion de la receta en su grupo, de mayor a menor sobrecosto',
        inserted_at           COMMENT 'Fecha y hora del ultimo calculo'
    )
    COMMENT 'Una fila por receta con ensayo a 28 dias: dosificacion, resistencia, costo por m3 con precios supuestos y marca de candidata a rediseno'
    AS
    SELECT
        receta_id, grupo_orden, grupo_resistencia,
        cemento_kg_m3, escoria_kg_m3, ceniza_kg_m3, agua_kg_m3, aditivo_kg_m3, piedra_kg_m3, arena_kg_m3,
        ROUND(resistencia_28d_mpa, 2) AS resistencia_28d_mpa,
        ensayos_28d,
        ROUND(kg_cemento_por_mpa, 2)  AS kg_cemento_por_mpa,
        es_candidata, incluye_en_meta,
        ROUND(costo_m3, 2)            AS costo_m3,
        ROUND(costo_tipico_m3, 2)     AS costo_tipico_m3,
        ROUND(sobrecosto_m3, 2)       AS sobrecosto_m3,
        ranking_sobrecosto, inserted_at
    FROM {table_recetas}
    """
)

# COMMAND ----------

# 2. Ahorro por grupo de resistencia (lámina 5 de la presentación)
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {view_grupo} (
        grupo_orden          COMMENT 'Orden del grupo de resistencia, de 1 (menor resistencia) a 5 (mayor)',
        grupo_resistencia    COMMENT 'Grupo de resistencia a 28 dias',
        recetas              COMMENT 'Cantidad de recetas con ensayo a 28 dias en el grupo',
        candidatas           COMMENT 'Cantidad de recetas candidatas a rediseno en el grupo',
        costo_tipico_m3      COMMENT 'Costo en soles por m3 de la receta tipica del grupo, con precios supuestos',
        costo_candidata_m3   COMMENT 'Costo promedio en soles por m3 de las recetas candidatas del grupo, con precios supuestos',
        ahorro_neto_m3       COMMENT 'Soles por m3 que se ahorran al cambiar una candidata por la tipica. Negativo si no hay ahorro',
        incluye_en_meta      COMMENT 'Verdadero si el grupo entra en la meta de ahorro'
    )
    COMMENT 'Costo por m3 de la receta candidata frente a la tipica en cada grupo de resistencia, con precios supuestos'
    AS
    SELECT
        r.grupo_orden,
        r.grupo_resistencia,
        COUNT(*)                                                         AS recetas,
        COUNT_IF(r.es_candidata)                                         AS candidatas,
        ROUND(MAX(r.costo_tipico_m3), 2)                                 AS costo_tipico_m3,
        ROUND(AVG(CASE WHEN r.es_candidata THEN r.costo_m3 END), 2)      AS costo_candidata_m3,
        ROUND(AVG(CASE WHEN r.es_candidata THEN r.sobrecosto_m3 END), 2) AS ahorro_neto_m3,
        bool_or(r.incluye_en_meta)                                       AS incluye_en_meta
    FROM {table_recetas} r
    GROUP BY r.grupo_orden, r.grupo_resistencia
    """
)

# COMMAND ----------

# 3. Efecto de cada material en el ahorro (lámina 6): cuánto cambia la receta y cuánto vale ese cambio
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {view_material} (
        orden              COMMENT 'Orden de presentacion del material',
        material           COMMENT 'Material de la receta',
        cambio_kg_m3       COMMENT 'Kg por m3 que cambia el material al pasar de la receta candidata a la tipica. Negativo si se usa menos',
        precio_soles_kg    COMMENT 'Precio supuesto del material en soles por kg, tomado de tb_parametros_costo',
        efecto_soles_m3    COMMENT 'Efecto en soles por m3: positivo es ahorro, negativo es costo adicional. La suma es el ahorro neto por m3'
    )
    COMMENT 'Descomposicion del ahorro neto por m3 en cada material, para las recetas candidatas que entran en la meta. Precios supuestos'
    AS
    WITH p AS (
        {sql_parametros}
    ),
    tipica AS (
        SELECT
            grupo_orden,
            AVG(cemento_kg_m3) AS cemento, AVG(escoria_kg_m3) AS escoria, AVG(ceniza_kg_m3) AS ceniza, AVG(agua_kg_m3) AS agua,
            AVG(aditivo_kg_m3) AS aditivo, AVG(piedra_kg_m3) AS piedra, AVG(arena_kg_m3) AS arena
        FROM {table_recetas}
        WHERE NOT es_candidata
        GROUP BY grupo_orden
    ),
    d AS (
        SELECT
            AVG(t.cemento - r.cemento_kg_m3) AS cemento, AVG(t.escoria - r.escoria_kg_m3) AS escoria,
            AVG(t.ceniza - r.ceniza_kg_m3)   AS ceniza,  AVG(t.agua - r.agua_kg_m3)       AS agua,
            AVG(t.aditivo - r.aditivo_kg_m3) AS aditivo, AVG(t.piedra - r.piedra_kg_m3)   AS piedra,
            AVG(t.arena - r.arena_kg_m3)     AS arena
        FROM {table_recetas} r
        JOIN tipica t ON t.grupo_orden = r.grupo_orden
        WHERE r.es_candidata AND r.incluye_en_meta
    )
    SELECT 1 AS orden, 'Cemento' AS material, ROUND(d.cemento, 1) AS cambio_kg_m3, p.precio_cemento AS precio_soles_kg, ROUND(-d.cemento * p.precio_cemento, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    UNION ALL
    SELECT 2 AS orden, 'Escoria' AS material, ROUND(d.escoria, 1) AS cambio_kg_m3, p.precio_escoria AS precio_soles_kg, ROUND(-d.escoria * p.precio_escoria, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    UNION ALL
    SELECT 3 AS orden, 'Ceniza volante' AS material, ROUND(d.ceniza, 1) AS cambio_kg_m3, p.precio_ceniza AS precio_soles_kg, ROUND(-d.ceniza * p.precio_ceniza, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    UNION ALL
    SELECT 4 AS orden, 'Superplastificante' AS material, ROUND(d.aditivo, 1) AS cambio_kg_m3, p.precio_aditivo AS precio_soles_kg, ROUND(-d.aditivo * p.precio_aditivo, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    UNION ALL
    SELECT 5 AS orden, 'Agregado grueso' AS material, ROUND(d.piedra, 1) AS cambio_kg_m3, p.precio_piedra AS precio_soles_kg, ROUND(-d.piedra * p.precio_piedra, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    UNION ALL
    SELECT 6 AS orden, 'Agregado fino' AS material, ROUND(d.arena, 1) AS cambio_kg_m3, p.precio_arena AS precio_soles_kg, ROUND(-d.arena * p.precio_arena, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    UNION ALL
    SELECT 7 AS orden, 'Agua' AS material, ROUND(d.agua, 1) AS cambio_kg_m3, p.precio_agua AS precio_soles_kg, ROUND(-d.agua * p.precio_agua, 2) AS efecto_soles_m3
    FROM d CROSS JOIN p
    """
)

# COMMAND ----------

# 4. Del m³ al año (lámina 7): volumen × % de candidatas × adopción × ahorro neto por m³
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {view_anual} (
        volumen_anual_m3         COMMENT 'Volumen anual supuesto de concreto en m3',
        recetas_28d              COMMENT 'Cantidad de recetas con ensayo a 28 dias',
        recetas_candidatas       COMMENT 'Cantidad de recetas candidatas que entran en la meta de ahorro',
        pct_recetas_candidatas   COMMENT 'Recetas candidatas entre recetas totales. Se usa como parte del volumen, suponiendo igual volumen por receta',
        adopcion                 COMMENT 'Parte del volumen de candidatas que se redisena. Supuesto de la meta',
        m3_redisenados           COMMENT 'M3 al ano que pasan de receta candidata a receta tipica',
        ahorro_neto_m3           COMMENT 'Ahorro neto promedio en soles por m3 redisenado, con precios supuestos',
        ahorro_anual_soles       COMMENT 'Ahorro anual estimado en soles. Es hipotetico: depende de precios, volumen y adopcion supuestos'
    )
    COMMENT 'Una fila con el camino del ahorro por m3 al ahorro anual. Todos los montos son hipoteticos'
    AS
    WITH p AS (
        {sql_parametros}
    ),
    r AS (
        SELECT
            COUNT(*)                                                               AS recetas_28d,
            COUNT_IF(es_candidata AND incluye_en_meta)                             AS recetas_candidatas,
            AVG(CASE WHEN es_candidata AND incluye_en_meta THEN sobrecosto_m3 END) AS ahorro_neto_m3
        FROM {table_recetas}
    )
    SELECT
        p.volumen_anual_m3,
        r.recetas_28d,
        r.recetas_candidatas,
        ROUND(r.recetas_candidatas / r.recetas_28d, 4) AS pct_recetas_candidatas,
        p.adopcion,
        ROUND(p.volumen_anual_m3 * r.recetas_candidatas / r.recetas_28d * p.adopcion, 0) AS m3_redisenados,
        ROUND(r.ahorro_neto_m3, 2) AS ahorro_neto_m3,
        ROUND(p.volumen_anual_m3 * r.recetas_candidatas / r.recetas_28d * p.adopcion * r.ahorro_neto_m3, 0) AS ahorro_anual_soles
    FROM r
    CROSS JOIN p
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comprobación contra la presentación ejecutiva v7
# MAGIC Con los 1 030 ensayos del avance y los parámetros por defecto, las cifras esperadas son:
# MAGIC 417 recetas · 92 candidatas en la meta · S/ 23,04 de ahorro neto por m³ · cerca de S/ 930 000 al año.

# COMMAND ----------

display(spark.sql(f"""SELECT * FROM {view_grupo} ORDER BY grupo_orden"""))

# COMMAND ----------

display(spark.sql(f"""SELECT * FROM {view_material} ORDER BY orden"""))

# COMMAND ----------

display(spark.sql(f"""SELECT * FROM {view_anual}"""))

# COMMAND ----------

# Sensibilidad (lámina 7): ahorro anual si la escoria y la ceniza cuestan más o menos que el precio base.
# Es una consulta de análisis; no crea ningún objeto. Parte de los efectos ya redondeados,
# así que el factor 1.0 puede diferir en unos cientos de soles de vw_ahorro_anual.
display(spark.sql(
    f"""
    SELECT
        k.factor                                                                 AS factor_precio_adiciones,
        ROUND(SUM(CASE WHEN m.material IN ('Escoria', 'Ceniza volante')
                       THEN m.efecto_soles_m3 * k.factor ELSE m.efecto_soles_m3 END), 2) AS ahorro_neto_m3,
        ROUND(MAX(a.m3_redisenados) * SUM(CASE WHEN m.material IN ('Escoria', 'Ceniza volante')
                       THEN m.efecto_soles_m3 * k.factor ELSE m.efecto_soles_m3 END), 0) AS ahorro_anual_soles
    FROM {view_material} m
    CROSS JOIN {view_anual} a
    CROSS JOIN (VALUES (0.75), (1.0), (1.25), (1.5)) AS k(factor)
    GROUP BY k.factor
    ORDER BY k.factor
    """
))
