# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: tablas de negocio (Grupo 2 · Mora de créditos)
# MAGIC - **`mro_recaudacion_agencia`:** qué se cobró en el día por agencia y cuánto de eso llegó con atraso,
# MAGIC   por tramo de mora. Es la base del reporte diario para cada administrador de agencia.
# MAGIC - **`mro_cartera_agencia`:** tamaño de la cartera de cada agencia (créditos, clientes y monto desembolsado).
# MAGIC
# MAGIC Gold solo **agrega**: las reglas de negocio (días de atraso, tramo, pago con atraso)
# MAGIC ya vienen calculadas desde Silver. Todos los montos están en soles (PEN).
# MAGIC
# MAGIC **Parámetros (widgets):** `catalogo`, `prefijo` y `fecha_corte` (AAAAMMDD).

# COMMAND ----------

import re
from datetime import datetime

dbutils.widgets.text("catalogo", "g2_catalog", "Catálogo")
dbutils.widgets.text("prefijo", "mro", "Prefijo de tablas")
dbutils.widgets.text("fecha_corte", "20261021", "Fecha de corte (AAAAMMDD)")

my_catalog = dbutils.widgets.get("catalogo").strip()
my_prefix = dbutils.widgets.get("prefijo").strip()
fecha_corte = dbutils.widgets.get("fecha_corte").strip()

if not re.fullmatch(r"[A-Za-z0-9_]+", my_catalog) or not re.fullmatch(r"[A-Za-z0-9_]+", my_prefix):
    raise ValueError("catalogo y prefijo solo pueden tener letras, números y guion bajo")
try:
    fecha_iso = datetime.strptime(fecha_corte, "%Y%m%d").date().isoformat()   # 20261021 -> 2026-10-21
except ValueError:
    raise ValueError(f"fecha_corte debe tener el formato AAAAMMDD, se recibió '{fecha_corte}'")

print(f"Catálogo: {my_catalog} | prefijo: {my_prefix} | fecha de corte: {fecha_iso}")

# COMMAND ----------

s_agencias = f'{my_catalog}.silver.{my_prefix}_agencias'
s_creditos = f'{my_catalog}.silver.{my_prefix}_creditos'
s_pagos = f'{my_catalog}.silver.{my_prefix}_pagos'

g_recaudacion = f'{my_catalog}.gold.{my_prefix}_recaudacion_agencia'
g_cartera = f'{my_catalog}.gold.{my_prefix}_cartera_agencia'

# COMMAND ----------

# Recaudación del día y comportamiento de pago por agencia (incluye agencias sin pagos).
# La fecha viene del parámetro fecha_corte, sin subconsultas dentro del SELECT.
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {g_recaudacion} AS
    SELECT
        DATE'{fecha_iso}'                                         AS fecha_corte,
        a.agencia_id,
        a.nombre_agencia,
        a.region,
        a.administrador,
        a.correo_administrador,
        count(p.pago_id)                                          AS pagos,
        coalesce(round(sum(p.monto_pagado_pen), 2), 0)            AS monto_recaudado_pen,
        coalesce(sum(p.con_atraso), 0)                            AS pagos_con_atraso,
        coalesce(round(sum(p.monto_con_atraso_pen), 2), 0)        AS monto_con_atraso_pen,
        round(100 * sum(p.con_atraso) / nullif(count(p.pago_id), 0), 1) AS pct_pagos_con_atraso,
        round(avg(p.dias_atraso_si_atrasado), 1)                  AS atraso_promedio_dias,
        max(p.dias_atraso)                                        AS atraso_maximo_dias,
        count(CASE WHEN p.tramo_atraso = '1-30'      THEN 1 END)  AS pagos_tramo_1_30,
        count(CASE WHEN p.tramo_atraso = '31-60'     THEN 1 END)  AS pagos_tramo_31_60,
        count(CASE WHEN p.tramo_atraso = '61-90'     THEN 1 END)  AS pagos_tramo_61_90,
        count(CASE WHEN p.tramo_atraso = 'Más de 90' THEN 1 END)  AS pagos_tramo_mas_90
    FROM {s_agencias} a
    LEFT JOIN {s_pagos} p ON p.agencia_id = a.agencia_id
    GROUP BY a.agencia_id, a.nombre_agencia, a.region, a.administrador, a.correo_administrador
    """
)

# COMMAND ----------

# Cartera por agencia
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {g_cartera} AS
    SELECT
        DATE'{fecha_iso}'                                      AS fecha_corte,
        a.agencia_id,
        a.nombre_agencia,
        a.region,
        count(c.credito_id)                                    AS creditos,
        count(DISTINCT c.cliente_id)                           AS clientes,
        coalesce(round(sum(c.monto_desembolsado_pen), 2), 0)   AS monto_desembolsado_pen,
        round(avg(c.monto_desembolsado_pen), 2)                AS ticket_promedio_pen,
        count(CASE WHEN c.producto = 'Consumo'     THEN 1 END) AS creditos_consumo,
        count(CASE WHEN c.producto = 'Mypes'       THEN 1 END) AS creditos_mypes,
        count(CASE WHEN c.producto = 'Vehicular'   THEN 1 END) AS creditos_vehicular,
        count(CASE WHEN c.producto = 'Hipotecario' THEN 1 END) AS creditos_hipotecario
    FROM {s_agencias} a
    LEFT JOIN {s_creditos} c ON c.agencia_id = a.agencia_id
    GROUP BY a.agencia_id, a.nombre_agencia, a.region
    """
)

# COMMAND ----------

# Vista rápida: agencias con más pagos atrasados en el día
display(spark.sql(f"""SELECT * FROM {g_recaudacion} ORDER BY pagos_con_atraso DESC, monto_con_atraso_pen DESC"""))

# COMMAND ----------

display(spark.sql(f"""SELECT * FROM {g_cartera} ORDER BY monto_desembolsado_pen DESC"""))
