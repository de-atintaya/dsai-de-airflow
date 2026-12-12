# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: limpieza, enriquecimiento y reglas de negocio (Grupo 2 · Mora de créditos)
# MAGIC Transformaciones aplicadas:
# MAGIC - **Estandarización de texto:** `trim`, mayúsculas y minúsculas uniformes.
# MAGIC - **Filtro de valores inválidos:** claves nulas, montos y plazos menores o iguales a cero.
# MAGIC - **Eliminación de duplicados:** una fila por clave (la más reciente).
# MAGIC - **Conversión de moneda:** montos en USD llevados a soles con el tipo de cambio parametrizado.
# MAGIC - **Integridad referencial:** solo pagos de cuotas y créditos que existen.
# MAGIC - **Reglas de negocio de mora** (estables, se calculan una sola vez aquí y Gold solo agrega):
# MAGIC   días de atraso, tramo de mora, indicador de pago con atraso y monto pagado con atraso.
# MAGIC
# MAGIC **Parámetros (widgets):** `catalogo`, `prefijo` y `tipo_cambio`.

# COMMAND ----------

import re

dbutils.widgets.text("catalogo", "g2_catalog", "Catálogo")
dbutils.widgets.text("prefijo", "mro", "Prefijo de tablas")
dbutils.widgets.text("tipo_cambio", "3.75", "Tipo de cambio USD a PEN")

my_catalog = dbutils.widgets.get("catalogo").strip()
my_prefix = dbutils.widgets.get("prefijo").strip()
tipo_cambio_txt = dbutils.widgets.get("tipo_cambio").strip()

if not re.fullmatch(r"[A-Za-z0-9_]+", my_catalog) or not re.fullmatch(r"[A-Za-z0-9_]+", my_prefix):
    raise ValueError("catalogo y prefijo solo pueden tener letras, números y guion bajo")
try:
    tipo_cambio = float(tipo_cambio_txt)
except ValueError:
    raise ValueError(f"tipo_cambio debe ser un número, se recibió '{tipo_cambio_txt}'")
if tipo_cambio <= 0:
    raise ValueError("tipo_cambio debe ser mayor que cero")

print(f"Catálogo: {my_catalog} | prefijo: {my_prefix} | tipo de cambio: {tipo_cambio}")

# COMMAND ----------

b_agencias = f'{my_catalog}.bronze.{my_prefix}_agencies'
b_creditos = f'{my_catalog}.bronze.{my_prefix}_loans'
b_cuotas = f'{my_catalog}.bronze.{my_prefix}_installments'
b_pagos = f'{my_catalog}.bronze.{my_prefix}_payments'

s_agencias = f'{my_catalog}.silver.{my_prefix}_agencias'
s_creditos = f'{my_catalog}.silver.{my_prefix}_creditos'
s_cuotas = f'{my_catalog}.silver.{my_prefix}_cuotas'
s_pagos = f'{my_catalog}.silver.{my_prefix}_pagos'

# COMMAND ----------

# Agencias: texto estandarizado y una fila por agencia
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {s_agencias} AS
    SELECT agencia_id, nombre_agencia, region, administrador, correo_administrador
    FROM (
        SELECT
            upper(trim(agencia_id))           AS agencia_id,
            trim(nombre_agencia)              AS nombre_agencia,
            upper(trim(region))               AS region,
            trim(administrador)               AS administrador,
            lower(trim(correo_administrador)) AS correo_administrador,
            row_number() OVER (PARTITION BY upper(trim(agencia_id)) ORDER BY inserted_at DESC) AS rn
        FROM {b_agencias}
        WHERE agencia_id IS NOT NULL
    )
    WHERE rn = 1
    """
)

# COMMAND ----------

# Créditos: solo montos y plazos válidos, moneda estandarizada y monto en soles
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {s_creditos} AS
    SELECT credito_id, cliente_id, agencia_id, producto, moneda, monto_desembolsado,
           monto_desembolsado_pen, tasa_anual, plazo_meses, fecha_desembolso
    FROM (
        SELECT
            trim(credito_id)        AS credito_id,
            trim(cliente_id)        AS cliente_id,
            upper(trim(agencia_id)) AS agencia_id,
            initcap(trim(producto)) AS producto,
            upper(trim(moneda))     AS moneda,
            monto_desembolsado,
            round(CASE WHEN upper(trim(moneda)) = 'USD' THEN monto_desembolsado * {tipo_cambio}
                       ELSE monto_desembolsado END, 2) AS monto_desembolsado_pen,
            tasa_anual,
            plazo_meses,
            fecha_desembolso,
            row_number() OVER (PARTITION BY trim(credito_id) ORDER BY inserted_at DESC) AS rn
        FROM {b_creditos}
        WHERE credito_id IS NOT NULL
          AND monto_desembolsado > 0
          AND plazo_meses > 0
          AND fecha_desembolso IS NOT NULL
    )
    WHERE rn = 1
    """
)

# COMMAND ----------

# Cuotas: solo cuotas válidas y una fila por crédito y número de cuota
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {s_cuotas} AS
    SELECT credito_id, numero_cuota, fecha_vencimiento, monto_capital, monto_interes, monto_cuota
    FROM (
        SELECT
            trim(credito_id) AS credito_id,
            numero_cuota,
            fecha_vencimiento,
            monto_capital,
            monto_interes,
            monto_cuota,
            row_number() OVER (PARTITION BY trim(credito_id), numero_cuota ORDER BY inserted_at DESC) AS rn
        FROM {b_cuotas}
        WHERE credito_id IS NOT NULL
          AND numero_cuota > 0
          AND monto_cuota > 0
          AND fecha_vencimiento IS NOT NULL
    )
    WHERE rn = 1
    """
)

# COMMAND ----------

# Pagos: enriquecidos con la cuota y el crédito, y con las reglas de negocio de mora ya calculadas
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {s_pagos} AS
    WITH pagos AS (
        SELECT *,
               row_number() OVER (PARTITION BY trim(pago_id) ORDER BY inserted_at DESC) AS rn
        FROM {b_pagos}
        WHERE pago_id IS NOT NULL
          AND monto_pagado > 0
          AND fecha_pago IS NOT NULL
    ),
    base AS (
        SELECT
            trim(p.pago_id) AS pago_id,
            cr.credito_id,
            p.numero_cuota,
            cr.agencia_id,
            cr.producto,
            cr.moneda,
            c.fecha_vencimiento,
            p.fecha_pago,
            greatest(datediff(p.fecha_pago, c.fecha_vencimiento), 0) AS dias_atraso,
            p.monto_pagado,
            round(CASE WHEN cr.moneda = 'USD' THEN p.monto_pagado * {tipo_cambio}
                       ELSE p.monto_pagado END, 2) AS monto_pagado_pen,
            initcap(trim(p.canal)) AS canal
        FROM pagos p
        JOIN {s_cuotas}   c  ON c.credito_id = trim(p.credito_id) AND c.numero_cuota = p.numero_cuota
        JOIN {s_creditos} cr ON cr.credito_id = c.credito_id
        WHERE p.rn = 1
    )
    SELECT
        *,
        -- Regla de negocio: un pago está atrasado si llegó después del vencimiento de su cuota
        CASE WHEN dias_atraso > 0 THEN 1 ELSE 0 END                  AS con_atraso,
        CASE WHEN dias_atraso > 0 THEN monto_pagado_pen ELSE 0 END   AS monto_con_atraso_pen,
        CASE WHEN dias_atraso > 0 THEN dias_atraso END               AS dias_atraso_si_atrasado,
        CASE
            WHEN dias_atraso = 0  THEN 'Al día'
            WHEN dias_atraso <= 30 THEN '1-30'
            WHEN dias_atraso <= 60 THEN '31-60'
            WHEN dias_atraso <= 90 THEN '61-90'
            ELSE 'Más de 90'
        END AS tramo_atraso
    FROM base
    """
)

# COMMAND ----------

# Resumen de lo que entró y salió de Silver
resumen = [
    ('agencias', spark.table(b_agencias).count(), spark.table(s_agencias).count()),
    ('creditos', spark.table(b_creditos).count(), spark.table(s_creditos).count()),
    ('cuotas', spark.table(b_cuotas).count(), spark.table(s_cuotas).count()),
    ('pagos', spark.table(b_pagos).count(), spark.table(s_pagos).count()),
]
display(spark.createDataFrame(resumen, ['entidad', 'filas_bronze', 'filas_silver']))

# COMMAND ----------

# spark.sql(f"SELECT * FROM {s_pagos}").display()
