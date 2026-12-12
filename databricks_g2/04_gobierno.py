# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gobierno y diccionario de datos (Grupo 2 · Data Product "Monitor de Cobranza por Agencia")
# MAGIC Publica el Data Product en Unity Catalog:
# MAGIC - **Diccionario de datos:** comentario de cada tabla y de cada columna de Silver y Gold.
# MAGIC - **Metadatos de Data Mesh:** dominio, data product, owner, capa y si contiene datos personales,
# MAGIC   como etiquetas (*tags*) y como propiedades de la tabla.
# MAGIC - **Permisos:** concede lectura de Gold a los consumidores (solo si `aplicar_permisos = si`).
# MAGIC
# MAGIC Debe ejecutarse **después de 03_resumir**: como las tablas se recrean en cada ejecución,
# MAGIC el diccionario se vuelve a aplicar cada vez. En el Job va como última tarea.
# MAGIC
# MAGIC **Parámetros (widgets):** `catalogo`, `prefijo`, `aplicar_permisos` (si/no).

# COMMAND ----------

import re

dbutils.widgets.text("catalogo", "g2_catalog", "Catálogo")
dbutils.widgets.text("prefijo", "mro", "Prefijo de tablas")
dbutils.widgets.dropdown("aplicar_permisos", "no", ["no", "si"], "Aplicar permisos (GRANT)")

my_catalog = dbutils.widgets.get("catalogo").strip()
my_prefix = dbutils.widgets.get("prefijo").strip()
aplicar_permisos = dbutils.widgets.get("aplicar_permisos").strip().lower() == "si"

if not re.fullmatch(r"[A-Za-z0-9_]+", my_catalog) or not re.fullmatch(r"[A-Za-z0-9_]+", my_prefix):
    raise ValueError("catalogo y prefijo solo pueden tener letras, números y guion bajo")

# Metadatos del Data Product (Data Mesh)
DOMINIO = "cobranzas"
DATA_PRODUCT = "monitor_cobranza_agencia"
OWNER = "gerencia_cobranzas"
EQUIPO = "equipo_datos_cobranzas_g2"

# COMMAND ----------

def primera_linea(e):
    """Primera línea con texto de un mensaje de error, para avisos cortos."""
    return next((l.strip() for l in str(e).splitlines() if l.strip()), type(e).__name__)[:150]

def q(texto):
    """Escapa comillas simples para usar el texto dentro de un literal SQL."""
    return texto.replace("\\", "\\\\").replace("'", "\\'")

# tabla -> (capa, descripción de la tabla, {columna: descripción}, contiene datos personales)
diccionario = {
    # ---------------- Bronze: copia fiel de Raw ----------------
    f"bronze.{my_prefix}_agencies": ("bronze", "Agencias del banco tal como llegan en agencies_AAAAMMDD.csv desde Raw.", {}, "si"),
    f"bronze.{my_prefix}_loans": ("bronze", "Créditos desembolsados tal como llegan en loans_AAAAMMDD.csv desde Raw.", {}, "no"),
    f"bronze.{my_prefix}_installments": ("bronze", "Cronograma de cuotas tal como llega en installments_AAAAMMDD.csv desde Raw.", {}, "no"),
    f"bronze.{my_prefix}_payments": ("bronze", "Pagos recibidos en el día tal como llegan en payments_AAAAMMDD.csv desde Raw.", {}, "no"),

    # ---------------- Silver: datos limpios y reglas de negocio ----------------
    f"silver.{my_prefix}_agencias": ("silver", "Agencias limpias, una fila por agencia.", {
        "agencia_id": "Código único de la agencia (por ejemplo AG01).",
        "nombre_agencia": "Nombre comercial de la agencia.",
        "region": "Región del país a la que pertenece la agencia (LIMA, NORTE, SUR, CENTRO u ORIENTE).",
        "administrador": "Nombre del administrador responsable de la agencia.",
        "correo_administrador": "Correo del administrador, destinatario del reporte diario.",
    }, "si"),
    f"silver.{my_prefix}_creditos": ("silver", "Créditos válidos (monto y plazo mayores a cero), uno por credito_id, con monto en soles.", {
        "credito_id": "Código único del crédito.",
        "cliente_id": "Código del cliente titular del crédito.",
        "agencia_id": "Agencia que otorgó y gestiona el crédito.",
        "producto": "Tipo de crédito: Consumo, Mypes, Vehicular o Hipotecario.",
        "moneda": "Moneda original del crédito: PEN o USD.",
        "monto_desembolsado": "Monto desembolsado en la moneda original.",
        "monto_desembolsado_pen": "Monto desembolsado en soles, convertido con el tipo de cambio del parámetro tipo_cambio.",
        "tasa_anual": "Tasa de interés anual del crédito (0.32 = 32%).",
        "plazo_meses": "Número de cuotas mensuales del crédito.",
        "fecha_desembolso": "Fecha en que se entregó el dinero al cliente.",
    }, "no"),
    f"silver.{my_prefix}_cuotas": ("silver", "Cronograma de cuotas válidas, una fila por crédito y número de cuota.", {
        "credito_id": "Crédito al que pertenece la cuota.",
        "numero_cuota": "Número correlativo de la cuota dentro del crédito (1, 2, 3, ...).",
        "fecha_vencimiento": "Fecha límite de pago de la cuota.",
        "monto_capital": "Parte de la cuota que amortiza capital.",
        "monto_interes": "Parte de la cuota que corresponde a intereses.",
        "monto_cuota": "Monto total de la cuota (capital + interés) en la moneda del crédito.",
    }, "no"),
    f"silver.{my_prefix}_pagos": ("silver", "Pagos válidos del día unidos a su cuota y crédito, con las reglas de negocio de mora ya calculadas.", {
        "pago_id": "Código único del pago.",
        "credito_id": "Crédito al que se aplica el pago.",
        "numero_cuota": "Cuota que se está pagando.",
        "agencia_id": "Agencia del crédito pagado.",
        "producto": "Tipo de crédito pagado.",
        "moneda": "Moneda original del crédito.",
        "fecha_vencimiento": "Fecha de vencimiento de la cuota pagada.",
        "fecha_pago": "Fecha en que se recibió el pago.",
        "dias_atraso": "Días entre el vencimiento y el pago; 0 si se pagó a tiempo o por adelantado.",
        "monto_pagado": "Monto pagado en la moneda del crédito.",
        "monto_pagado_pen": "Monto pagado en soles.",
        "canal": "Canal de pago: Agencia, App, Banca Por Internet o Agente.",
        "con_atraso": "Regla de negocio: 1 si el pago llegó después del vencimiento, 0 si no.",
        "monto_con_atraso_pen": "Monto pagado en soles si el pago llegó con atraso; 0 si llegó a tiempo.",
        "dias_atraso_si_atrasado": "Días de atraso solo para pagos atrasados; vacío si llegó a tiempo.",
        "tramo_atraso": "Tramo de mora según días de atraso: Al día, 1-30, 31-60, 61-90 o Más de 90.",
    }, "no"),

    # ---------------- Gold: Data Product publicado ----------------
    f"gold.{my_prefix}_recaudacion_agencia": ("gold",
        "DATA PRODUCT Monitor de Cobranza por Agencia. Recaudación del día y comportamiento de pago por agencia. "
        "Una fila por agencia y fecha de corte. Consumidores: administradores de agencia, Gerencia de Cobranzas y Riesgos.", {
        "fecha_corte": "Fecha de los datos procesados (parámetro fecha_corte del pipeline).",
        "agencia_id": "Código único de la agencia.",
        "nombre_agencia": "Nombre de la agencia.",
        "region": "Región de la agencia.",
        "administrador": "Administrador responsable de la agencia.",
        "correo_administrador": "Correo del administrador, destinatario del reporte diario.",
        "pagos": "Número de pagos recibidos en el día.",
        "monto_recaudado_pen": "Monto total cobrado en el día, en soles.",
        "pagos_con_atraso": "Número de pagos que llegaron después del vencimiento de su cuota.",
        "monto_con_atraso_pen": "Monto cobrado en el día que correspondía a cuotas vencidas, en soles.",
        "pct_pagos_con_atraso": "Porcentaje de pagos del día que llegaron con atraso (0 a 100).",
        "atraso_promedio_dias": "Días promedio de atraso de los pagos atrasados; vacío si no hubo atrasos.",
        "atraso_maximo_dias": "Mayor número de días de atraso entre los pagos del día.",
        "pagos_tramo_1_30": "Pagos con 1 a 30 días de atraso.",
        "pagos_tramo_31_60": "Pagos con 31 a 60 días de atraso.",
        "pagos_tramo_61_90": "Pagos con 61 a 90 días de atraso.",
        "pagos_tramo_mas_90": "Pagos con más de 90 días de atraso.",
    }, "si"),
    f"gold.{my_prefix}_cartera_agencia": ("gold",
        "DATA PRODUCT Monitor de Cobranza por Agencia. Tamaño y composición de la cartera de créditos por agencia. "
        "Una fila por agencia y fecha de corte.", {
        "fecha_corte": "Fecha de los datos procesados (parámetro fecha_corte del pipeline).",
        "agencia_id": "Código único de la agencia.",
        "nombre_agencia": "Nombre de la agencia.",
        "region": "Región de la agencia.",
        "creditos": "Número de créditos desembolsados por la agencia.",
        "clientes": "Número de clientes distintos con créditos en la agencia.",
        "monto_desembolsado_pen": "Monto total desembolsado por la agencia, en soles.",
        "ticket_promedio_pen": "Monto promedio desembolsado por crédito, en soles.",
        "creditos_consumo": "Créditos del producto Consumo.",
        "creditos_mypes": "Créditos del producto Mypes.",
        "creditos_vehicular": "Créditos del producto Vehicular.",
        "creditos_hipotecario": "Créditos del producto Hipotecario.",
    }, "no"),
}

# COMMAND ----------

# 1) Diccionario de datos: comentarios de tabla y de columna
avisos = []
for tabla_rel, (capa, desc_tabla, columnas, pii) in diccionario.items():
    tabla = f"{my_catalog}.{tabla_rel}"
    spark.sql(f"COMMENT ON TABLE {tabla} IS '{q(desc_tabla)}'")
    existentes = set(spark.table(tabla).columns)
    for col, desc in columnas.items():
        if col not in existentes:
            raise ValueError(f"El diccionario describe la columna {col}, que no existe en {tabla}")
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {col} COMMENT '{q(desc)}'")
    sin_doc = [c for c in existentes if columnas and c not in columnas]
    if sin_doc:
        avisos.append(f"{tabla}: columnas sin descripción {sin_doc}")
    print(f"Documentada: {tabla} ({len(columnas)} columnas)")

for a in avisos:
    print("AVISO:", a)

# COMMAND ----------

# 2) Metadatos de Data Mesh: propiedades de tabla (siempre) y etiquetas de Unity Catalog (si el workspace lo permite)
for tabla_rel, (capa, _, _, pii) in diccionario.items():
    tabla = f"{my_catalog}.{tabla_rel}"
    props = {
        "data_mesh.dominio": DOMINIO,
        "data_mesh.data_product": DATA_PRODUCT if capa == "gold" else "componente_interno",
        "data_mesh.owner": OWNER,
        "data_mesh.equipo": EQUIPO,
        "data_mesh.capa": capa,
        "data_mesh.contiene_pii": pii,
    }
    lista = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
    spark.sql(f"ALTER TABLE {tabla} SET TBLPROPERTIES ({lista})")
    try:
        tags = ", ".join(f"'{k.split('.')[1]}' = '{v}'" for k, v in props.items())
        spark.sql(f"ALTER TABLE {tabla} SET TAGS ({tags})")
    except Exception as e:
        print(f"No se pudieron poner etiquetas en {tabla} (se mantienen las propiedades): {primera_linea(e)}")
print("Metadatos de Data Mesh aplicados")

# COMMAND ----------

# 3) Permisos: lectura del Data Product (Gold) para los consumidores
consumidores = ["administradores_agencia", "gerencia_cobranzas", "riesgos"]
sentencias = [f"GRANT SELECT ON TABLE {my_catalog}.gold.{my_prefix}_{t} TO `{g}`"
              for t in ("recaudacion_agencia", "cartera_agencia") for g in consumidores]

if aplicar_permisos:
    for s in sentencias:
        try:
            spark.sql(s)
            print("Aplicado:", s)
        except Exception as e:
            print(f"No aplicado ({primera_linea(e)}): {s}")
else:
    print("Permisos propuestos (cambia aplicar_permisos a 'si' para aplicarlos):")
    for s in sentencias:
        print("  ", s)

# COMMAND ----------

# 4) Diccionario publicado: lo que cualquier consumidor ve en Unity Catalog
display(spark.sql(f"""
    SELECT table_schema AS capa, table_name AS tabla, column_name AS columna, data_type AS tipo, comment AS descripcion
    FROM {my_catalog}.information_schema.columns
    WHERE table_schema IN ('silver', 'gold') AND table_name LIKE '{my_prefix}\\_%'
    ORDER BY table_schema DESC, table_name, ordinal_position
"""))
