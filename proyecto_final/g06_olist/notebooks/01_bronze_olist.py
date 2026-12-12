# Databricks notebook source
# MAGIC %md
# MAGIC # Entregas de Olist · Raw → Bronze
# MAGIC Una tabla Delta por CSV, siguiendo la organización de Bronze del ejemplo de ventas de UTEC Retail.
# MAGIC Esta carga completa corresponde al histórico del parcial. Al repetirla se reemplaza la versión de cada tabla.
# MAGIC Las columnas del CSV se conservan como texto, incluidos los prefijos postales con ceros iniciales.
# MAGIC La fecha de ingesta identifica la carga. Las fechas de negocio se interpretan en Silver.

# COMMAND ----------

import re
from functools import reduce
from operator import or_

from pyspark.sql import functions as F

dbutils.widgets.text("ruta_raw", "abfss://datalake@stmcdiade.dfs.core.windows.net/raw/G6/olist")
dbutils.widgets.text("catalogo_producto", "g06_ops_entregas")
dbutils.widgets.text("prefijo_tablas", "raw_olist_")

ruta_raw = dbutils.widgets.get("ruta_raw").strip().rstrip("/")
catalogo = dbutils.widgets.get("catalogo_producto").strip()
prefijo = dbutils.widgets.get("prefijo_tablas").strip()
for nombre in (catalogo, prefijo):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", nombre):
        raise ValueError(f"Identificador de catálogo o prefijo inválido: {nombre!r}")

# COMMAND ----------

# Cabeceras, claves y filas contrastadas con los archivos del parcial.
fuentes = {
    "orders": (
        "order_id customer_id order_status order_purchase_timestamp order_approved_at "
        "order_delivered_carrier_date order_delivered_customer_date order_estimated_delivery_date",
        ["order_id"], 99441,
    ),
    "customers": (
        "customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state",
        ["customer_id"], 99441,
    ),
    "order_items": (
        "order_id order_item_id product_id seller_id shipping_limit_date price freight_value",
        ["order_id", "order_item_id"], 112650,
    ),
    "order_reviews": (
        "review_id order_id review_score review_comment_title review_comment_message review_creation_date review_answer_timestamp",
        ["order_id", "review_id"], 99224,
    ),
    "sellers": (
        "seller_id seller_zip_code_prefix seller_city seller_state",
        ["seller_id"], 3095,
    ),
}


def validar_claves(df, claves, esperado, origen):
    falta_clave = reduce(or_, [
        F.col(c).isNull() | (F.trim(F.col(c)) == "") for c in claves
    ])
    control = df.agg(
        F.count("*").alias("filas"),
        F.countDistinct(*claves).alias("claves_distintas"),
        F.count(F.when(falta_clave, 1)).alias("claves_incompletas"),
    ).first()
    if tuple(control) != (esperado, esperado, 0):
        raise ValueError(f"{origen}: esperado {esperado} filas y claves completas únicas; observado {control}")
    return control

# COMMAND ----------

# Validar las cinco fuentes antes de escribir la primera tabla.
entradas = {}
for entidad, (cabecera, claves, esperado) in fuentes.items():
    archivo = f"{ruta_raw}/olist_{entidad}_dataset.csv"
    lector = spark.read.options(header=True, inferSchema=False, mode="FAILFAST")
    if entidad == "order_reviews":
        lector = lector.options(multiLine=True, escape='"')
    df = lector.csv(archivo)
    if df.columns != cabecera.split():
        raise ValueError(f"Cabecera inesperada en {archivo}: {df.columns}")
    validar_claves(df, claves, esperado, archivo)
    if entidad == "order_reviews":
        if df.where("review_score IS NULL OR review_score NOT IN ('1','2','3','4','5')").take(1):
            raise ValueError("Calificación inválida en Raw")
        if df.select("order_id").distinct().count() != 98673:
            raise ValueError("Cobertura inesperada de pedidos con reseña")
    entradas[entidad] = df

# COMMAND ----------

resumen = []
for entidad, df in entradas.items():
    _, claves, esperado = fuentes[entidad]
    tabla = f"{catalogo}.bronze.{prefijo}{entidad}"
    salida = df.withColumn("fecha_ingesta", F.current_timestamp())
    salida.write.format("delta").mode("overwrite").saveAsTable(tabla)

    bronze = spark.table(tabla)
    if bronze.dtypes != salida.dtypes:
        raise ValueError(f"El esquema escrito en {tabla} difiere del esquema de salida")
    observado = validar_claves(bronze, claves, esperado, tabla)
    resumen.append((tabla, esperado, observado.filas, observado.claves_distintas))

display(spark.createDataFrame(resumen, ["tabla", "filas_raw", "filas_bronze", "claves_distintas"]))

# COMMAND ----------

# Conciliación de claves en ambos sentidos entre el CSV y la tabla Delta.
for entidad, df in entradas.items():
    _, claves, _ = fuentes[entidad]
    tabla = f"{catalogo}.bronze.{prefijo}{entidad}"
    raw_ids = df.select(*claves)
    bronze_ids = spark.table(tabla).select(*claves)
    solo_raw = raw_ids.exceptAll(bronze_ids).count()
    solo_bronze = bronze_ids.exceptAll(raw_ids).count()
    print(f"{entidad}: solo_raw={solo_raw}, solo_bronze={solo_bronze}")
    if solo_raw or solo_bronze:
        raise ValueError(f"Diferencias de claves en {tabla}")
print("BRONZE_G06_OK: cinco tablas conciliadas con Raw")
