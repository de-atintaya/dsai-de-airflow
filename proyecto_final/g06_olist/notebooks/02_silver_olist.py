# Databricks notebook source
# MAGIC %md
# MAGIC # Entregas Olist · Una fila por pedido
# MAGIC Como en la Silver de ventas de UTEC Retail, integramos las fuentes Bronze en una entidad que Gold podrá consultar.
# MAGIC Aquí la entidad es el pedido. Primero resumimos los ítems. Después enriquecemos todos los pedidos mediante uniones izquierdas.
# MAGIC Un pedido con varios vendedores conserva su destino y queda con origen indeterminado, incluso cuando los vendedores comparten estado.
# MAGIC La última celda publica una tabla Delta tras superar los controles sobre el histórico fijo del parcial.

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo_producto", "g06_ops_entregas")
dbutils.widgets.text("prefijo_tablas", "raw_olist_")
catalogo = dbutils.widgets.get("catalogo_producto").strip()
prefijo = dbutils.widgets.get("prefijo_tablas").strip()
for nombre in (catalogo, prefijo):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", nombre):
        raise ValueError(f"Identificador inválido: {nombre!r}")

bronze = f"{catalogo}.bronze.{prefijo}"
tabla_silver = f"{catalogo}.silver.olist_entregas_pedido"
pedidos = spark.table(bronze + "orders")
clientes = spark.table(bronze + "customers")
items = spark.table(bronze + "order_items")
vendedores = spark.table(bronze + "sellers")

# COMMAND ----------

def dia(columna):
    # Olist entrega fechas locales sin zona horaria. Un valor inválido queda nulo.
    return F.expr(f"CAST(try_cast({columna} AS TIMESTAMP_NTZ) AS DATE)")


def estado(columna):
    estados_br = "AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO".split()
    valor = F.upper(F.trim(F.col(columna)))
    return F.when(valor.isin(estados_br), valor)


def exigir_clave_unica(df, clave):
    control = df.agg(F.count("*"), F.countDistinct(clave)).first()
    if control[0] != control[1]:
        raise ValueError(f"Hay claves nulas o repetidas en {clave}: {control}")
    return control[0]


n_pedidos = exigir_clave_unica(pedidos, "order_id")
exigir_clave_unica(clientes, "customer_id")
exigir_clave_unica(vendedores, "seller_id")

# COMMAND ----------

items_pedido = (
    items.select("order_id", F.when(F.trim("seller_id") != "", F.trim("seller_id")).alias("seller_id"),
                 dia("shipping_limit_date").alias("limite"))
    .groupBy("order_id")
    .agg(F.count("*").alias("n_items"),
         F.count("seller_id").alias("items_con_vendedor"),
         F.countDistinct("seller_id").alias("n_vendedores"),
         F.min("seller_id").alias("candidato"),
         F.count("limite").alias("items_con_limite"),
         F.min("limite").alias("limite_min"),
         F.max("limite").alias("limite_max"))
    .withColumn("seller_id", F.when(
        (F.col("n_vendedores") == 1) & (F.col("items_con_vendedor") == F.col("n_items")),
        F.col("candidato")))
    .drop("candidato")
)

resenas = (
    spark.table(bronze + "order_reviews").groupBy("order_id")
    .agg(F.count("*").alias("n_resenas"), F.max(F.col("review_score").cast("int")).alias("puntuacion"))
    .withColumn("calificacion", F.when(F.col("n_resenas") == 1, F.col("puntuacion")))
    .drop("puntuacion")
)

base = (
    pedidos.select("order_id", "customer_id", "order_status",
                   dia("order_approved_at").alias("dia_aprobacion"),
                   dia("order_estimated_delivery_date").alias("dia_prometido"),
                   dia("order_delivered_carrier_date").alias("dia_traspaso"),
                   dia("order_delivered_customer_date").alias("dia_entrega"))
    .join(resenas, "order_id", "left").fillna(0, subset=["n_resenas"])
    .join(items_pedido, "order_id", "left")
    .join(clientes.select("customer_id", estado("customer_state").alias("destino")), "customer_id", "left")
    .join(vendedores.select("seller_id", estado("seller_state").alias("origen"), "seller_city"), "seller_id", "left")
    .fillna(0, subset=["n_items", "n_vendedores", "items_con_vendedor", "items_con_limite"])
    .withColumn("asignacion_vendedor",
                F.when(F.col("n_vendedores") > 1, "multivendedor")
                .when(F.col("seller_id").isNotNull(), "vendedor_unico")
                .otherwise("sin_vendedor_identificable"))
    .withColumn("motivo_origen",
                F.when(F.col("asignacion_vendedor") != "vendedor_unico", F.col("asignacion_vendedor"))
                .when(F.col("origen").isNull(), "sin_estado_valido_del_vendedor"))
    .withColumn("motivo_destino", F.when(F.col("destino").isNull(), "sin_estado_valido_del_cliente"))
    .fillna("INDETERMINADO", subset=["origen", "destino"])
    .withColumn("ruta", F.concat_ws(" → ", "origen", "destino"))
)

# COMMAND ----------

silver = (
    base.withColumn("mes_prometido", F.trunc("dia_prometido", "month"))
    .withColumn("motivo_exclusion",
                F.when(~F.col("order_status").eqNullSafe("delivered"), "pedido_no_entregado")
                .when(F.col("dia_prometido").isNull(), "sin_fecha_prometida_valida")
                .when(F.col("dia_entrega").isNull(), "sin_fecha_entrega_valida"))
    .withColumn("elegible", F.col("motivo_exclusion").isNull())
    .withColumn("tardio", F.when(F.col("elegible"), F.col("dia_entrega") > F.col("dia_prometido")))
    .withColumn("dias_atraso", F.when(F.col("elegible"),
                F.greatest(F.lit(0), F.datediff("dia_entrega", "dia_prometido"))))
    .withColumn("motivo_sin_evidencia", F.when(F.col("tardio"),
                F.when(F.col("asignacion_vendedor") != "vendedor_unico", F.col("asignacion_vendedor"))
                .when(F.col("items_con_limite") != F.col("n_items"), "falta_limite_de_despacho")
                .when(F.col("limite_min") != F.col("limite_max"), "limites_en_dias_distintos")
                .when(F.col("dia_traspaso").isNull(), "falta_fecha_de_traspaso")
                .when(F.col("dia_aprobacion").isNull(), "falta_fecha_de_aprobacion")
                .when((F.col("dia_traspaso") < F.col("dia_aprobacion")) |
                      (F.col("dia_traspaso") > F.col("dia_entrega")), "secuencia_incoherente")))
    .withColumn("senal_traspaso", F.when(F.col("tardio"),
                F.when(F.col("motivo_sin_evidencia").isNotNull(), "sin_evidencia_suficiente")
                .when(F.col("dia_traspaso") <= F.col("limite_min"), "dentro_del_plazo")
                .otherwise("posterior_al_plazo")))
)

# COMMAND ----------

# Controles previos a la escritura. Los valores históricos corresponden a esta entrega del curso.
if exigir_clave_unica(silver, "order_id") != n_pedidos or n_pedidos != 99441:
    raise ValueError("Silver debe conservar los 99.441 pedidos de Bronze una sola vez")
if silver.where("elegible").count() != 96470:
    raise ValueError("Se esperaban 96.470 pedidos elegibles en el histórico")
marzo = silver.where("elegible AND mes_prometido = DATE '2018-03-01'")
control_marzo = marzo.agg(
    F.count("*"), F.count(F.when(F.col("tardio"), 1)),
    F.count(F.when(F.col("asignacion_vendedor") == "multivendedor", 1))
).first()
if tuple(control_marzo) != (8556, 1415, 67):
    raise ValueError(f"Marzo de 2018 difiere del parcial: {control_marzo}")
if silver.where("asignacion_vendedor <> 'vendedor_unico' AND "
                "(seller_id IS NOT NULL OR origen <> 'INDETERMINADO')").limit(1).count():
    raise ValueError("Se atribuyó vendedor u origen sin evidencia de vendedor único")
if silver.where("tardio AND senal_traspaso IS NULL").limit(1).count():
    raise ValueError("Hay pedidos tardíos sin clasificación de traspaso")

# COMMAND ----------

control_experiencia = marzo.agg(
    F.sum("dias_atraso"),
    F.count(F.when(F.col("n_resenas") == 0, 1)),
    F.count(F.when(F.col("n_resenas") > 1, 1)),
).first()
if tuple(control_experiencia) != (17116, 68, 98):
    raise ValueError(f"Duración o cobertura de reseñas inesperada: {control_experiencia}")

silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabla_silver)
publicada = spark.table(tabla_silver)
if exigir_clave_unica(publicada, "order_id") != n_pedidos:
    raise ValueError("La tabla Silver publicada difiere en cardinalidad")
display(publicada.groupBy("elegible", "motivo_exclusion").count().orderBy("elegible", "motivo_exclusion"))

# COMMAND ----------

# Evidencia de solo lectura sobre la versión Delta publicada.
detalle = spark.table(tabla_silver)
multi = F.col("n_vendedores") > 1
origen_correcto = F.col("origen").eqNullSafe("INDETERMINADO")
categoria_multi = F.col("asignacion_vendedor").eqNullSafe("multivendedor")
marzo_elegible = F.col("elegible") & (F.col("mes_prometido") == F.lit("2018-03-01").cast("date"))

def contar(condicion):
    return F.count(F.when(condicion, 1))

control = detalle.agg(
    F.count("*").alias("pedidos"),
    F.countDistinct("order_id").alias("ids_distintos"),
    contar(multi).alias("multivendedor"),
    contar(multi & origen_correcto).alias("multi_origen_indeterminado"),
    contar((multi != categoria_multi) | (multi & (~origen_correcto | F.col("seller_id").isNotNull()))).alias("errores_atribucion"),
    contar(marzo_elegible).alias("marzo_elegibles"),
    contar(marzo_elegible & F.col("tardio")).alias("marzo_tardios"),
    contar(marzo_elegible & multi).alias("marzo_multivendedor"),
).first()
print(control.asDict())
if control.pedidos != n_pedidos or control.ids_distintos != n_pedidos or control.errores_atribucion:
    raise ValueError("Revisar cardinalidad o atribución en Silver")
if (control.marzo_elegibles, control.marzo_tardios, control.marzo_multivendedor) != (8556, 1415, 67):
    raise ValueError("Los conteos publicados de marzo difieren del histórico")
print("SILVER_G06_OK")

# COMMAND ----------

# Diccionario del producto. Aplicar después de la recarga y verificar en Unity Catalog.
comentario_tabla = "Entregas de Olist al nivel de un pedido. Integra pedidos, clientes, ítems, vendedores y reseñas para determinar ruta aproximada, elegibilidad, tardanza y señal de traspaso al transportista."
comentarios = {
    "dias_atraso": "Días calendario después de la promesa. Cero si puntual y nulo si no es elegible.",
    "n_resenas": "Número de reseñas asociadas al pedido.",
    "calificacion": "Estrellas de la reseña única del pedido. Nulo si tiene cero o varias reseñas.",
    "order_id": "Identificador único del pedido Olist. Cada pedido ocupa una fila en Silver.",
    "customer_id": "Identificador del cliente asociado al pedido, usado para obtener el estado de destino.",
    "order_status": "Estado del pedido en Olist. El indicador de puntualidad requiere el estado delivered.",
    "dia_aprobacion": "Día calendario local de aprobación del pedido. Permite comprobar la secuencia de traspaso.",
    "dia_prometido": "Día calendario de entrega prometido al cliente. Es la referencia para determinar la tardanza.",
    "dia_traspaso": "Día calendario en que el pedido pasó al transportista, registrado para el pedido completo.",
    "dia_entrega": "Día calendario de entrega efectiva al cliente. Se compara con el día prometido.",
    "n_items": "Cantidad de ítems registrados en el pedido. Vale cero cuando faltan ítems asociados.",
    "items_con_vendedor": "Cantidad de ítems con identificador de vendedor informado.",
    "n_vendedores": "Cantidad de identificadores distintos de vendedor informados entre los ítems del pedido.",
    "items_con_limite": "Cantidad de ítems con un día límite de despacho válido.",
    "limite_min": "Primer día límite de despacho válido entre los ítems del pedido.",
    "limite_max": "Último día límite de despacho válido entre los ítems del pedido.",
    "seller_id": "Identificador del vendedor cuando todos los ítems identifican al mismo vendedor. Nulo en los demás casos.",
    "destino": "Estado brasileño registrado del cliente. INDETERMINADO cuando falta un estado válido.",
    "origen": "Estado brasileño registrado del vendedor único, usado como origen aproximado. INDETERMINADO si la atribución o el estado son inciertos.",
    "seller_city": "Ciudad registrada en el maestro para el vendedor único del pedido.",
    "asignacion_vendedor": "Atribución a partir de los ítems: vendedor_unico, multivendedor o sin_vendedor_identificable.",
    "motivo_origen": "Razón por la que el origen quedó indeterminado. Nulo cuando se obtuvo un estado válido del vendedor.",
    "motivo_destino": "Razón por la que el destino quedó indeterminado. Nulo cuando se obtuvo un estado válido del cliente.",
    "ruta": "Ruta dirigida desde el estado aproximado de origen hacia el estado de destino. Cada extremo conserva su categoría INDETERMINADO cuando corresponde.",
    "mes_prometido": "Primer día del mes de la fecha prometida de entrega. Define el período de análisis.",
    "motivo_exclusion": "Motivo principal de exclusión del indicador: pedido no entregado, promesa inválida o entrega inválida, en ese orden. Nulo en los elegibles.",
    "elegible": "Verdadero si el pedido figura como entregado y tiene días válidos de promesa y entrega.",
    "tardio": "Verdadero si un pedido elegible se entregó después del día prometido. Falso si llegó a tiempo y nulo si fue excluido.",
    "motivo_sin_evidencia": "Motivo por el que un pedido tardío carece de evidencia suficiente para clasificar su traspaso. Nulo en los demás casos.",
    "senal_traspaso": "Clasificación para pedidos tardíos: dentro_del_plazo, posterior_al_plazo o sin_evidencia_suficiente. Nulo para los demás pedidos."
}

if set(spark.table(tabla_silver).columns) != set(comentarios):
    raise ValueError("El diccionario debe cubrir exactamente las columnas publicadas")

spark.sql(f"COMMENT ON TABLE {tabla_silver} IS '{comentario_tabla}'")
for columna, descripcion in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla_silver} ALTER COLUMN `{columna}` COMMENT '{descripcion}'")

nombre_tabla = tabla_silver.split(".")[-1]
filtro = (F.col("table_schema") == "silver") & (F.col("table_name") == nombre_tabla)
tabla_uc = spark.table(f"{catalogo}.information_schema.tables").where(filtro).select("comment").first()
columnas_uc = spark.table(f"{catalogo}.information_schema.columns").where(filtro).select("column_name", "comment")
guardados = {fila.column_name: fila.comment for fila in columnas_uc.collect()}
if tabla_uc is None or tabla_uc.comment != comentario_tabla or guardados != comentarios:
    raise ValueError(f"El diccionario de Unity Catalog difiere del esperado en {tabla_silver}")
print(f"DICCIONARIO_SILVER_OK: comentario de tabla y {len(guardados)} columnas verificados en Unity Catalog")
