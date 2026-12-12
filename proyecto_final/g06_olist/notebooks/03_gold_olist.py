# Databricks notebook source
# MAGIC %md
# MAGIC # Operaciones · Puntualidad de las entregas Olist
# MAGIC Siguiendo el ejemplo de ventas de UTEC Retail, una tabla de negocio alimenta varias consultas.
# MAGIC Cada fila reúne pedidos elegibles del mismo mes prometido, origen aproximado, destino y vendedor o categoría.
# MAGIC El origen es el estado registrado del vendedor. El destino es el estado del cliente. Los grupos indeterminados participan en los totales.
# MAGIC Las consultas finales son de lectura. Seleccionar el primer día del mes, el estado de destino y el de origen en los parámetros.
# MAGIC La publicación procesa el histórico completo. Los filtros solo se aplican al consultar.

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo_producto", "g06_ops_entregas")
dbutils.widgets.text("mes_consulta", "2018-03-01")
dbutils.widgets.text("destino_consulta", "SP")
dbutils.widgets.text("origen_consulta", "RJ")
catalogo = dbutils.widgets.get("catalogo_producto").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalogo):
    raise ValueError("Nombre de catálogo inválido")

tabla_gold = f"{catalogo}.gold.last_olist_retrasos_ruta_vendedor_mes"
silver = spark.table(f"{catalogo}.silver.olist_entregas_pedido")
elegibles = silver.where("elegible")
ruta = ["mes_prometido", "origen", "destino"]
grano = [*ruta, "vendedor_o_categoria"]

# COMMAND ----------

# Un ID de Olist identifica al vendedor único. En los demás pedidos se conserva
# la categoría multivendedor o sin_vendedor_identificable asignada en Silver.
base = elegibles.withColumn("vendedor_o_categoria", F.coalesce("seller_id", "asignacion_vendedor"))

def conteos_pedido():
    def contar_senal(valor):
        return F.count(F.when(F.col("tardio") & (F.col("senal_traspaso") == valor), 1))
    return [
        F.count("*").alias("entregados_elegibles"),
        F.count(F.when(F.col("tardio"), 1)).alias("tardios"),
        contar_senal("dentro_del_plazo").alias("traspaso_dentro"),
        contar_senal("posterior_al_plazo").alias("traspaso_posterior"),
        contar_senal("sin_evidencia_suficiente").alias("sin_evidencia"),
        F.sum("dias_atraso").alias("dias_atraso_total"),
        F.count(F.when(F.col("tardio"), F.col("calificacion"))).alias("tardios_evaluados"),
        F.count(F.when(F.col("tardio") & (F.col("calificacion") <= 2), 1)).alias("tardios_nota_baja"),
        F.count(F.when(~F.col("tardio"), F.col("calificacion"))).alias("puntuales_evaluados"),
        F.count(F.when(~F.col("tardio") & (F.col("calificacion") <= 2), 1)).alias("puntuales_nota_baja"),
    ]

gold = base.groupBy(*grano).agg(*conteos_pedido())
medidas = ["entregados_elegibles", "tardios", "traspaso_dentro", "traspaso_posterior", "sin_evidencia",
           "dias_atraso_total", "tardios_evaluados", "tardios_nota_baja", "puntuales_evaluados", "puntuales_nota_baja"]

# COMMAND ----------

# Antes de publicar, verificar el denominador, la clave y la clasificación de todos los tardíos.
n_elegibles, ids_unicos = elegibles.agg(F.count("*"), F.countDistinct("order_id")).first()
if n_elegibles != 96470 or ids_unicos != n_elegibles:
    raise ValueError(f"Revisar Silver: {n_elegibles} elegibles y {ids_unicos} IDs distintos")

grupos, claves, pedidos = gold.agg(
    F.count("*"), F.countDistinct(*grano), F.sum("entregados_elegibles")
).first()
if grupos != claves or pedidos != n_elegibles:
    raise ValueError("El grano o el total de pedidos Gold difiere del contrato")
if gold.where("tardios > entregados_elegibles OR "
              "traspaso_dentro + traspaso_posterior + sin_evidencia <> tardios").take(1):
    raise ValueError("Los conteos de alguna fila Gold no concilian")

# Conciliar cada ruta de cada mes contra pedidos de Silver, incluidos los indeterminados.
por_ruta_silver = elegibles.groupBy(*ruta).agg(*conteos_pedido()).select(*ruta, *medidas)
por_ruta_gold = gold.groupBy(*ruta).agg(*[F.sum(m).alias(m) for m in medidas]).select(*ruta, *medidas)
if por_ruta_silver.exceptAll(por_ruta_gold).take(1) or por_ruta_gold.exceptAll(por_ruta_silver).take(1):
    raise ValueError("Las rutas de Gold difieren de Silver")

# COMMAND ----------

# Recarga completa del histórico fijo. La relectura contrasta claves y las cinco medidas.
ref_marzo = gold.where("mes_prometido = DATE '2018-03-01'").agg(*[F.sum(m) for m in medidas]).first()
if tuple(ref_marzo) != (8556, 1415, 1208, 204, 3, 17116, 1375, 964, 7015, 741):
    raise ValueError(f"Medidas de marzo inesperadas: {ref_marzo}")
gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabla_gold)
publicada = spark.table(tabla_gold).select(*grano, *medidas)
esperada = gold.select(*grano, *medidas)
if publicada.exceptAll(esperada).take(1) or esperada.exceptAll(publicada).take(1):
    raise ValueError("La tabla Delta publicada difiere del resultado validado")
print(f"GOLD_G06_OK: {grupos} filas agregadas, {pedidos} pedidos elegibles en {tabla_gold}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 · ¿En qué destinos se concentran los pedidos tardíos?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT destino,
# MAGIC        SUM(entregados_elegibles) AS elegibles,
# MAGIC        SUM(tardios) AS pedidos_tardios,
# MAGIC        ROUND(100.0 * TRY_DIVIDE(SUM(tardios), SUM(entregados_elegibles)), 2) AS tasa_tardanza_pct,
# MAGIC        SUM(dias_atraso_total) AS dias_acumulados,
# MAGIC        ROUND(TRY_DIVIDE(SUM(dias_atraso_total), SUM(tardios)), 2) AS dias_por_tardio,
# MAGIC        SUM(traspaso_dentro) AS tardios_traspaso_dentro,
# MAGIC        SUM(traspaso_posterior) AS tardios_traspaso_posterior,
# MAGIC        SUM(sin_evidencia) AS tardios_sin_evidencia
# MAGIC FROM IDENTIFIER(CONCAT(TRIM(:catalogo_producto), '.gold.last_olist_retrasos_ruta_vendedor_mes'))
# MAGIC WHERE mes_prometido = CAST(:mes_consulta AS DATE)
# MAGIC GROUP BY destino
# MAGIC ORDER BY pedidos_tardios DESC, tasa_tardanza_pct DESC, destino

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 · ¿Qué rutas explican los tardíos del destino seleccionado?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT origen, destino,
# MAGIC        SUM(entregados_elegibles) AS elegibles,
# MAGIC        SUM(tardios) AS pedidos_tardios,
# MAGIC        ROUND(100.0 * TRY_DIVIDE(SUM(tardios), SUM(entregados_elegibles)), 2) AS tasa_tardanza_pct,
# MAGIC        SUM(dias_atraso_total) AS dias_acumulados,
# MAGIC        ROUND(TRY_DIVIDE(SUM(dias_atraso_total), SUM(tardios)), 2) AS dias_por_tardio,
# MAGIC        SUM(traspaso_dentro) AS tardios_traspaso_dentro,
# MAGIC        SUM(traspaso_posterior) AS tardios_traspaso_posterior,
# MAGIC        SUM(sin_evidencia) AS tardios_sin_evidencia
# MAGIC FROM IDENTIFIER(CONCAT(TRIM(:catalogo_producto), '.gold.last_olist_retrasos_ruta_vendedor_mes'))
# MAGIC WHERE mes_prometido = CAST(:mes_consulta AS DATE)
# MAGIC   AND destino = UPPER(TRIM(:destino_consulta))
# MAGIC GROUP BY origen, destino
# MAGIC ORDER BY pedidos_tardios DESC, tasa_tardanza_pct DESC, origen, destino

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · ¿Qué vendedores de esa ruta conviene investigar y por qué?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT origen, destino, vendedor_o_categoria,
# MAGIC        SUM(entregados_elegibles) AS elegibles,
# MAGIC        SUM(tardios) AS pedidos_tardios,
# MAGIC        ROUND(100.0 * TRY_DIVIDE(SUM(tardios), SUM(entregados_elegibles)), 2) AS tasa_tardanza_pct,
# MAGIC        SUM(dias_atraso_total) AS dias_acumulados,
# MAGIC        ROUND(TRY_DIVIDE(SUM(dias_atraso_total), SUM(tardios)), 2) AS dias_por_tardio,
# MAGIC        SUM(traspaso_dentro) AS tardios_traspaso_dentro,
# MAGIC        SUM(traspaso_posterior) AS tardios_traspaso_posterior,
# MAGIC        SUM(sin_evidencia) AS tardios_sin_evidencia
# MAGIC FROM IDENTIFIER(CONCAT(TRIM(:catalogo_producto), '.gold.last_olist_retrasos_ruta_vendedor_mes'))
# MAGIC WHERE mes_prometido = CAST(:mes_consulta AS DATE)
# MAGIC   AND destino = UPPER(TRIM(:destino_consulta))
# MAGIC   AND origen = UPPER(TRIM(:origen_consulta))
# MAGIC GROUP BY origen, destino, vendedor_o_categoria
# MAGIC ORDER BY pedidos_tardios DESC, tasa_tardanza_pct DESC, origen, destino, vendedor_o_categoria

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT SUM(entregados_elegibles) AS entregados, SUM(tardios) AS tardios,
# MAGIC        ROUND(100 * TRY_DIVIDE(SUM(tardios), SUM(entregados_elegibles)), 2) AS pct_tardios,
# MAGIC        ROUND(TRY_DIVIDE(SUM(dias_atraso_total), SUM(tardios)), 2) AS dias_por_tardio,
# MAGIC        SUM(tardios_evaluados) AS evaluados_tardios, SUM(tardios_nota_baja) AS bajas_tardios,
# MAGIC        ROUND(100 * TRY_DIVIDE(SUM(tardios_nota_baja), SUM(tardios_evaluados)), 2) AS pct_bajas_tardios,
# MAGIC        SUM(puntuales_evaluados) AS evaluados_puntuales, SUM(puntuales_nota_baja) AS bajas_puntuales,
# MAGIC        ROUND(100 * TRY_DIVIDE(SUM(puntuales_nota_baja), SUM(puntuales_evaluados)), 2) AS pct_bajas_puntuales
# MAGIC FROM IDENTIFIER(CONCAT(TRIM(:catalogo_producto), '.gold.last_olist_retrasos_ruta_vendedor_mes'))
# MAGIC WHERE mes_prometido = CAST(:mes_consulta AS DATE)

# COMMAND ----------

# Referencias del parcial para marzo de 2018 (mes prometido).
# Los filtros siguen los mismos niveles que las tres consultas de Operaciones.
marzo = spark.table(tabla_gold).where("mes_prometido = DATE '2018-03-01'")
petropolis = "620c87c171fb2a6dd6e8bb4dec959fc6"
maringa = "88460e8ebdecbfecb5f9601833981930"
referencias = [
    ("Brasil", {}, (8556, 1415)),
    ("Destino RJ", {"destino": "RJ"}, (1061, 397)),
    ("Destino SP", {"destino": "SP"}, (3450, 338)),
    ("SP a SP", {"destino": "SP", "origen": "SP"}, (2481, 252)),
    ("RJ a SP", {"destino": "SP", "origen": "RJ"}, (115, 35)),
    ("PR a SP", {"destino": "SP", "origen": "PR"}, (403, 24)),
    ("Petropolis", {"destino": "SP", "origen": "RJ", "vendedor_o_categoria": petropolis}, (39, 11, 11, 0, 0)),
    ("Maringa", {"destino": "SP", "origen": "PR", "vendedor_o_categoria": maringa}, (44, 11, 0, 11, 0)),
]
for caso, filtros, esperado in referencias:
    seleccion = marzo
    for columna, valor in filtros.items():
        seleccion = seleccion.where(F.col(columna) == valor)
    observado = tuple(seleccion.agg(*[F.sum(m) for m in medidas]).first())
    if observado[:len(esperado)] != esperado:
        raise ValueError(f"{caso}: {observado} difiere de {esperado}")
    print(f"{caso}: {observado}")
print("GOLD_MARZO_OK: 8 referencias conciliadas")

# COMMAND ----------

# Diccionario del producto. Aplicar después de la recarga y verificar en Unity Catalog.
comentario_tabla = "Pedidos elegibles y tardíos de Olist por mes prometido, ruta y vendedor o categoría, con días de atraso, señal de traspaso y calificaciones por puntualidad."
comentarios = {
    "dias_atraso_total": "Suma de días calendario de atraso de los pedidos del grupo.",
    "tardios_evaluados": "Pedidos tardíos con una sola reseña.",
    "tardios_nota_baja": "Pedidos tardíos con reseña única de una o dos estrellas.",
    "puntuales_evaluados": "Pedidos puntuales con una sola reseña.",
    "puntuales_nota_baja": "Pedidos puntuales con reseña única de una o dos estrellas.",
    "mes_prometido": "Primer día del mes de entrega prometido al cliente.",
    "origen": "Estado del vendedor único, usado como origen aproximado. INDETERMINADO si falta el estado válido o un vendedor único.",
    "destino": "Estado del cliente. INDETERMINADO si falta un estado válido.",
    "vendedor_o_categoria": "ID del vendedor único, multivendedor o sin_vendedor_identificable.",
    "entregados_elegibles": "Pedidos entregados con fechas válidas de promesa y entrega. Denominador de la tasa de tardanza.",
    "tardios": "Pedidos elegibles entregados después del día prometido. Numerador de la tasa de tardanza.",
    "traspaso_dentro": "Pedidos tardíos traspasados al transportista hasta el día límite de despacho, inclusive.",
    "traspaso_posterior": "Pedidos tardíos traspasados al transportista después del día límite de despacho.",
    "sin_evidencia": "Pedidos tardíos sin datos suficientes para determinar si el traspaso ocurrió a tiempo."
}

if set(spark.table(tabla_gold).columns) != set(comentarios):
    raise ValueError("El diccionario debe cubrir exactamente las columnas publicadas")

spark.sql(f"COMMENT ON TABLE {tabla_gold} IS '{comentario_tabla}'")
for columna, descripcion in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla_gold} ALTER COLUMN `{columna}` COMMENT '{descripcion}'")

nombre_tabla = tabla_gold.split(".")[-1]
filtro = (F.col("table_schema") == "gold") & (F.col("table_name") == nombre_tabla)
tabla_uc = spark.table(f"{catalogo}.information_schema.tables").where(filtro).select("comment").first()
columnas_uc = spark.table(f"{catalogo}.information_schema.columns").where(filtro).select("column_name", "comment")
guardados = {fila.column_name: fila.comment for fila in columnas_uc.collect()}
if tabla_uc is None or tabla_uc.comment != comentario_tabla or guardados != comentarios:
    raise ValueError(f"El diccionario de Unity Catalog difiere del esperado en {tabla_gold}")
print(f"DICCIONARIO_GOLD_OK: comentario de tabla y {len(guardados)} columnas verificados en Unity Catalog")
