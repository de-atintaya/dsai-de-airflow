# Databricks notebook source
# Configuración y funciones comunes. Los demás notebooks la cargan con %run ./00_config
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "g03_mkt_spotify_intel", "Catálogo producto 1 (Marketing)")
dbutils.widgets.text("catalog_aar", "g03_aar_artist_scouting", "Catálogo producto 2 (A&R)")
dbutils.widgets.text("storage_account", "", "Storage account de Azure")
dbutils.widgets.text("container", "datalake", "Contenedor")
dbutils.widgets.text("secret", "", "scope/clave con la access key (opcional)")

catalog = dbutils.widgets.get("catalog")
catalog_aar = dbutils.widgets.get("catalog_aar")
cuenta = dbutils.widgets.get("storage_account")
contenedor = dbutils.widgets.get("container")
secret = dbutils.widgets.get("secret")

# Si no hay external location en Unity Catalog, se usa la access key guardada en un secret scope
if secret:
    scope, clave = secret.split("/")
    spark.conf.set(f"fs.azure.account.key.{cuenta}.dfs.core.windows.net", dbutils.secrets.get(scope, clave))

RAW = f"abfss://{contenedor}@{cuenta}.dfs.core.windows.net/raw/airflow/G3"


def cast_seguro(columna, tipo):
    # try_cast devuelve null cuando el valor no se puede convertir, en vez de romper el notebook
    return F.expr(f"try_cast(`{columna}` as {tipo})")


def separar_validos(df, reglas):
    """reglas: lista de (nombre, condición). Devuelve (filas válidas, filas rechazadas con su motivo)."""
    motivo = F.lit(None).cast("string")
    for nombre, condicion in reversed(reglas):
        motivo = F.when(~F.coalesce(condicion, F.lit(False)), F.lit(nombre)).otherwise(motivo)
    df = df.withColumn("motivo_rechazo", motivo)
    return df.filter("motivo_rechazo is null").drop("motivo_rechazo"), df.filter("motivo_rechazo is not null")


def quitar_duplicados(df, llave, orden="_ingested_at"):
    w = Window.partitionBy(*llave).orderBy(F.col(orden).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def registrar_dq(tabla, entrada, validas, rechazadas=0):
    spark.createDataFrame(
        [(tabla, entrada, validas, rechazadas)],
        "tabla string, filas_entrada long, filas_validas long, filas_rechazadas long",
    ).withColumn("ejecutado_en", F.current_timestamp()).write.mode("append").saveAsTable(f"{catalog}.silver.dq_log")
