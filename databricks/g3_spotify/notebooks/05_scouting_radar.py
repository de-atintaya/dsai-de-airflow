# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

# Producto 2 (A&R). Consume solo el Gold del producto 1, por contrato: no lee Bronze ni Silver.
oportunidades = spark.table(f"{catalog}.gold.campaign_opportunities")

# Una fila por artista, con su presencia en varios países. La señal usa el mismo score del producto 1.
radar = (oportunidades.groupBy("artist")
    .agg(F.max("as_of_date").alias("as_of_date"),
         F.countDistinct("country").alias("countries_in_top50"),
         F.sort_array(F.collect_set("country")).alias("countries"),
         F.max("score").alias("best_score"),
         F.max("momentum").alias("max_momentum"),
         F.max("followers").alias("followers"),
         F.first("genres", ignorenulls=True).alias("genres"),
         F.max("artist_popularity").alias("artist_popularity"))
    .withColumn("signal",
        F.when((F.col("countries_in_top50") >= 3) & (F.col("best_score") >= 70), "Fuerte")
         .when(F.col("best_score") >= 70, "Emergente")
         .otherwise("Seguimiento"))
    .select("as_of_date", "artist", "countries_in_top50", "countries", "best_score", "max_momentum",
            "signal", "followers", "genres", "artist_popularity"))

radar.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog_aar}.gold.artist_scouting_radar")

# COMMAND ----------

t = spark.table(f"{catalog_aar}.gold.artist_scouting_radar")
controles = {
    "artist_scouting_radar: llave artist única": t.groupBy("artist").count().filter("count > 1").count(),
    "artist_scouting_radar: signal informada": t.filter("signal is null").count(),
    "artist_scouting_radar vacío": int(t.count() == 0),
}
for nombre, malas in controles.items():
    print("OK  " if malas == 0 else "FAIL", nombre, malas)
registrar_dq(f"{catalog_aar}.gold.artist_scouting_radar", t.count(), t.count())
assert sum(controles.values()) == 0, "Fallaron controles de calidad en el radar"

# COMMAND ----------

display(t.orderBy(F.desc("best_score")).limit(15))
