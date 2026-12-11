# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

# Gold: las tablas que consume el negocio. Cada una responde una pregunta de marketing.
charts = spark.table(f"{catalog}.silver.charts")

# Perfil del artista (seguidores y géneros). Se cruza por nombre porque charts no trae el id del artista
perfil = quitar_duplicados(
    spark.table(f"{catalog}.silver.artists").withColumn("k", F.lower(F.trim("artist_name"))),
    ["k"], orden="followers",
).select("k", "followers", "genres", F.col("popularity").alias("artist_popularity"))

# COMMAND ----------

# 1) artist_country_daily: cuánto pesa cada artista en el Top 50 de cada país, por día.
# Un tema con varios artistas cuenta para todos. points = 51 - posición (el #1 vale 50).
diario = (charts
    .select("snapshot_date", "country", "spotify_id", "daily_rank", F.explode("artist_list").alias("artist"))
    .groupBy("snapshot_date", "country", "artist")
    .agg(F.countDistinct("spotify_id").alias("tracks_in_top50"),
         F.min("daily_rank").alias("best_rank"),
         F.round(F.avg("daily_rank"), 1).alias("avg_rank"),
         F.sum(51 - F.col("daily_rank")).alias("points"))
    .withColumn("k", F.lower(F.trim("artist")))
    .join(perfil, "k", "left")
    .withColumn("has_artist_profile", F.col("followers").isNotNull())
    .drop("k"))

diario.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.artist_country_daily")

# COMMAND ----------

# 2) track_longevity: cuántos días lleva cada canción en el Top 50 de cada país
longevidad = (charts
    .groupBy("spotify_id", "country")
    .agg(F.first("track_name").alias("track_name"),
         F.first("artists").alias("artists"),
         F.min("snapshot_date").alias("first_seen"),
         F.max("snapshot_date").alias("last_seen"),
         F.countDistinct("snapshot_date").alias("days_in_top50"),
         F.min("daily_rank").alias("best_rank"),
         F.max_by("daily_rank", "snapshot_date").alias("last_rank"))
    .withColumn("is_active", F.col("last_seen") == charts.agg(F.max("snapshot_date")).first()[0]))

longevidad.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.track_longevity")

# COMMAND ----------

# 3) campaign_opportunities: dónde conviene invertir hoy.
# momentum = puntos del último día - promedio diario de los días anteriores (un día sin aparecer vale 0).
# score = 50% momentum + 30% puntos actuales + 20% días en el ranking (cada uno como percentil, 0-100).
ultimo = diario.agg(F.max("snapshot_date")).first()[0]
dias_previos = diario.filter(F.col("snapshot_date") < ultimo).select("snapshot_date").distinct().count()

base = (diario.groupBy("country", "artist")
    .agg(F.sum(F.when(F.col("snapshot_date") == ultimo, F.col("points")).otherwise(0)).alias("points_latest"),
         F.sum(F.when(F.col("snapshot_date") < ultimo, F.col("points")).otherwise(0)).alias("points_before"),
         F.countDistinct("snapshot_date").alias("days_in_top50"),
         F.min("best_rank").alias("best_rank"),
         F.max_by("followers", "snapshot_date").alias("followers"),
         F.max_by("genres", "snapshot_date").alias("genres"),
         F.max_by("artist_popularity", "snapshot_date").alias("artist_popularity"))
    .filter("points_latest > 0"))   # solo artistas que están hoy en el ranking

base = base.withColumn(
    "momentum", F.round(F.col("points_latest") - (F.col("points_before") / dias_previos if dias_previos else F.lit(0)), 2))

w = lambda c: F.percent_rank().over(Window.orderBy(c))
oportunidades = (base
    .withColumn("score", F.round(100 * (0.5 * w("momentum") + 0.3 * w("points_latest") + 0.2 * w("days_in_top50")), 1))
    .withColumn("priority", F.when(F.col("score") >= 70, "Alta").when(F.col("score") >= 40, "Media").otherwise("Baja"))
    .withColumn("as_of_date", F.lit(ultimo))
    .select("as_of_date", "country", "artist", "points_latest", "momentum", "days_in_top50", "best_rank",
            "followers", "genres", "artist_popularity", "score", "priority"))

oportunidades.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.campaign_opportunities")

# COMMAND ----------

# Controles del data product. Si alguno falla, el job falla y no se publica algo roto.
t = lambda n: spark.table(f"{catalog}.gold.{n}")
controles = {
    "campaign_opportunities: llave artist+country única":
        t("campaign_opportunities").groupBy("artist", "country").count().filter("count > 1").count(),
    "campaign_opportunities: score entre 0 y 100":
        t("campaign_opportunities").filter("score is null or score < 0 or score > 100").count(),
    "artist_country_daily: llave fecha+país+artista única":
        t("artist_country_daily").groupBy("snapshot_date", "country", "artist").count().filter("count > 1").count(),
    "artist_country_daily: best_rank entre 1 y 50":
        t("artist_country_daily").filter("best_rank < 1 or best_rank > 50").count(),
    "track_longevity: llave track+país única":
        t("track_longevity").groupBy("spotify_id", "country").count().filter("count > 1").count(),
    "gold vacío": int(t("campaign_opportunities").count() == 0),
}
for nombre, malas in controles.items():
    print("OK  " if malas == 0 else "FAIL", nombre, malas)
for n in ["artist_country_daily", "track_longevity", "campaign_opportunities"]:
    registrar_dq(f"gold.{n}", t(n).count(), t(n).count())
assert sum(controles.values()) == 0, "Fallaron controles de calidad en Gold"

# COMMAND ----------

display(t("campaign_opportunities").orderBy(F.desc("score")).limit(15))
