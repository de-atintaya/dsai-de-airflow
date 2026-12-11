# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

# Silver: tipos correctos, reglas de calidad y sin duplicados.
# Las filas que no cumplen una regla no se botan: van a una tabla *_rechazados con su motivo.
# Se reconstruye completo desde Bronze en cada corrida (el volumen es chico y así es idempotente).

def guardar(df, nombre):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.{nombre}")

# COMMAND ----------

# charts
b = spark.table(f"{catalog}.bronze.charts").withColumn(
    "_f", F.regexp_extract("_source_file", r"fecha=(\d{4}-\d{2}-\d{2})", 1))

charts = b.select(
    F.col("spotify_id"),
    F.col("name").alias("track_name"),
    F.col("artists"),
    F.split("artists", r",\s*").alias("artist_list"),
    F.split("artists", r",\s*")[0].alias("primary_artist"),
    cast_seguro("daily_rank", "int").alias("daily_rank"),
    cast_seguro("daily_movement", "int").alias("daily_movement"),
    cast_seguro("weekly_movement", "int").alias("weekly_movement"),
    F.coalesce(F.when(F.trim("country") == "", None).otherwise(F.upper(F.trim("country"))), F.lit("GLOBAL")).alias("country"),
    cast_seguro("snapshot_date", "date").alias("snapshot_date"),
    cast_seguro("popularity", "int").alias("popularity"),
    (F.lower("is_explicit") == "true").alias("is_explicit"),
    cast_seguro("duration_ms", "bigint").alias("duration_ms"),
    F.col("album_name"),
    cast_seguro("album_release_date", "date").alias("album_release_date"),
    *[cast_seguro(c, "double").alias(c) for c in
      ["danceability", "energy", "loudness", "speechiness", "acousticness", "instrumentalness", "liveness", "valence", "tempo"]],
    cast_seguro("key", "int").alias("key"),
    cast_seguro("mode", "int").alias("mode"),
    cast_seguro("time_signature", "int").alias("time_signature"),
    cast_seguro("_f", "date").alias("fecha_archivo"),
    "_source_file", "_ingested_at",
)

reglas = [
    ("spotify_id vacío", F.col("spotify_id").isNotNull()),
    ("daily_rank fuera de 1-50", F.col("daily_rank").between(1, 50)),
    ("snapshot_date inválida", F.col("snapshot_date").isNotNull()),
    ("snapshot_date distinta a la fecha del archivo", F.col("snapshot_date") == F.col("fecha_archivo")),
]
validas, rechazadas = separar_validos(charts, reglas)
validas = quitar_duplicados(validas, ["snapshot_date", "country", "spotify_id"])

guardar(validas, "charts")
guardar(rechazadas, "charts_rechazados")
registrar_dq("silver.charts", charts.count(), validas.count(), rechazadas.count())

# COMMAND ----------

# tracks
tracks = spark.table(f"{catalog}.bronze.tracks").select(
    F.col("id").alias("track_id"),
    F.col("name").alias("track_name"),
    cast_seguro("popularity", "int").alias("popularity"),
    cast_seguro("duration_ms", "bigint").alias("duration_ms"),
    (F.col("explicit") == "1").alias("is_explicit"),
    F.col("artists"),
    F.col("id_artists"),
    # release_date viene como 1957-06-24, 1957-06 o solo 1957
    F.when(F.col("release_date").rlike(r"^\d{4}-\d{2}-\d{2}$"), cast_seguro("release_date", "date"))
     .when(F.col("release_date").rlike(r"^\d{4}-\d{2}$"), cast_seguro("release_date", "date"))
     .when(F.col("release_date").rlike(r"^\d{4}$"), F.to_date(F.concat("release_date", F.lit("-01-01"))))
     .alias("release_date"),
    *[cast_seguro(c, "double").alias(c) for c in
      ["danceability", "energy", "loudness", "speechiness", "acousticness", "instrumentalness", "liveness", "valence", "tempo"]],
    "_source_file", "_ingested_at",
)

reglas = [
    ("id vacío", F.col("track_id").isNotNull()),
    ("popularity fuera de 0-100", F.col("popularity").between(0, 100)),
    ("duration_ms no positiva", F.col("duration_ms") > 0),
]
validas, rechazadas = separar_validos(tracks, reglas)
validas = quitar_duplicados(validas, ["track_id"])

guardar(validas, "tracks")
guardar(rechazadas, "tracks_rechazados")
registrar_dq("silver.tracks", tracks.count(), validas.count(), rechazadas.count())

# COMMAND ----------

# artists. genres llega como texto tipo "['pop', 'dance pop']" y se convierte en arreglo
artists = spark.table(f"{catalog}.bronze.artists").select(
    F.col("id").alias("artist_id"),
    F.col("name").alias("artist_name"),
    cast_seguro("followers", "double").cast("long").alias("followers"),
    F.expr(r"filter(split(regexp_replace(genres, '^\\[\\s*\'?|\'?\\s*\\]$', ''), '\'?,\\s*\'?'), x -> x <> '')").alias("genres"),
    cast_seguro("popularity", "int").alias("popularity"),
    "_source_file", "_ingested_at",
)

reglas = [
    ("id vacío", F.col("artist_id").isNotNull()),
    ("followers negativo o inválido", F.col("followers") >= 0),
    ("popularity fuera de 0-100", F.col("popularity").between(0, 100)),
]
validas, rechazadas = separar_validos(artists, reglas)
validas = quitar_duplicados(validas, ["artist_id"])

guardar(validas, "artists")
guardar(rechazadas, "artists_rechazados")
registrar_dq("silver.artists", artists.count(), validas.count(), rechazadas.count())

# COMMAND ----------

display(spark.table(f"{catalog}.silver.dq_log").orderBy(F.desc("ejecutado_en")).limit(6))
