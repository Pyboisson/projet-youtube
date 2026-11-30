"""
Couche SILVER — Bronze (Atlas) -> données nettoyées (Atlas).

Lance :  python spark/silver.py

Produit :
  silver_videos         une ligne par vidéo longue : durée en secondes, dates typées
  silver_snapshots      relevés réels des vidéos longues, dédoublonnés, vues rendues croissantes
  silver_views_hourly   vues cumulées interpolées sur une grille horaire (hh:00 UTC)
"""
from pyspark.sql import functions as F, Window as W

from common import spark_session, read, write

spark = spark_session("silver")
spark.sparkContext.setLogLevel("ERROR")

# ---------------------------------------------------------------- vidéos
# On ne lit que les champs utiles (le JSON brut `raw` reste dans Bronze).
videos = read(spark, "videos", '[{"$project": {"raw": 0, "tags": 0, "live_details": 0}}]')

# Durée ISO 8601 (ex. PT1H2M3S) -> secondes
dur = F.col("duration_iso")


def part(unit):
    return F.coalesce(F.regexp_extract(dur, r"(\d+)" + unit, 1).cast("int"), F.lit(0))


silver_videos = (videos
    .filter(F.col("type") == "long")  # périmètre : vidéos longues uniquement
    .select(
        F.col("_id").alias("video_id"),
        "channel_id", "title", "published_at", "duration_iso",
        (part("D") * 86400 + part("H") * 3600 + part("M") * 60 + part("S")).alias("duration_s"),
        "category_id", "first_seen", "last_seen")
    .withColumn("published_month", F.date_format("published_at", "yyyy-MM"))
    .withColumn("mid_rolls_possibles", F.col("duration_s") >= 8 * 60))

# ---------------------------------------------------------------- relevés
snaps = read(spark, "snapshots").select("video_id", "ts", "views", "likes", "comments")
ids = silver_videos.select("video_id", "published_at")

w = W.partitionBy("video_id").orderBy("ts")
silver_snapshots = (snaps
    .join(ids, "video_id")                               # vidéos longues seulement
    .dropna(subset=["views"])
    .dropDuplicates(["video_id", "ts"])
    # YouTube corrige parfois les compteurs à la baisse (spam) : on garde le max courant
    # pour que les vues soient croissantes et que les écarts entre relevés soient >= 0.
    .withColumn("views", F.max("views").over(w.rowsBetween(W.unboundedPreceding, 0)))
    .withColumn("age_days", (F.col("ts").cast("long") - F.col("published_at").cast("long")) / 86400.0)
    .select("video_id", "ts", "published_at", "age_days", "views", "likes", "comments"))

# ------------------------------------------------- interpolation horaire
# Pour chaque paire de relevés consécutifs (t0, v0) -> (t1, v1), on génère toutes les heures
# pleines h de ]t0, t1] et on interpole linéairement : v(h) = v0 + (v1 - v0) * (h - t0) / (t1 - t0).
pairs = (silver_snapshots
    .select("video_id", F.col("ts").alias("t0"), F.col("views").alias("v0"),
            F.lead("ts").over(w).alias("t1"), F.lead("views").over(w).alias("v1"))
    .dropna(subset=["t1"]))

first_hour = F.date_trunc("hour", F.col("t0")) + F.expr("INTERVAL 1 HOUR")
last_hour = F.date_trunc("hour", F.col("t1"))
silver_views_hourly = (pairs
    .filter(last_hour >= first_hour)
    .withColumn("hour", F.explode(F.sequence(first_hour, last_hour, F.expr("INTERVAL 1 HOUR"))))
    .withColumn("frac", (F.col("hour").cast("long") - F.col("t0").cast("long"))
                / (F.col("t1").cast("long") - F.col("t0").cast("long")))
    .withColumn("views", F.round(F.col("v0") + (F.col("v1") - F.col("v0")) * F.col("frac"), 1))
    .withColumn("ecart_releve_h", (F.col("t1").cast("long") - F.col("t0").cast("long")) / 3600.0)
    .select("video_id", "hour", "views", "ecart_releve_h"))

print("Écriture Silver :")
write(silver_videos, "silver_videos")
write(silver_snapshots, "silver_snapshots")
write(silver_views_hourly, "silver_views_hourly", partitions=16)   # ~440 000 lignes : la plus grosse table
spark.stop()
