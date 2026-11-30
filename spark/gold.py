"""
Couche GOLD — Silver (Atlas) -> tables d'analyse (Atlas), lues par le dashboard.

Lance :  python spark/gold.py

Produit :
  gold_daily_views        vues par jour (observées), par vidéo
  gold_daily_channel      vues par jour (observées), total des vidéos longues + revenu estimé du jour
  gold_lifecycle          courbe de vie : taux de croissance g et part des vues F par tranche d'âge
  gold_video_monthly      vues par vidéo et par mois (modélisées avant la collecte, observées pendant)
  gold_monthly_revenue    vues et revenus par mois, pour chaque approche et scénario
  gold_video_revenue      revenu cumulé par vidéo (top 10 du dashboard)
  gold_summary            indicateurs clés (jour, mois, 12 mois, total) par scénario
  gold_sensitivity        analyse de sensibilité (approche A, revenu sur 12 mois)
"""
from datetime import datetime, timezone

from pyspark.sql import functions as F, Window as W, Row

from common import spark_session, read, write
from courbe_de_vie import construire, F_spark
import parametres as P

spark = spark_session("gold")
spark.sparkContext.setLogLevel("ERROR")

videos = read(spark, "silver_videos").cache()
snaps = read(spark, "silver_snapshots").cache()
hourly = read(spark, "silver_views_hourly")

T0 = snaps.agg(F.min("ts")).first()[0]   # début de la collecte
T1 = snaps.agg(F.max("ts")).first()[0]   # dernier relevé
print(f"Collecte : {T0} -> {T1}")

saison = F.create_map(*[x for m, c in P.SAISON.items() for x in (F.lit(m), F.lit(c))])
scen = spark.createDataFrame([Row(approche=a, scenario=s, rpm=r) for a, s, r in P.scenarios()])

# =============================================================== 1. vues observées par jour
# Vues cumulées à la dernière heure de chaque jour, puis différence d'un jour à l'autre.
# On ne garde que les jours complets (entre le 1er et le dernier jour de collecte exclus).
day_end = (hourly.withColumn("day", F.to_date("hour"))
           .groupBy("video_id", "day").agg(F.max("views").alias("views_eod")))
wd = W.partitionBy("video_id").orderBy("day")
# Une vidéo publiée pendant la collecte part de 0 la veille de sa sortie.
daily = (day_end.join(videos.select("video_id", "published_at"), "video_id")
         .withColumn("prev", F.lag("views_eod").over(wd))
         .withColumn("prev", F.when(F.col("prev").isNull() & (F.col("published_at") > F.lit(T0)), 0.0)
                     .otherwise(F.col("prev")))
         .withColumn("daily_views", F.col("views_eod") - F.col("prev"))
         .filter(F.col("prev").isNotNull()
                 & (F.col("day") > F.to_date(F.lit(T0))) & (F.col("day") < F.to_date(F.lit(T1))))
         .select("video_id", "day", F.round("daily_views", 0).alias("daily_views")))
write(daily, "gold_daily_views")

rpm_b = P.APPROCHE_B["central"]
daily_channel = (daily.groupBy("day").agg(F.sum("daily_views").alias("views"),
                                          F.count("*").alias("n_videos"))
                 .withColumn("revenue_central_B", F.round(F.col("views") * rpm_b / 1000
                                                          * saison[F.month("day")], 2))
                 .orderBy("day"))
write(daily_channel, "gold_daily_channel")

# =============================================================== 2. courbe de vie
w = W.partitionBy("video_id").orderBy("ts")
intervals = (snaps.select("video_id", F.col("age_days").alias("a0"), F.col("views").alias("v0"),
                          F.lead("age_days").over(w).alias("a1"), F.lead("views").over(w).alias("v1"))
             .filter(F.col("a1").isNotNull() & (F.col("v0") > 0)))
edges = P.AGE_EDGES
bucket = F.lit(None).cast("int")
mid = (F.col("a0") + F.col("a1")) / 2
for k in range(len(edges) - 2, -1, -1):
    bucket = F.when((mid >= edges[k]) & (mid < edges[k + 1]), F.lit(k)).otherwise(bucket)
sums = (intervals.withColumn("k", bucket).dropna(subset=["k"])
        # taux pondéré par les vues : vues gagnées / (vues moyennes x durée)
        .groupBy("k").agg(F.sum(F.col("v1") - F.col("v0")).alias("dl"),
                          F.sum((F.col("a1") - F.col("a0")) * (F.col("v0") + F.col("v1")) / 2).alias("da"),
                          F.count("*").alias("n"))
        .collect())
rows = construire(edges, {r["k"]: (r["dl"], r["da"], r["n"]) for r in sums})
write(spark.createDataFrame([Row(**r) for r in rows]), "gold_lifecycle")

# =============================================================== 3. vues par vidéo et par mois
# a) AVANT la collecte (modélisé) : V(t) = V(T0) * F(âge à t) / F(âge à T0)
first = (snaps.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
         .select("video_id", F.col("ts").alias("t_first"), F.col("views").alias("v_first"),
                 F.col("age_days").alias("a_first")))
age_at = lambda c: (c.cast("long") - F.col("published_at").cast("long")) / 86400.0
old = (videos.join(first, "video_id").filter(F.col("published_at") < F.lit(T0))
       .withColumn("m", F.explode(F.sequence(F.trunc("published_at", "month"),
                                             F.trunc(F.lit(T0), "month"), F.expr("INTERVAL 1 MONTH"))))
       .withColumn("t_start", F.greatest(F.col("m").cast("timestamp"), F.col("published_at")))
       .withColumn("t_end", F.least(F.add_months("m", 1).cast("timestamp"), F.col("t_first")))
       .withColumn("ratio_T0", F_spark(F.col("a_first"), rows))
       .withColumn("views", F.col("v_first") * (F_spark(age_at(F.col("t_end")), rows)
                                                 - F_spark(age_at(F.col("t_start")), rows)) / F.col("ratio_T0"))
       .select("video_id", F.date_format("m", "yyyy-MM").alias("month"), "views",
               F.lit("modélisé").alias("source")))

# b) PENDANT la collecte (observé) : écart entre le dernier relevé du mois et celui du mois précédent
#    (point de départ : 1er relevé pour les vidéos anciennes, 0 pour celles publiées pendant la collecte)
mon = (snaps.withColumn("month", F.date_format("ts", "yyyy-MM"))
       .groupBy("video_id", "month").agg(F.max("views").alias("v_end")))
wm = W.partitionBy("video_id").orderBy("month")
obs = (mon.join(first.select("video_id", "v_first"), "video_id")
       .join(videos.select("video_id", "published_at"), "video_id")
       .withColumn("base", F.when(F.col("published_at") >= F.lit(T0), 0).otherwise(F.col("v_first")))
       .withColumn("prev", F.coalesce(F.lag("v_end").over(wm), F.col("base")))
       .select("video_id", "month", (F.col("v_end") - F.col("prev")).alias("views"),
               F.lit("observé").alias("source")))

video_monthly = (old.unionByName(obs)
                 .groupBy("video_id", "month").agg(F.round(F.sum("views"), 1).alias("views"),
                                                   F.concat_ws("+", F.collect_set("source")).alias("source"))
                 .filter(F.col("views") > 0))
video_monthly = write(video_monthly, "gold_video_monthly")

# =============================================================== 4. revenus
coef = saison[F.substring("month", 6, 2).cast("int")]
monthly_views = video_monthly.groupBy("month").agg(F.sum("views").alias("views"),
                                                   F.concat_ws("+", F.collect_set("source")).alias("source"))
monthly_rev = (monthly_views.crossJoin(scen)
               .withColumn("coef_saison", coef)
               .withColumn("revenue", F.round(F.col("views") * F.col("rpm") / 1000 * F.col("coef_saison"), 2))
               .withColumn("views", F.round("views", 0))
               .withColumn("date", F.to_timestamp(F.concat("month", F.lit("-01")))))
write(monthly_rev, "gold_monthly_revenue")

video_rev = (video_monthly.withColumn("coef_saison", coef)
             .groupBy("video_id").agg(F.sum("views").alias("views_total"),
                                      F.sum(F.col("views") * F.col("coef_saison")).alias("views_saison"))
             .join(videos.select("video_id", "title", "published_at", "duration_s"), "video_id")
             .withColumn("revenue_central_B", F.round(F.col("views_saison") * rpm_b / 1000, 2))
             .withColumn("revenue_central_A", F.round(F.col("views_saison") * P.rpm_a(P.APPROCHE_A["central"]) / 1000, 2))
             .withColumn("views_total", F.round("views_total", 0))
             .drop("views_saison"))
write(video_rev, "gold_video_revenue")

# =============================================================== 5. indicateurs clés
cur_month = T1.strftime("%Y-%m")
m12 = [r["month"] for r in monthly_views.select("month").distinct().orderBy(F.desc("month")).limit(12).collect()]
dv = daily_channel.agg(F.avg("views")).first()[0]                       # vues / jour observées
mrev = monthly_rev.groupBy("approche", "scenario", "rpm").agg(
    F.sum("revenue").alias("total"),
    F.sum(F.when(F.col("month").isin(m12), F.col("revenue"))).alias("douze_mois"),
    F.sum("views").alias("vues_total"),
    F.sum(F.when(F.col("month").isin(m12), F.col("views"))).alias("vues_12_mois"))
c_now = P.SAISON[T1.month]
summary = (mrev.withColumn("vues_jour", F.lit(round(dv)))
           .withColumn("revenu_jour", F.round(F.lit(dv) * F.col("rpm") / 1000 * c_now, 2))
           .withColumn("revenu_mois", F.round(F.lit(dv * 30) * F.col("rpm") / 1000 * c_now, 0))
           .withColumn("revenu_mois_moyen_12", F.round(F.col("douze_mois") / 12, 0))
           .withColumn("total", F.round("total", 0)).withColumn("douze_mois", F.round("douze_mois", 0))
           .withColumn("periode_12_mois", F.lit(f"{min(m12)} -> {max(m12)}"))
           .withColumn("calcule_le", F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds"))))
summary = write(summary, "gold_summary")
summary.orderBy("approche", "rpm").show(truncate=False)

# =============================================================== 6. sensibilité (approche A)
v12 = mrev.select("vues_12_mois").first()[0]
s12 = monthly_rev.filter(F.col("month").isin(m12)).groupBy("month").agg(
    F.first("views").alias("v"), F.first("coef_saison").alias("c")).agg(F.sum(F.col("v") * F.col("c"))).first()[0]
base = P.APPROCHE_A["central"]
sens = []
for param in ("cpm", "monetise", "pubs"):
    for niveau in ("bas", "haut"):
        p = dict(base, **{param: P.APPROCHE_A[niveau][param]})
        sens.append(Row(parametre=param, niveau=niveau, valeur=float(p[param]),
                        rpm=round(P.rpm_a(p), 3), revenu_12_mois=round(s12 * P.rpm_a(p) / 1000, 0)))
sens.append(Row(parametre="saisonnalité", niveau="sans", valeur=1.0, rpm=round(P.rpm_a(base), 3),
                revenu_12_mois=round(v12 * P.rpm_a(base) / 1000, 0)))
sens.append(Row(parametre="référence", niveau="central", valeur=0.0, rpm=round(P.rpm_a(base), 3),
                revenu_12_mois=round(s12 * P.rpm_a(base) / 1000, 0)))
write(spark.createDataFrame(sens), "gold_sensitivity")
print("Gold terminé.", flush=True)
spark.stop()
