"""
Étape 2 — Exploration et qualité des données Bronze.

Lance :  python analyse/01_exploration.py
Affiche un inventaire des vidéos, la régularité des relevés et les anomalies.
"""
import os
import re
import sys

import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient

sys.stdout.reconfigure(encoding="utf-8")
load_dotenv(".env")
db = MongoClient(os.environ["MONGO_URI"])[os.environ.get("MONGO_DB", "youtube")]


def iso_to_s(d):
    m = re.fullmatch(r"P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", d or "")
    if not m:
        return None
    j, h, mi, s = (int(x or 0) for x in m.groups())
    return j * 86400 + h * 3600 + mi * 60 + s


# --- Vidéos -------------------------------------------------------------
vids = pd.DataFrame(list(db.videos.find({}, {"raw": 0, "tags": 0})))
vids["duration_s"] = vids["duration_iso"].map(iso_to_s)
vids["has_live"] = vids["live_details"].notna()
print("=== Vidéos :", len(vids))
print(vids["type"].value_counts().to_string())

last_ts = db.snapshots.find_one(sort=[("ts", -1)])["ts"]
vids["disparue"] = vids["last_seen"] < last_ts
print("\nVidéos absentes du dernier relevé (supprimées / privées) :", vids["disparue"].sum())

print("\n--- Durées par type (minutes) ---")
print((vids.groupby("type")["duration_s"].describe(percentiles=[.05, .5, .95]) / 60).round(1).to_string())

print("\n--- Vidéos 'long' de moins de 3 min (Shorts mal classés ?) ---")
print(vids[(vids.type == "long") & (vids.duration_s < 180)][["_id", "title", "duration_s"]].to_string())

print("\n--- Vidéos avec liveStreamingDetails ---")
ld = vids[vids.has_live][["_id", "type", "title", "duration_s", "published_at"]]
print(ld.to_string())

# --- Relevés ------------------------------------------------------------
passes = pd.DataFrame(list(db.snapshots.aggregate([
    {"$group": {"_id": "$ts", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}])))
passes["gap_h"] = passes["_id"].diff().dt.total_seconds() / 3600
print("\n=== Relevés :", len(passes), "passages, du", passes["_id"].min(), "au", passes["_id"].max())
print("Écart entre passages (heures) :")
print(passes["gap_h"].describe(percentiles=[.1, .25, .5, .75, .9]).round(2).to_string())
print("Nombre d'écarts > 3 h :", (passes["gap_h"] > 3).sum())
print("Plus gros trou :", passes["gap_h"].max().round(1), "h")

# --- Chaîne -------------------------------------------------------------
ch = pd.DataFrame(list(db.channel_snapshots.find({}, {"_id": 0}).sort("ts", 1)))
print("\n=== Chaîne : premier / dernier relevé")
print(ch.iloc[[0, -1]][["ts", "subscribers", "views", "video_count"]].to_string())
jours = (ch.ts.iloc[-1] - ch.ts.iloc[0]).total_seconds() / 86400
print(f"Vues chaîne / jour sur la période : {(ch.views.iloc[-1] - ch.views.iloc[0]) / jours:,.0f}")

# --- Vidéos publiées pendant la collecte -------------------------------
start = passes["_id"].min()
new = vids[(vids.published_at >= start) & (vids.type == "long")]
print(f"\nVidéos longues publiées pendant la collecte : {len(new)}")

# --- Stats masquées / anomalies ----------------------------------------
snap_last = pd.DataFrame(list(db.snapshots.find({"ts": last_ts}, {"_id": 0})))
print("\nDernier relevé — vues nulles/absentes :", snap_last["views"].isna().sum(),
      "| likes masqués :", snap_last["likes"].isna().sum())

# Vues qui diminuent entre deux relevés (corrections YouTube)
s = pd.DataFrame(list(db.snapshots.find({}, {"_id": 0, "video_id": 1, "ts": 1, "views": 1})))
s = s.sort_values(["video_id", "ts"])
s["dv"] = s.groupby("video_id")["views"].diff()
print("Relevés où les vues diminuent :", (s["dv"] < 0).sum(), "sur", len(s),
      "| plus forte baisse :", s["dv"].min())
print("Total snapshots :", len(s))
