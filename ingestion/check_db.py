"""Vérifie le contenu de la base MongoDB après une ou plusieurs collectes."""
import os

from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv(".env")
db = MongoClient(os.environ["MONGO_URI"])[os.environ.get("MONGO_DB", "youtube")]

print("Vidéos :", db.videos.count_documents({}))
for t in ("long", "short", "live"):
    print(f"  - {t} :", db.videos.count_documents({"type": t}))

print("\nRelevés (snapshots) par passage :")
for r in db.snapshots.aggregate([{"$group": {"_id": "$ts", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]):
    print(f"  {r['_id']} UTC : {r['n']} vidéos")

print("\nStats de la chaîne :")
for c in db.channel_snapshots.find({}, {"_id": 0}).sort("ts", 1):
    print(f"  {c['ts']} UTC : {c['subscribers']} abonnés, {c['views']} vues, {c['video_count']} vidéos")
