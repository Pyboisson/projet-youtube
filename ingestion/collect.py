"""
Collecte YouTube -> MongoDB Atlas (couche Bronze).

A chaque exécution :
  1. résout la chaîne (handle -> channel_id)
  2. liste toutes les vidéos (playlist UU) et les classe long / short / live
     via les playlists automatiques UUSH (shorts) et UULV (lives)
  3. récupère les stats de toutes les vidéos (videos.list, 50 par appel)
  4. upsert des métadonnées dans `videos`, insert d'un point dans `snapshots`
     (1 doc par vidéo et par passage) et dans `channel_snapshots`

Lancé toutes les heures, `snapshots` donne la série temporelle des vues
=> courbe de vie des vidéos.

Coût quota : ~ (nb_videos/50) * 4 + 1 unités par passage (limite 10 000/jour).
"""
import os
import sys
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne, ASCENDING

load_dotenv()

API_KEY = os.environ["YOUTUBE_API_KEY"]
MONGO_URI = os.environ["MONGO_URI"]
DB_NAME = os.environ.get("MONGO_DB", "youtube")
HANDLES = [h.strip().lstrip("@") for h in os.environ.get("CHANNEL_HANDLES", "Blanquette_lol").split(",") if h.strip()]

API = "https://www.googleapis.com/youtube/v3"
session = requests.Session()


def yt(endpoint, **params):
    params["key"] = API_KEY
    r = session.get(f"{API}/{endpoint}", params=params, timeout=30)
    if r.status_code == 404:
        return None  # ex. playlist UULV inexistante si la chaîne n'a jamais fait de live
    r.raise_for_status()
    return r.json()


def get_channel(handle):
    data = yt("channels", part="snippet,contentDetails,statistics", forHandle=handle)
    if not data or not data.get("items"):
        raise RuntimeError(f"Chaîne introuvable : @{handle}")
    return data["items"][0]


def playlist_video_ids(playlist_id):
    ids, token = [], None
    while True:
        params = dict(part="contentDetails", playlistId=playlist_id, maxResults=50)
        if token:
            params["pageToken"] = token
        data = yt("playlistItems", **params)
        if data is None:
            return ids
        ids += [it["contentDetails"]["videoId"] for it in data.get("items", [])]
        token = data.get("nextPageToken")
        if not token:
            return ids


def videos_details(ids):
    out = []
    for i in range(0, len(ids), 50):
        data = yt("videos", part="snippet,contentDetails,statistics,liveStreamingDetails",
                  id=",".join(ids[i:i + 50]), maxResults=50)
        out += data.get("items", [])
    return out


def to_int(x):
    return int(x) if x is not None else None


def collect(db, handle, ts):
    ch = get_channel(handle)
    channel_id = ch["id"]
    suffix = channel_id[2:]  # UCxxxx -> xxxx

    all_ids = playlist_video_ids("UU" + suffix)
    shorts = set(playlist_video_ids("UUSH" + suffix))
    lives = set(playlist_video_ids("UULV" + suffix))

    details = videos_details(all_ids)

    video_ops, snaps, counts = [], [], {"long": 0, "short": 0, "live": 0}
    for v in details:
        vid = v["id"]
        if vid in shorts:
            vtype = "short"
        elif vid in lives or "liveStreamingDetails" in v:
            vtype = "live"
        else:
            vtype = "long"
        counts[vtype] += 1
        st = v.get("statistics", {})
        sn = v["snippet"]
        video_ops.append(UpdateOne(
            {"_id": vid},
            {"$set": {
                "channel_id": channel_id,
                "channel_handle": handle,
                "title": sn.get("title"),
                "published_at": datetime.fromisoformat(sn["publishedAt"].replace("Z", "+00:00")),
                "duration_iso": v["contentDetails"].get("duration"),
                "category_id": sn.get("categoryId"),
                "default_audio_language": sn.get("defaultAudioLanguage"),
                "tags": sn.get("tags", []),
                "type": vtype,
                "live_details": v.get("liveStreamingDetails"),
                "last_seen": ts,
                "raw": v,
            }, "$setOnInsert": {"first_seen": ts}},
            upsert=True,
        ))
        snaps.append({
            "video_id": vid,
            "channel_id": channel_id,
            "ts": ts,
            "views": to_int(st.get("viewCount")),
            "likes": to_int(st.get("likeCount")),
            "comments": to_int(st.get("commentCount")),
        })

    if video_ops:
        db.videos.bulk_write(video_ops, ordered=False)
    if snaps:
        db.snapshots.insert_many(snaps, ordered=False)
    cs = ch["statistics"]
    db.channel_snapshots.insert_one({
        "channel_id": channel_id, "handle": handle, "ts": ts,
        "title": ch["snippet"]["title"],
        "subscribers": to_int(cs.get("subscriberCount")),
        "views": to_int(cs.get("viewCount")),
        "video_count": to_int(cs.get("videoCount")),
    })
    print(f"[{ts.isoformat()}] @{handle} ({channel_id}) : {len(details)} vidéos {counts}")


def main():
    ts = datetime.now(timezone.utc).replace(microsecond=0)
    db = MongoClient(MONGO_URI)[DB_NAME]
    db.snapshots.create_index([("video_id", ASCENDING), ("ts", ASCENDING)], unique=True)
    db.snapshots.create_index([("ts", ASCENDING)])
    db.channel_snapshots.create_index([("channel_id", ASCENDING), ("ts", ASCENDING)])
    ok = True
    for h in HANDLES:
        try:
            collect(db, h, ts)
        except Exception as e:  # une chaîne en échec ne bloque pas les autres
            ok = False
            print(f"ERREUR @{h}: {e}", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
