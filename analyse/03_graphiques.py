"""
Étape 6 — Graphiques du rapport, à partir des collections Gold.

Lance :  python analyse/03_graphiques.py      (après spark/gold.py)
Écrit les PNG dans rapport/figures/ et affiche les chiffres clés.
"""
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient

sys.stdout.reconfigure(encoding="utf-8")
load_dotenv(".env")
db = MongoClient(os.environ["MONGO_URI"])[os.environ.get("MONGO_DB", "youtube")]
FIG = "rapport/figures"
os.makedirs(FIG, exist_ok=True)
COUL = {"bas": "#9ecae1", "central": "#2171b5", "haut": "#08306b"}


def df(coll, **kw):
    return pd.DataFrame(list(db[coll].find({}, {"_id": 0}, **kw)))


# ------------------------------------------------------------ indicateurs clés
summ = df("gold_summary").sort_values(["approche", "rpm"])
cols = ["approche", "scenario", "rpm", "vues_jour", "revenu_jour", "revenu_mois",
        "revenu_mois_moyen_12", "douze_mois", "total"]
print("=== Indicateurs clés (€) ===")
print(summ[cols].to_string(index=False))
print("Période 12 mois :", summ.periode_12_mois.iloc[0])
summ[cols].to_csv("rapport/indicateurs_cles.csv", index=False, encoding="utf-8")

# ------------------------------------------------------------ revenus mensuels
mr = df("gold_monthly_revenue")
mr = mr[mr.month >= "2023-01"]
fig, axes = plt.subplots(1, 2, figsize=(13, 4.5), sharey=True)
for ax, app in zip(axes, sorted(mr.approche.unique())):
    sub = mr[mr.approche == app].pivot(index="month", columns="scenario", values="revenue").sort_index()
    x = range(len(sub))
    ax.fill_between(x, sub["bas"], sub["haut"], color=COUL["bas"], alpha=0.5, label="fourchette bas – haut")
    ax.plot(x, sub["central"], color=COUL["central"], lw=2, label="central")
    ticks = [i for i, m in enumerate(sub.index) if m.endswith("-01")]
    ax.set_xticks(ticks, [sub.index[i][:4] for i in ticks])
    ax.set_title(app)
    ax.legend(loc="upper left")
axes[0].set_ylabel("Revenu publicitaire estimé (€ / mois)")
fig.suptitle("Revenus mensuels estimés des vidéos longues (modélisés jusqu'au 07/11/2026, observés ensuite)")
fig.tight_layout()
fig.savefig(f"{FIG}/revenus_mensuels.png", dpi=150)

# vues mensuelles
mv = mr.drop_duplicates("month").sort_values("month")
fig, ax = plt.subplots(figsize=(11, 4))
ax.bar(mv.month, mv.views / 1000, color=COUL["central"])
ax.set_xticks([m for m in mv.month if m.endswith("-01")], [m[:4] for m in mv.month if m.endswith("-01")])
ax.set_ylabel("Milliers de vues")
ax.set_title("Vues mensuelles des vidéos longues (reconstruites avec la courbe de vie)")
fig.tight_layout()
fig.savefig(f"{FIG}/vues_mensuelles.png", dpi=150)

# ------------------------------------------------------------ vues par jour observées
dc = df("gold_daily_channel").sort_values("day")
fig, ax = plt.subplots(figsize=(10, 4))
ax.bar(pd.to_datetime(dc.day).dt.strftime("%d/%m"), dc.views, color=COUL["central"])
ax.axhline(dc.views.mean(), color="black", ls="--", lw=1, label=f"moyenne : {dc.views.mean():,.0f} vues / jour".replace(",", " "))
ax.set_ylabel("Vues / jour")
ax.set_title("Vues quotidiennes observées des vidéos longues (collecte novembre 2026)")
ax.tick_params(axis="x", rotation=60)
ax.legend()
fig.tight_layout()
fig.savefig(f"{FIG}/vues_jour_observees.png", dpi=150)

# ------------------------------------------------------------ top 10 vidéos
vr = df("gold_video_revenue").sort_values("revenue_central_B", ascending=False).head(10)
fig, ax = plt.subplots(figsize=(10, 5))
lab = [t[:55] + ("…" if len(t) > 55 else "") for t in vr.title]
ax.barh(lab[::-1], vr.revenue_central_B[::-1], color=COUL["central"])
ax.set_xlabel("Revenu cumulé estimé (€, approche B centrale)")
ax.set_title("Top 10 des vidéos longues les plus rentables")
fig.tight_layout()
fig.savefig(f"{FIG}/top10_videos.png", dpi=150)
print("\n=== Top 10 ===")
print(vr[["title", "views_total", "revenue_central_B"]].to_string(index=False))

# ------------------------------------------------------------ sensibilité
se = df("gold_sensitivity")
ref = se[se.parametre == "référence"].revenu_12_mois.iloc[0]
t = se[se.parametre.isin(["cpm", "monetise", "pubs"])].pivot(index="parametre", columns="niveau", values="revenu_12_mois")
sans = se[se.parametre == "saisonnalité"].revenu_12_mois.iloc[0]
t.loc["saisonnalité"] = [sans, sans]
t["ecart"] = t["haut"] - t["bas"]
t = t.sort_values("ecart")
noms = {"cpm": "CPM (3 / 5 / 8 €)", "monetise": "% vues monétisées (40 / 50 / 60 %)",
        "pubs": "Pubs par vue (1,2 / 1,5 / 2)", "saisonnalité": "Saisonnalité (avec / sans)"}
fig, ax = plt.subplots(figsize=(9, 3.8))
for i, (p, r) in enumerate(t.iterrows()):
    lo, hi = min(r["bas"], r["haut"]), max(r["bas"], r["haut"])
    ax.barh(i, hi - lo, left=lo, color=COUL["central"])
    ax.text(hi, i, f"  {lo:,.0f} – {hi:,.0f} €".replace(",", " "), va="center", fontsize=8)
ax.axvline(ref, color="black", lw=1)
ax.set_yticks(range(len(t)), [noms[p] for p in t.index])
ax.set_xlabel("Revenu sur 12 mois (€), un paramètre varie, les autres restent centraux")
ax.set_title(f"Analyse de sensibilité — approche A (référence : {ref:,.0f} €)".replace(",", " "))
fig.tight_layout()
fig.savefig(f"{FIG}/sensibilite.png", dpi=150)
print("\n=== Sensibilité (revenu 12 mois, €) ===")
print(t.to_string())
print("\nGraphiques écrits dans", FIG)
