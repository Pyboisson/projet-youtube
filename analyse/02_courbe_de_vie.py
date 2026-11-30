"""
Étape 3 — Courbe de vie : estimation, validation hors échantillon et graphiques.

Lance :  python analyse/02_courbe_de_vie.py      (après spark/silver.py)

1. Estime la courbe de vie F(a) (méthode non paramétrique de spark/courbe_de_vie.py).
2. Validation : on estime F sur les relevés AVANT une date de coupure, puis on prédit les vues
   gagnées APRÈS la coupure par chaque vidéo, et on compare au réel.
   On compare aussi deux courbes paramétriques classiques (log-normale, saturation exponentielle).
3. Graphiques dans rapport/figures/.
"""
import math
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
from scipy.optimize import least_squares
from scipy.stats import norm

sys.path.insert(0, "spark")
from courbe_de_vie import construire, F_python  # noqa: E402
from parametres import AGE_EDGES  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8")
load_dotenv(".env")
db = MongoClient(os.environ["MONGO_URI"])[os.environ.get("MONGO_DB", "youtube")]
FIG = "rapport/figures"
os.makedirs(FIG, exist_ok=True)

s = pd.DataFrame(list(db.silver_snapshots.find({}, {"_id": 0, "video_id": 1, "ts": 1, "age_days": 1, "views": 1})))
s = s.sort_values(["video_id", "ts"])
s["a1"] = s.groupby("video_id")["age_days"].shift(-1)
s["v1"] = s.groupby("video_id")["views"].shift(-1)
s["t1"] = s.groupby("video_id")["ts"].shift(-1)
iv = s.dropna(subset=["a1"]).query("views > 0").rename(columns={"age_days": "a0", "views": "v0"})
iv["mid"] = (iv.a0 + iv.a1) / 2
iv["k"] = pd.cut(iv["mid"], AGE_EDGES, labels=False, right=False)
iv["dl"] = iv.v1 - iv.v0                               # vues gagnées
iv["da"] = (iv.a1 - iv.a0) * (iv.v0 + iv.v1) / 2       # vues moyennes x durée
iv["dl_log"] = np.log(iv.v1 / iv.v0)                   # pour les modèles paramétriques


def courbe(intervals):
    g = intervals.dropna(subset=["k"]).groupby("k").agg(dl=("dl", "sum"), da=("da", "sum"), n=("dl", "size"))
    return construire(AGE_EDGES, {int(k): (r.dl, r.da, r.n) for k, r in g.iterrows()})


# ------------------------------------------------------------------ 1. courbe complète
rows = courbe(iv)
print("Courbe de vie (part des vues finales atteinte à l'âge a) :")
for a in (1, 2, 7, 14, 30, 90, 180, 365, 730):
    print(f"  F({a:>4} j) = {F_python(a, rows):.3f}")

# ------------------------------------------------------------------ 2. validation
cut = s.ts.min() + (s.ts.max() - s.ts.min()) / 2
train = iv[iv.t1 <= cut]
rows_train = courbe(train)

# modèles paramétriques ajustés sur le même jeu d'apprentissage
def lnF_lognorm(a, th):
    return norm.logcdf((np.log(np.maximum(a, 1e-6)) - th[0]) / th[1])

def lnF_exp(a, th):
    return np.log(1 - np.exp(-np.maximum(a, 1e-6) / math.exp(th[0])) + 1e-300)

tr = train.dropna(subset=["k"])
w = 1 / tr.groupby("k")["dl"].transform("size")
fits = {}
for name, f, th0 in (("log-normale", lnF_lognorm, [1.0, 2.0]), ("exponentielle", lnF_exp, [1.0])):
    r = least_squares(lambda th: np.sqrt(w) * (f(tr.a1.values, th) - f(tr.a0.values, th) - tr.dl_log.values), th0)
    fits[name] = (f, r.x)

# pour chaque vidéo : vues à la coupure (dernier relevé <= cut) et au dernier relevé
before = s[s.ts <= cut].groupby("video_id").last()
after = s.groupby("video_id").last()
d = before[["age_days", "views"]].join(after[["age_days", "views"]], lsuffix="_c", rsuffix="_f")
d = d[d.views_c > 0]
d["reel"] = d.views_f - d.views_c
d["non_parametrique"] = d.views_c * (np.array([F_python(a, rows_train) for a in d.age_days_f])
                                     / np.array([F_python(a, rows_train) for a in d.age_days_c]) - 1)
for name, (f, th) in fits.items():
    d[name] = d.views_c * (np.exp(f(d.age_days_f.values, th) - f(d.age_days_c.values, th)) - 1)

bins = [0, 30, 90, 365, 730, 3000]
d["tranche"] = pd.cut(d.age_days_c, bins).astype(str)
cols = ["reel", "non_parametrique", "log-normale", "exponentielle"]
tab = d.groupby("tranche", sort=False)[cols].sum().round(0)
tab.loc["TOTAL"] = d[cols].sum().round(0)
print(f"\nValidation hors échantillon — vues gagnées entre {cut:%d/%m %H:%M} et {s.ts.max():%d/%m %H:%M}")
print("(courbes estimées uniquement sur les relevés AVANT la coupure)")
print(tab.to_string())
err = {c: (tab.loc["TOTAL", c] / tab.loc["TOTAL", "reel"] - 1) * 100 for c in cols[1:]}
print("Erreur sur le total :", {k: f"{v:+.1f} %" for k, v in err.items()})
tab.to_csv("rapport/validation_courbe_de_vie.csv", encoding="utf-8")

# ------------------------------------------------------------------ 3. graphiques
ages = np.logspace(-1.5, math.log10(2300), 300)
fig, ax = plt.subplots(figsize=(8, 4.5))
ax.plot(ages, [F_python(a, rows) for a in ages], lw=2.5, label="Non paramétrique (retenue)")
for name, (f, th) in fits.items():
    ax.plot(ages, np.exp(f(ages, th) - f(np.array([2300.0]), th)), "--", label=name)
ax.set_xscale("log")
ax.set_xlabel("Âge de la vidéo (jours, échelle log)")
ax.set_ylabel("Part des vues finales atteinte")
ax.set_title("Courbe de vie d'une vidéo longue — @Blanquette_lol")
for a in (1, 7, 30, 365):
    ax.axvline(a, color="grey", lw=0.5)
    ax.annotate(f"J+{a}\n{F_python(a, rows):.0%}", (a, 0.03), fontsize=8, ha="left")
ax.set_ylim(0, 1.02)
ax.legend()
fig.tight_layout()
fig.savefig(f"{FIG}/courbe_de_vie.png", dpi=150)

# vues par jour selon l'âge (observé)
first = s.groupby("video_id").first()
last = s.groupby("video_id").last()
r = pd.DataFrame({"age": (first.age_days + last.age_days) / 2,
                  "rate": (last.views - first.views) / (last.age_days - first.age_days)})
fig, ax = plt.subplots(figsize=(8, 4.5))
ax.scatter(r.age, r.rate.clip(lower=0.01), s=8, alpha=0.5)
ax.set_xscale("log"); ax.set_yscale("log")
ax.set_xlabel("Âge moyen pendant la collecte (jours)")
ax.set_ylabel("Vues par jour (observées)")
ax.set_title("Vues quotidiennes de chaque vidéo longue selon son âge")
fig.tight_layout()
fig.savefig(f"{FIG}/vues_par_jour_selon_age.png", dpi=150)
print("\nGraphiques écrits dans", FIG)
