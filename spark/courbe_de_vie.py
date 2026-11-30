"""
Courbe de vie non paramétrique.

Principe : pour une vidéo, on note F(a) la part de ses vues « finales » atteinte à l'âge a
(F croît de 0 à 1). On mesure, dans chaque tranche d'âge k, le taux de croissance relatif
des vues, pondéré par les vues :
        g_k = somme(v1 - v0) / somme((a1 - a0) * (v0 + v1) / 2)   sur tous les intervalles entre relevés
C'est la vitesse de croissance des vues, en % par jour. Elle est relative (elle ne dépend pas
de la popularité de la vidéo), donc on peut mélanger vidéos anciennes et récentes. La
pondération par les vues évite qu'une vidéo de 50 vues qui en gagne 1 pèse autant qu'une
vidéo de 50 000 vues (validation hors échantillon : -2,7 % d'erreur, contre -13 % sans pondération). On reconstruit ensuite ln F en intégrant g depuis l'âge
maximal observé (où F = 1) vers l'âge 0 :
        ln F(e_k) = ln F(e_k+1) - g_k * (e_k+1 - e_k)
Entre deux bornes, ln F est linéaire en a (taux constant dans la tranche).
"""
import math


def construire(edges, sommes):
    """
    edges  : bornes des tranches [e0, e1, ..., eK]
    sommes : {k: (vues_gagnees, vues_x_duree, n_intervalles)} pour les tranches observées
    Renvoie la liste des tranches avec g_k et ln F à chaque borne.
    """
    K = len(edges) - 1
    g = [None] * K
    for k, (dl, da, n) in sommes.items():
        if da > 0 and n >= 3:
            g[k] = dl / da
    # tranches sans donnée : interpolation log-log entre voisines observées
    obs = [k for k in range(K) if g[k] is not None and g[k] > 0]
    for k in range(K):
        if g[k] is None or g[k] <= 0:
            lo = max([j for j in obs if j < k], default=None)
            hi = min([j for j in obs if j > k], default=None)
            if lo is None:
                g[k] = g[hi]
            elif hi is None:
                g[k] = g[lo]
            else:
                x = math.log(_mid(edges, k)); x0 = math.log(_mid(edges, lo)); x1 = math.log(_mid(edges, hi))
                y = math.log(g[lo]) + (math.log(g[hi]) - math.log(g[lo])) * (x - x0) / (x1 - x0)
                g[k] = math.exp(y)
    lnF = [0.0] * (K + 1)
    for k in range(K - 1, -1, -1):
        lnF[k] = lnF[k + 1] - g[k] * (edges[k + 1] - edges[k])
    rows = []
    for k in range(K):
        dl, da, n = sommes.get(k, (0, 0, 0))
        # float() partout : Spark refuse une colonne qui mélange entiers et décimaux
        rows.append(dict(tranche=k, age_min=float(edges[k]), age_max=float(edges[k + 1]), g=float(g[k]),
                         lnF_min=float(lnF[k]), lnF_max=float(lnF[k + 1]), n_intervalles=int(n),
                         F_min=math.exp(lnF[k]), F_max=math.exp(lnF[k + 1])))
    return rows


def _mid(edges, k):
    return math.sqrt(edges[k] * edges[k + 1])


def F_python(age, rows):
    """F(age) en Python (utile pour les graphiques et la validation)."""
    if age <= 0:
        return 0.0
    e0 = rows[0]["age_min"]
    if age < e0:
        return rows[0]["F_min"] * age / e0
    for r in rows:
        if age <= r["age_max"]:
            return math.exp(r["lnF_max"] - r["g"] * (r["age_max"] - age))
    return 1.0


def F_spark(age_col, rows):
    """La même fonction F, sous forme d'expression Spark (CASE WHEN), sans UDF Python."""
    from pyspark.sql import functions as Fn
    e0 = rows[0]["age_min"]
    expr = Fn.when(age_col <= 0, Fn.lit(0.0)).when(age_col < e0, Fn.lit(rows[0]["F_min"]) * age_col / e0)
    for r in rows:
        expr = expr.when(age_col <= r["age_max"],
                         Fn.exp(Fn.lit(r["lnF_max"]) - Fn.lit(r["g"]) * (Fn.lit(r["age_max"]) - age_col)))
    return expr.otherwise(Fn.lit(1.0))
