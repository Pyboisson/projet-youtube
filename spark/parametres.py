"""
Paramètres du modèle de revenu (hypothèses documentées dans Docs perso/07_modele_revenu.md).

RPM = revenu du créateur pour 1 000 vues (toutes vues, monétisées ou non).
"""

# Approche A — « sans RPM connu » : RPM reconstruit à partir de ses composantes
#   RPM = CPM x part des vues monétisées x pubs par vue monétisée x 55 % (part créateur)
PART_CREATEUR = 0.55
APPROCHE_A = {
    #            CPM (€)  % vues monétisées  pubs / vue monétisée
    "bas":     dict(cpm=3.0, monetise=0.40, pubs=1.2),
    "central": dict(cpm=5.0, monetise=0.50, pubs=1.5),
    "haut":    dict(cpm=8.0, monetise=0.60, pubs=2.0),
}

# Approche B — RPM « gaming France » relevé dans des sources publiques (voir 07_modele_revenu.md)
APPROCHE_B = {"bas": 0.60, "central": 1.40, "haut": 2.50}

# Approche C — RPM réel communiqué par le créateur (YouTube Studio). None tant qu'inconnu.
APPROCHE_C = None

# Saisonnalité des CPM : coefficient multiplicatif par mois (moyenne = 1).
# Profil classique de la publicité en ligne : creux en janvier, pic au 4e trimestre.
SAISON = {1: 0.75, 2: 0.85, 3: 0.95, 4: 0.95, 5: 1.00, 6: 1.00,
          7: 0.95, 8: 0.95, 9: 1.00, 10: 1.05, 11: 1.20, 12: 1.35}

# Bornes (en jours) des tranches d'âge utilisées pour estimer la courbe de vie.
# Fines au début (la vidéo évolue vite), larges ensuite.
AGE_EDGES = [0.02, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 4, 5, 7, 10, 14, 20, 30, 45, 60,
             90, 120, 180, 270, 365, 500, 730, 1000, 1400, 2400]


def rpm_a(p):
    return p["cpm"] * p["monetise"] * p["pubs"] * PART_CREATEUR


def scenarios():
    """Liste (approche, scénario, rpm) de tous les scénarios chiffrables."""
    out = [("A - modèle CPM", k, round(rpm_a(p), 3)) for k, p in APPROCHE_A.items()]
    out += [("B - RPM sourcé", k, v) for k, v in APPROCHE_B.items()]
    if APPROCHE_C:
        out.append(("C - RPM réel", "réel", APPROCHE_C))
    return out
