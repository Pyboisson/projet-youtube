# Combien rapporte une chaîne YouTube ? Estimation des revenus publicitaires de @Blanquette_lol

Projet **Modèle Big Data & Cloud** — M2. Le pipeline est **100 % cloud** : collecte, traitement Spark, machine learning et restitution, sans aucun calcul sur un poste local.

[![Ouvrir dans Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Pyboisson/projet-youtube/blob/main/notebooks/ml_potentiel_videos.ipynb)

---

## Objectif

Estimer les **revenus publicitaires** générés par les **vidéos longues** de la chaîne [@Blanquette_lol](https://www.youtube.com/@Blanquette_lol) (League of Legends, francophone, ~37 000 abonnés, 800 vidéos longues). On n'utilise que des **données publiques**.

La difficulté : l'API YouTube ne donne que les **vues cumulées à l'instant T**, sans historique ni revenus. Le projet doit donc :
1. **collecter** les compteurs à intervalles réguliers ;
2. **modéliser la courbe de vie** des vidéos, pour savoir *quand* les vues ont eu lieu ;
3. **simuler les revenus** selon plusieurs scénarios de RPM (€ pour 1 000 vues) ;
4. **apprendre**, par machine learning, ce qui fait le succès d'une vidéo.

---

## Schéma du workflow

```mermaid
flowchart LR
    API["YouTube Data API v3<br/>(open data, JSON)"]

    subgraph GHA1["GitHub Actions — collect.yml (cron horaire)"]
        COL["1 · Extraction<br/>ingestion/collect.py<br/>Python, requests"]
    end

    subgraph ATLAS["MongoDB Atlas — cluster M0 (3 nœuds) — base youtube"]
        BR[("Bronze<br/>videos · snapshots<br/>channel_snapshots")]
        SI[("Silver<br/>silver_videos · silver_snapshots<br/>silver_views_hourly")]
        GO[("Gold<br/>gold_daily_* · gold_lifecycle<br/>gold_*_revenue · gold_summary")]
        ML[("Gold ML<br/>gold_ml_predictions<br/>gold_ml_metrics")]
    end

    subgraph GHA2["GitHub Actions — pipeline.yml (1×/jour)"]
        SP["2 · Traitement<br/>spark/silver.py → spark/gold.py<br/>PySpark 3.5 + MongoDB Spark Connector"]
        FIG["3 · Visualisation<br/>analyse/*.py (matplotlib)"]
    end

    subgraph COLAB["Google Colab (+ ml.yml en exécution automatique)"]
        NB["4 · Machine learning<br/>notebooks/ml_potentiel_videos.ipynb<br/>Ridge vs forêt aléatoire, plotly"]
    end

    CH["3 · Visualisation<br/>MongoDB Atlas Charts<br/>(dashboard)"]

    API --> COL -->|écrit| BR
    BR -->|lit| SP -->|écrit| SI
    SI -->|lit| SP -->|écrit| GO
    GO -->|lit| FIG
    SI & GO -->|lit| NB -->|réinsère| ML
    GO & ML -->|lit| CH
```

### Nombre de nœuds

| Composant | Nœuds |
|---|---|
| **MongoDB Atlas M0** (stockage) | **3 nœuds** (replica set : 1 primaire + 2 secondaires), offre gratuite partagée |
| **GitHub Actions** (collecte, Spark, exécution du notebook) | 1 machine virtuelle Ubuntu par job (4 vCPU, 16 Go). Spark y tourne en mode `local[*]` sur les 4 cœurs |
| **Google Colab** (ML) | 1 machine virtuelle |

---

## Correspondance avec le cahier des charges

| Étape | Ce qui est fait | Où | Fichiers |
|---|---|---|---|
| **1 · Extraction** (batch) | Relevé complet de la chaîne (998 vidéos) environ toutes les heures via l'API YouTube : métadonnées + vues, likes, commentaires | GitHub Actions → Atlas (Bronze) | [`ingestion/collect.py`](ingestion/collect.py), [`collect.yml`](.github/workflows/collect.yml) |
| **2 · Traitement** (pipeline, nettoyage, résultats réinsérés) | **Silver** : filtre des vidéos longues, durée ISO 8601 → secondes, dédoublonnage, vues rendues croissantes, interpolation horaire. **Gold** : vues par jour, courbe de vie, vues par mois, revenus à 3 approches × 3 scénarios, sensibilité | PySpark sur GitHub Actions → Atlas (Silver, Gold) | [`spark/`](spark/), [`pipeline.yml`](.github/workflows/pipeline.yml) |
| **3 · Visualisation** | Dashboard Atlas Charts + graphiques plotly (Colab) + figures matplotlib (générées dans le cloud) | Atlas Charts, Colab, GitHub Actions | [`analyse/`](analyse/), [`docs/figures/`](docs/figures/) |
| **4 · Machine learning** | **Régression** du potentiel de vues d'une vidéo : référence naïve, **régression linéaire (Ridge)**, **forêt aléatoire**. Validation croisée + test temporel, importance des variables, prédictions réinsérées dans Atlas | **Google Colab** (+ exécution automatique `ml.yml`) | [`notebooks/ml_potentiel_videos.ipynb`](notebooks/ml_potentiel_videos.ipynb) |

---

## Résultats

### Revenus publicitaires estimés (vidéos longues, revenus bruts du créateur)

| Indicateur | Approche B — RPM sourcé (bas / **central** / haut) | Approche A — modèle CPM (central) |
|---|---|---|
| RPM | 0,60 € / **1,40 €** / 2,50 € | 2,06 € |
| Vues par jour (observées, novembre 2026) | **15 800** | 15 800 |
| Revenu par jour | 11 € / **27 €** / 47 € | 39 € |
| Revenu sur 12 mois (déc. 2025 → nov. 2026) | 3 300 € / **7 700 €** / 13 800 € | 11 300 € |
| Revenu total depuis la création | 5 900 € / **13 800 €** / 24 600 € | 20 300 € |

**En une phrase :** environ **650 à 950 € par mois** en moyenne sur l'année écoulée (scénarios centraux), dans une fourchette plausible de **300 à 2 400 €** selon le RPM réel de la chaîne, que seul le créateur connaît.

| Revenus mensuels estimés | Courbe de vie d'une vidéo |
|---|---|
| ![Revenus mensuels](docs/figures/revenus_mensuels.png) | ![Courbe de vie](docs/figures/courbe_de_vie.png) |

| Vues quotidiennes observées | Sensibilité au paramétrage |
|---|---|
| ![Vues par jour](docs/figures/vues_jour_observees.png) | ![Sensibilité](docs/figures/sensibilite.png) |

### Courbe de vie

Une vidéo fait **17 %** de ses vues finales en 24 h, **48 %** au bout d'un mois et **76 %** au bout d'un an. La longue traîne pèse lourd : les vidéos de plus de 3 mois font encore 29 % des vues quotidiennes.

La méthode **non paramétrique** retenue prédit les vues d'une période non vue pendant l'apprentissage avec **−2,7 %** d'erreur. Les courbes classiques font beaucoup moins bien : log-normale −32 %, exponentielle +247 %.

### Machine learning (Colab)

**Question :** qu'est-ce qui fait le succès (le *potentiel de vues*) d'une vidéo, à partir de caractéristiques connues avant sa publication ?

| Modèle | R² validation croisée | R² sans la date (contenu seul) | Erreur médiane, test temporel |
|---|---|---|---|
| Référence naïve | 0,00 | — | 76 % |
| Régression linéaire (Ridge) | 0,56 | 0,32 | 46 % |
| **Forêt aléatoire** | **0,69** | **0,39** | 54 % |

- **Date de publication** : c'est la variable dominante. Elle traduit la croissance de la chaîne, qui a franchi un palier fin 2025.
- **À date égale, le contenu explique 39 %** des écarts. Les vidéos longues font plus de vues (~6 700 vues à 12 min, ~12 500 à 58 min), tout comme les sujets « jungle », « rank », « guide » et « tuto ». L'heure de publication n'a pas d'effet mesurable.
- **Les guides et tutoriels « evergreen »** font 8 à 21 fois leur potentiel prédit.
- **Limite :** le modèle n'extrapole pas la croissance future (R² négatif sur les vidéos les plus récentes).

---

## Lancer le projet

Tout s'exécute dans le cloud. Prérequis : les secrets `YOUTUBE_API_KEY` et `MONGO_URI` dans *Settings → Secrets and variables → Actions*.

| Action | Commande ou bouton |
|---|---|
| Collecte (automatique toutes les heures) | `gh workflow run collect.yml` |
| Pipeline Spark + figures (automatique tous les jours à 05:30 UTC) | `gh workflow run pipeline.yml` |
| Notebook ML (automatique après chaque pipeline) | `gh workflow run ml.yml`, ou le badge **Open in Colab** (ajouter le secret Colab `MONGO_URI`) |
| Récupérer les figures et le notebook exécuté | `gh run download --name rapport-figures` · `gh run download --name notebook-ml-execute` |

Pour exécuter un script hors de GitHub Actions, copier [`.env.example`](.env.example) en `.env` et le remplir. Le fichier `.env` est ignoré par git : les vraies valeurs ne sont jamais commitées, et dans le cloud elles viennent des secrets GitHub et Colab.

Les hypothèses du modèle de revenu (RPM, CPM, part monétisée, saisonnalité) sont dans [`spark/parametres.py`](spark/parametres.py). Pour ajouter le RPM réel du créateur, renseigner `APPROCHE_C`.

---

## Limites

- **Le RPM est inconnu.** C'est le paramètre qui pèse le plus : le résultat varie d'un facteur 4 entre les scénarios de l'approche B, et d'un facteur 9 entre le plus bas et le plus haut de tous les scénarios. On présente donc une fourchette, pas un chiffre unique.
- **Les relevés sont espacés de 7 h en moyenne** : GitHub Actions ne déclenche pas toutes les exécutions horaires planifiées. L'interpolation horaire compense en partie.
- **La courbe de vie est transversale** : on suppose qu'une vidéo ancienne a vieilli comme vieillissent aujourd'hui les vidéos du même âge. Ça ne change pas le total, mais ça peut décaler les vues dans le temps.
- **Une seule chaîne** : le pipeline passe à l'échelle (`CHANNEL_HANDLES` accepte une liste), mais les résultats ne valent que pour cette chaîne.

---

## Captures d'écran

| | |
|---|---|
| Collections MongoDB Atlas | ![Atlas](docs/captures/atlas_collections.png) |
| Exécutions GitHub Actions | ![Actions](docs/captures/github_actions.png) |
| Dashboard Atlas Charts | ![Charts](docs/captures/dashboard_charts.png) |
| Notebook exécuté dans Colab | ![Colab](docs/captures/colab_notebook.png) |

---

## Arborescence

```
.github/workflows/      collect.yml (extraction) · pipeline.yml (Spark + figures) · ml.yml (notebook ML)
ingestion/              collect.py (collecte), check_db.py (contrôle de la base), requirements.txt
spark/                  common.py, silver.py, gold.py, courbe_de_vie.py, parametres.py,
                        test_connexion.py (test de lecture Atlas depuis Spark)
analyse/                01_exploration.py, 02_courbe_de_vie.py, 03_graphiques.py
notebooks/              ml_potentiel_videos.ipynb (Colab), requirements.txt
docs/figures/           figures générées par le pipeline
docs/captures/          captures d'écran des services cloud
requirements-analyse.txt  dépendances du pipeline Spark et des figures
.env.example            modèle des variables d'environnement (sans valeurs réelles)
```
