# Lakehouse E-commerce

[![CI](https://github.com/elmehdibenali/lakehouse-ecommerce/actions/workflows/ci.yml/badge.svg)](https://github.com/elmehdibenali/lakehouse-ecommerce/actions/workflows/ci.yml)

Pipeline Big Data en **PySpark** et architecture **Médaillon** (Bronze, Silver, Gold) sur le jeu de données public **Olist** (e-commerce brésilien : 9 fichiers CSV, environ 100 000 commandes, 2016 à 2018). Le projet va de l'audit des données brutes jusqu'à un modèle en étoile et six familles d'indicateurs métier, avec réconciliation du chiffre d'affaires entre les couches et une étude d'optimisation Spark mesurée.

Auteur : `El Mehdi Benali`, étudiant en Big Data, EMSI (Maroc).

## Architecture

```mermaid
flowchart LR
    A["9 CSV Olist<br/>data/raw"] --> B["Bronze<br/>copie brute"]
    B --> C["Silver<br/>nettoyé et typé"]
    C --> Q[("Quarantaine<br/>cas incohérents")]
    C --> D["Gold<br/>modèle en étoile + KPI M1 à M6"]
```

| Couche | Rôle |
|---|---|
| Bronze | Copie fidèle des sources, après audit (clés, doublons, valeurs manquantes). |
| Silver | Types corrigés, règles de qualité appliquées, lignes incohérentes écartées vers une quarantaine. |
| Gold | Modèle dimensionnel (Kimball) en constellation et tables d'indicateurs prêtes à l'analyse. |

## Résultats clés

**Réconciliation du chiffre d'affaires** (Bronze, Silver, Gold) :

| Étape | CA (R$) |
|---|---|
| Bronze | 13 591 643,70 |
| moins la quarantaine | 3 098,61 |
| **Silver** | 13 588 545,09 |
| moins les commandes annulées ou indisponibles | 97 242,96 |
| **Ventes (Gold)** | **13 491 302,13** |

Le même total se retrouve dans les trois requêtes d'optimisation (Pareto, sessions/RFM, jointures).

**Modèle Gold** : 23 tables, dont 6 de base (`fact_order_items`, `fact_orders`, `dim_date`, `dim_product`, `dim_seller`, `dim_customer`) et 17 tables d'indicateurs (`kpi_m1_*` à `kpi_m6_*`).

**Indicateurs** (détails, limites et causes non établies dans le [rapport final](docs/rapport_final.md)) :

- **M1** : ventes par catégorie (Pareto) et série mensuelle. 18 catégories sur 74 réalisent 80 % du CA.
- **M2** : géographie (états et régions). Le taux de commandes livrées en retard est de 12,76 % dans le Nordeste, contre environ 6 % ailleurs.
- **M3** : livraison et satisfaction. Note moyenne de 2,27 pour les commandes en retard contre 4,29 sinon (constat ; la cause n'est pas établie).
- **M4** : segmentation RFM et rachat. Taux de rachat de 1,28 % à 90 jours sur une cohorte à horizon fixe.
- **M5** : statuts de commandes et anomalies (1 713 commandes bloquées plus de 60 jours dans un statut non final).
- **M6** : paiements (types, combinaisons, échéances, écarts).

**Optimisation Spark** (mesurée sur environ 10 Mo, voir [l'étude](docs/Optimisation.md)) :

- Désactiver l'AQE en gardant 200 partitions : environ 3 fois plus lent sur la requête de sessions.
- Forcer un sort-merge à la place du broadcast : environ 28 % plus lent sur la requête à deux jointures.
- Mettre en cache seulement les colonnes utiles : environ 34 % plus rapide que sans cache ; le cache des 14 colonnes est plus lent.
- `reduceByKey` écrit environ 160 fois moins de shuffle que `groupByKey`.

## Stack

PySpark 3.5.0, Parquet, Delta Lake (`delta-spark` 3.2.0, deux tables Gold seulement — voir plus bas), JupyterLab, Docker et Docker Compose.

## Lancer le projet

1. Télécharger les 9 CSV du jeu de données Olist (Kaggle) et les placer dans `data/raw/`. Les données ne sont pas versionnées.
2. Démarrer l'environnement et lancer le pipeline :

```bash
make up         # équivalent : docker compose up --build -d
make pipeline   # équivalent : docker compose exec spark python -m lakehouse all
```

`make` n'est pas installé par défaut sous Windows. Sans `make`, utiliser directement les commandes `docker compose` équivalentes indiquées ci-dessus et dans le tableau plus bas.

3. Ouvrir JupyterLab sur http://localhost:8889 (si un jeton est demandé, il est affiché dans `docker compose logs spark`). La Spark UI est sur http://localhost:4040 pendant l'exécution.
4. Les données sont écrites dans `data/bronze/`, `data/silver/` puis `data/gold/`.

Le pipeline peut aussi être lancé couche par couche (`python -m lakehouse bronze|silver|gold`). `src/lakehouse/` est la logique de référence du pipeline : les notebooks 01, 02, 05 et 06 l'importent entièrement ; 03 et 04 n'en importent que la configuration, la session Spark et les étapes de construction les plus isolées (dimensions, faits), et gardent en propre leurs cellules d'indicateurs et d'expérimentation. Les notebooks restent le journal d'audit pas à pas du projet :

| Notebook | Contenu |
|---|---|
| `00_exploration.ipynb` | Exploration des 9 fichiers sources |
| `01_bronze.ipynb` | Couche Bronze |
| `02_silver.ipynb` | Nettoyage, règles de qualité, quarantaine |
| `03_gold.ipynb` | Modèle en étoile, indicateurs M1 à M6, réconciliation du CA |
| `04_optimisation.ipynb` | Plans d'exécution, mesures, comparaisons Spark |
| `05_dashboard_export.ipynb` | Export des tables Gold pour le tableau de bord |
| `06_delta_merge_demo.ipynb` | Démonstration Delta Lake (MERGE, historique, rollback) sur une copie des tables, voir section Delta Lake |

### Commandes `make` et équivalents `docker compose`

| `make` | Équivalent `docker compose` | Rôle |
|---|---|---|
| `make up` | `docker compose up --build -d` | Démarre les conteneurs |
| `make down` | `docker compose down` | Arrête les conteneurs |
| `make pipeline` | `docker compose exec spark python -m lakehouse all` | Lance Bronze + Silver + Gold |
| `make test` | `docker compose exec spark pytest` | Lance les tests |
| `make dashboard` | `docker compose up --build -d dashboard` | Démarre le tableau de bord Streamlit |
| `make export` | `docker compose exec spark python -m lakehouse export` | Exporte les CSV du tableau de bord |
| `make check` | `docker compose exec spark python -m lakehouse check` | Contrôle qualité des données déjà produites, sans relancer le pipeline |

## Qualité des données

`src/lakehouse/quality.py` est un module de contrôles maison (pas un framework tiers type Great Expectations) : nombre de lignes attendu par table (Bronze, Gold), unicité des clés, colonnes monétaires non négatives, intégrité référentielle entre les faits et les dimensions Gold (`product_id`, `seller_id`, `customer_unique_id`, `order_date_key` : compte des orphelins), et réconciliation du CA entre couches. Chaque contrôle en échec affiche la valeur observée et la valeur attendue ; le programme sort avec un code non nul s'il y a au moins un échec.

```bash
python -m lakehouse check [bronze|silver|gold|all]   # contrôle les données déjà produites
python -m lakehouse gold --check                      # relance la couche puis contrôle
make check                                             # équivalent : docker compose exec spark python -m lakehouse check
```

Sur les données réelles de ce dépôt, les 20 contrôles Gold passent actuellement, y compris les 6 contrôles d'intégrité référentielle (0 orphelin constaté dans chaque cas — `dim_customer` est construit par une jointure `inner`, donc aucune commande ne peut pointer vers un client absent de la dimension).

## Delta Lake

`dim_customer` et `fact_orders` sont stockées en Delta Lake ; les 21 autres tables Gold restent en Parquet. Ce sont les deux seules tables Gold qu'une ré-ingestion incrémentale réaliste viendrait corriger après coup (un client qui change d'adresse, une commande dont le statut ou la note évolue) — c'est-à-dire les deux candidates à un `MERGE`. Les tables de faits/dimensions purement additives (`fact_order_items`, `dim_product`, `dim_date`, `dim_seller`) et les 17 tables de KPI, toujours reconstruites en entier à chaque exécution, n'ont pas besoin des garanties ACID ou du versionnement de Delta : Parquet suffit.

Point d'accès unique : `lakehouse.io.read_table(spark, path)` détecte le format (présence d'un dossier `_delta_log`) et lit en Delta ou en Parquet ; `lakehouse.io.write_table(df, path, format=...)` écrit dans l'un ou l'autre. Tout le code (notebooks, `export.py`, `quality.py`, tests) lit `dim_customer`/`fact_orders` par cette fonction plutôt que par `spark.read.parquet`, pour ne jamais lire les anciens fichiers qu'un Delta `MERGE` laisse sur disque pour le voyage dans le temps.

Les JAR Delta sont résolus par Ivy au moment du build de l'image Docker (le cache est chauffé en écrivant une table Delta jetable pendant le build), pas au démarrage du conteneur : une session Spark avec Delta démarre donc sans réseau (vérifié avec `docker run --network none`).

`notebooks/06_delta_merge_demo.ipynb` démontre un `MERGE` (mise à jour de lignes existantes + insertion de nouvelles lignes, comme une ré-ingestion incrémentale), l'historique des versions (`DESCRIBE HISTORY`) et un retour en arrière (time travel + `RESTORE TABLE ... TO VERSION AS OF`) — toujours sur une **copie** des tables dans `data/delta_merge_demo/`, jamais sur les vraies tables Gold ; le notebook vérifie explicitement à la fin que `data/gold/dim_customer` et `data/gold/fact_orders` sont inchangées.

## Tests

Les tests se lancent dans Docker :

```bash
docker compose exec spark pytest
# ou : make test
```

Les tests unitaires (petits DataFrames fabriqués : intervalle de Wilson, régions, sessions à 24 h, segmentation RFM, absence de fan-out) peuvent aussi tourner hors Docker, avec `uv` et un JDK 8/11/17 (`uv sync` puis `uv run pytest -m "not data"`) ; PySpark 3.5.0 n'est pas compatible avec un JDK plus récent.

Un test de non-régression (`tests/test_regression_data.py`, marqué `@pytest.mark.data`) compare le pipeline aux chiffres mesurés et documentés (CA par couche, dimensions/faits, nombre de tables KPI). Il est ignoré automatiquement si `DATA_DIR/raw` (les 9 CSV) est absent, donc en intégration continue.

`tests/test_delta.py` (écriture/lecture Delta, `MERGE`, `DESCRIBE HISTORY`, time travel, `RESTORE TABLE`) tourne sur des données fabriquées, sans le marqueur `data` : il s'exécute donc aussi en intégration continue, par le même chemin de code que dans Docker (`get_spark()` → `configure_spark_with_delta_pip`).

L'intégration continue (GitHub Actions, badge en haut de ce fichier) installe Java, Python 3.11 et PySpark 3.5.0 + `delta-spark` 3.2.0 depuis PyPI via `uv`, puis lance les tests sans les données réelles.

## Structure du dépôt

```
.
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── pyproject.toml
├── .github/workflows/ci.yml   intégration continue
├── src/lakehouse/             logique de référence du pipeline (bronze, silver, gold, io, quality, stats, config, CLI)
├── tests/                     tests pytest (unitaires + Delta + non-régression sur données réelles)
├── docs/            documentation (cadrage, audit, schéma, Silver, Gold, optimisation, rapport final)
├── notebooks/       les sept notebooks du pipeline (certains importent lakehouse en partie seulement)
├── dashboard/       tableau de bord Streamlit
└── data/            non versionné (raw, bronze, silver, gold, exports)
```

## Documentation

| Document | Contenu |
|---|---|
| [docs/cadrage.md](docs/cadrage.md) | Objectifs, périmètre et questions métier |
| [docs/audit_bronze.md](docs/audit_bronze.md) | Audit des données brutes |
| [docs/schema.md](docs/schema.md) | Schéma des données |
| [docs/silver.md](docs/silver.md) | Règles de nettoyage et quarantaine |
| [docs/gold.md](docs/gold.md) | Modèle en étoile, indicateurs, réconciliation, partitionnement |
| [docs/Optimisation.md](docs/Optimisation.md) | Étude d'optimisation Spark |
| [docs/rapport_final.md](docs/rapport_final.md) | Synthèse du projet, limites et suite |

## Méthode et rigueur

- Les chiffres attendus sont fixés par un audit avant chaque étape, puis comparés aux chiffres calculés.
- Chaque résultat est classé en constat (mesuré) ou en hypothèse (non démontrée) ; aucune cause n'est affirmée sans preuve.
- Les optimisations ne sont mesurées que sur des requêtes dont la justesse est vérifiée, avec 15 exécutions entrelacées et une règle de décision sur les intervalles interquartiles.

## Suite

Fait depuis la v1.0 : refactoring du pipeline en paquet Python (`src/lakehouse/`), tests pytest (unitaires et non-régression), Makefile, intégration continue GitHub Actions, contrôles de qualité automatisés entre couches (`lakehouse.quality`, voir plus haut), Delta Lake sur `dim_customer`/`fact_orders` avec démonstration `MERGE`/historique/rollback (voir plus haut).

Planifié ensuite (voir [docs/rapport_final.md](docs/rapport_final.md)) : orchestration Airflow, test de montée en charge.

## Données

Jeu de données public Olist (Kaggle). Se référer à la licence indiquée sur la page du jeu de données.