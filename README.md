# Détection des tendances — Plateforme Big Data (télécoms Maroc)

Projet « Processus Décisionnel BigData » : veille sur les réseaux sociaux (Maroc Telecom, inwi, Orange) pour détecter les thèmes émergents, le sentiment et les pics anormaux.

**Équipe :** Alaaeddine Bakkar · Mehdi Essakhi · Moad Erraji  
**Architecture :** Kappa + médaillon (Bronze/Silver/Gold) sur Delta Lake.

## Périmètre de ce dépôt (Alaaeddine — ingestion / lakehouse / qualité)

- Ingestion réelle : YouTube Data API → PostgreSQL → Debezium (CDC) → Kafka (`comments.raw`)
- Ingestion volume : générateur synthétique réaliste → Kafka (`is_synthetic=true`, exclu du ML)
- Lakehouse : Spark Structured Streaming → Delta Lake (MinIO/S3A) Bronze/Silver/Gold
- Qualité : Great Expectations sur la couche Silver
- RGPD : hash salé des auteurs, suppression PII en Silver, effacement via `governance/erasure_requests` + `DELETE/VACUUM` en Bronze/Silver/Gold

## Prérequis

- Docker Desktop + Docker Compose v2
- **Python 3.11.x** (pin recommandé ; les scripts hôte sont testés avec Python 3.11)
- Clé YouTube Data API v3 (restreinte à l'API YouTube + IP)
- **≥ 16 Go de RAM** pour faire tourner les 4 profils ensemble (`core` + `spark` + `orchestration` + `viz`) ; le profil `core` seul demande beaucoup moins.

## Démarrage rapide

```powershell
# 1) Config
Copy-Item .env.example .env   # puis renseigner YOUTUBE_API_KEY, PII_HASH_SALT, mots de passe

# 2) Infra (profil core uniquement)
docker compose --profile core up -d
docker compose --profile core ps

# 3) Topics Kafka (création explicite, retention.ms=-1)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic comments.raw --partitions 6 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=419430400 --config compression.type=lz4

# 4) Connecteur Debezium (généré depuis .env, sans secret en dur)
py -3.11 -m pip install -r requirements.txt
py -3.11 -m scripts.render_connector --out infra/connect/debezium-postgres.generated.json
curl.exe -s -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @infra/connect/debezium-postgres.generated.json

# 5) Test CDC (insert Postgres -> message Kafka comments.raw, clé string)
py -3.11 -m scripts.verify_cdc

# 6) Collecte YouTube (backfill / poll incrémental)
# Lit data/polling_videos.txt (75 vidéos curatées) + data/videos.csv pour l'opérateur.
py -3.11 -m ingestion.youtube_collector --mode backfill --max-videos-per-operator 1
py -3.11 -m ingestion.youtube_collector --mode poll --once --max-videos-per-operator 1
# Test rapide sur une seule vidéo du corpus :
py -3.11 -m ingestion.youtube_collector --mode backfill --video-ids 2DSDbsGcgY0 --operators maroc_telecom

# 7) Générateur synthétique
py -3.11 -m ingestion.synthetic_generator --rate 1000 --total 10000 --log-every 1000
py -3.11 -m ingestion.synthetic_generator --rate 1000 --total 15000 --realtime --spike --spike-operator orange --spike-duration-seconds 120 --log-every 1000
```

### Bronze (données visibles dans MinIO)

Le job Bronze relit `comments.raw` depuis le début et écrit une table Delta dans
`s3a://lakehouse/bronze/comments` avec un trigger `availableNow` (une passe, puis arrêt).

```powershell
docker compose --profile core --profile spark up -d
docker compose --profile core --profile spark exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.path.style.access=true --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider --conf spark.hadoop.fs.s3a.access.key=minioadmin --conf spark.hadoop.fs.s3a.secret.key=minioadmin_change_me /opt/spark-apps/bronze_stream.py
```

Sortie attendue : `BRONZE_DONE path=s3a://lakehouse/bronze/comments rows=...`.
Les fichiers apparaissent dans MinIO Console → bucket `lakehouse` → dossier `bronze/comments`.

Pour reconstruire Bronze avec **uniquement les commentaires YouTube réels** (sans les
13 000 synthétiques ni la ligne CDC de test), supprimer la table + son checkpoint puis
relancer la même commande `spark-submit` avec `-e BRONZE_REAL_ONLY=true` :

```powershell
docker exec td-minio /bin/sh -c "mc alias set local http://minio:9000 minioadmin minioadmin_change_me >/dev/null && mc rm --recursive --force local/lakehouse/bronze/comments local/lakehouse/checkpoints/bronze_comments"
```

Le topic Kafka n’est pas touché : la relecture depuis `earliest` recrée la table filtrée.

## Services (ports hôte)

| Service | Profil | URL |
|---|---|---|
| Kafka (bootstrap externe) | core | `localhost:9094` |
| Kafka Connect API | core | http://localhost:8083 |
| PostgreSQL | core | `localhost:5434` (`trenddb`) ; interne `postgres:5432` |
| MinIO API / Console | core | http://localhost:9000 / http://localhost:9001 |
| Kafka UI | ui | http://localhost:8080 |
| Spark Master UI | spark | http://localhost:8081 |
| Airflow (UI) | orchestration | http://localhost:8082 (`admin`) |
| Superset (UI) | viz | http://localhost:8088 (`admin`) |
| Grafana (UI) | viz | http://localhost:3000 (`admin`) |
| Prometheus (UI) | viz | http://localhost:9090 |
| MLflow (UI) | orchestration | http://localhost:8050 |

Profils : `docker compose --profile core up -d` (défaut) ; ajouter `--profile ui`, `--profile spark`, `--profile orchestration` ou `--profile viz` au besoin. Le profil `core` démarre seul ; les autres profils s'ajoutent par-dessus.

⚠️ **Mémoire** : les 4 profils ensemble consomment ~5 Go au repos et ~5,5–6 Go pendant un run Spark sur 16 Go (Airflow standalone ~1,3 Go, Kafka ~1 Go, Spark master/worker ~1,6 Go, Superset ~0,25 Go, Connect ~0,7 Go) ; Spark peut monter davantage selon le volume traité. Ne pas démarrer tout en même temps pendant le développement si la machine est déjà chargée.

## Orchestration (Airflow)

Profil `orchestration` : Airflow 2.7.1 (image locale `trend-airflow:2.7.1` construite depuis `infra/airflow/`), SQLite + `SequentialExecutor` (une tâche à la fois), UI sur http://localhost:8082 (`admin`, mot de passe `AIRFLOW_ADMIN_PASSWORD` dans `.env`).

```powershell
# Démarrer (Spark requis pour les tâches Spark)
docker compose --profile core --profile spark --profile orchestration up -d

# Reconstruire l'image après modification de infra/airflow/Dockerfile
docker compose --profile core --profile spark --profile orchestration build airflow

# Lister les DAGs / déclencher le pipeline complet
docker compose --profile core --profile spark --profile orchestration exec -T airflow airflow dags list
docker compose --profile core --profile spark --profile orchestration exec -T airflow airflow dags trigger trend_pipeline
```

- `trend_pipeline` : toutes les 15 minutes (`*/15 * * * *`), `catchup=False`, une seule exécution active à la fois. Chaîne : `poll_youtube → bronze → silver → score → gold_build → gold_to_postgres → ge_check`.
- `replay_kappa` : sans planification (`schedule=None`), à déclencher à la main ; rejoue Bronze/Silver puis rescore et reconstruit Gold.

## Visualisation (Superset)

Profil `viz` : Apache Superset 3.1.3 (image officielle épinglée), UI sur http://localhost:8088 (`admin`, mot de passe `SUPERSET_ADMIN_PASSWORD` dans `.env`). La base de métadonnées Superset est la base `superset` du même serveur PostgreSQL ; la connexion analytique `trend_analytics` lit `trenddb` avec `search_path=analytics`.

```powershell
# Démarrer Superset (la base de métadonnées est créée par superset-db-init)
docker compose --profile core --profile viz up -d superset-db-init superset

# Rejouer les bootstraps idempotents (admin, connexion, datasets, dashboard) sans redémarrer
docker compose --profile core --profile viz exec -T superset python /app/pythonpath/superset_bootstrap.py
docker compose --profile core --profile viz exec -T superset python /app/pythonpath/superset_dashboard_bootstrap.py
```

Le dashboard **Trend Detection** (`/superset/dashboard/trend-detection/`) contient 4 graphiques : volume de commentaires par mois et par opérateur, part de négatif par opérateur/thème, tableau des pics (`operator, hour, neg_count, z_score`) et répartition des thèmes par opérateur (sous-totaux `ALL` exclus).

Export / import du dashboard (archive versionnée) :

```powershell
# Export (tous les dashboards -> zip), puis copie vers l'hôte
docker compose --profile core --profile viz exec -T superset superset export-dashboards -f /tmp/dashboard.zip
docker compose --profile core --profile viz cp superset:/tmp/dashboard.zip superset/dashboard.zip

# Import
docker compose --profile core --profile viz cp superset/dashboard.zip superset:/tmp/dashboard.zip
docker compose --profile core --profile viz exec -T superset superset import-dashboards -p /tmp/dashboard.zip -u admin
```

## Supervision (Grafana + Prometheus)

Profil `viz` : Grafana 11.1.4 (http://localhost:3000, `admin` / `GRAFANA_ADMIN_PASSWORD`) et Prometheus v2.53.2 (http://localhost:9090). Les dashboards sont provisionnés automatiquement depuis `infra/grafana/provisioning/` :

- source PostgreSQL `trend_analytics` (schéma `analytics`) : volume horaire par opérateur, part de négatif par opérateur/thème, répartition des thèmes par opérateur, pics anormaux (z-score) ;
- source Prometheus : état des cibles scrapées (`up`).

```powershell
docker compose --profile core --profile viz up -d prometheus grafana
```

Prometheus conserve ses métriques 15 jours (`--storage.tsdb.retention.time=15d`) et scrape Prometheus + Grafana (`infra/prometheus/prometheus.yml`).

## MLflow (suivi des expériences)

Profil `orchestration` : serveur MLflow sur http://localhost:8050, partage le dossier `mlruns/` avec Spark. Les runs de l'expérience `trend-detection` (baseline, arabizi_off, arabizi_on) y restent consultables.

```powershell
docker compose --profile orchestration up -d mlflow
```

## MinIO : rôle Bronze en lecture seule + rétention

`minio-init` crée la policy `bronze-readonly` et l'utilisateur `MINIO_BRONZE_RO_USER` (accès limité au préfixe `bronze/`), ainsi qu'une règle de cycle de vie qui expire les objets Bronze après `BRONZE_RETENTION_DAYS` jours (180 par défaut).

```powershell
mc alias set local http://localhost:9000 $MINIO_BRONZE_RO_USER $MINIO_BRONZE_RO_PASSWORD
mc ls local/lakehouse/bronze/comments   # lecture autorisée
mc ls local/lakehouse/gold/             # accès refusé
```

## Cheat sheet (démarrage / arrêt)

| Objectif | Commande |
|---|---|
| Core seul | `docker compose --profile core up -d` |
| Core + Spark | `docker compose --profile core --profile spark up -d` |
| Core + Spark + Airflow | `docker compose --profile core --profile spark --profile orchestration up -d` |
| Core + Superset | `docker compose --profile core --profile viz up -d superset-db-init superset` |
| Tout (4 profils) | `docker compose --profile core --profile spark --profile orchestration --profile viz up -d` |
| État des conteneurs | `docker compose --profile core --profile spark --profile orchestration --profile viz ps` |
| Logs d'un service | `docker compose --profile core --profile spark --profile orchestration --profile viz logs -f airflow` |
| Arrêter (volumes conservés) | `docker compose --profile core --profile spark --profile orchestration --profile viz down` |
| Arrêter + supprimer les volumes | `docker compose --profile core --profile spark --profile orchestration --profile viz down -v` (destructif) |
| Mémoire temps réel | `docker stats --no-stream` |

## Structure

```text
infra/                  # Postgres init (schema CDC), template connecteur, scripts Kafka, images Airflow/Superset
ingestion/              # collecteur YouTube, générateur synthétique, contrat de schéma
data/                   # corpus de polling curaté (videos.csv + polling_videos.txt)
spark/                  # jobs Bronze/Silver/Gold + replay Kappa (Bronze disponible)
ml/                     # couche ML : normalisation, features, split, entraînement, analyse d'erreurs, scoring, agrégats Gold
airflow/                # DAGs trend_pipeline et replay_kappa + utilitaires partagés
superset/               # configuration, bootstraps idempotents (datasets, dashboard) et dashboard.zip exporté
quality/                # suites Great Expectations exécutées par Airflow
docs/                   # contrat de schéma, architecture
scripts/                # render_connector, verify_cdc
```

## Contrat de données

Voir [`docs/schema-contract.md`](docs/schema-contract.md).  
`is_synthetic=true` doit être filtré pour toute évaluation ML.

## Sécurité / RGPD

- `.env` est ignoré par git (ne jamais committer de clé API / sel / mots de passe).
- Le connecteur Debezium est **généré** depuis `.env` (`infra/connect/debezium-postgres.generated.json`, ignoré).
- `author_hash` = SHA-256 salé ; aucun identifiant auteur brut stocké.
- PII nettoyées en Silver ; effacement via `s3a://lakehouse/governance/erasure_requests` (clé `author_hash`) + `DELETE/VACUUM` Delta en Bronze/Silver/Gold. Kafka conserve le brut jusqu'à expiration de la rétention (400 Mo/partition) — à mentionner dans le rapport.
- **Kafka conserve le contenu brut** (rétention longue pour replay Kappa) : le droit à l'effacement est appliqué en Silver/Gold (pas de réécriture du log Kafka).
- Restreindre la clé GCP : *YouTube Data API v3* uniquement + restriction IP.

## Notes

- Le générateur cible la démo à 1M événements maximum (`--total 1000000 --rate 500`). 10M est hors périmètre sur cette machine (disque insuffisant).
- `retention.bytes` est **par partition** : 419430400 (400 MB) × 6 partitions ≈ 2,4 GB au total. Ne pas revendiquer un rejeu complet au-delà de ce volume.
- Poll : intervalle 15 minutes, maximum 20 vidéos les plus récemment actives par cycle (repli à froid également plafonné). Estimation de quota journalière ≈ 1 900 unités. Limite connue : les **nouvelles réponses sur d'anciens threads** ne sont pas rafraîchies par l'arrêt anticipé (seuls les nouveaux commentaires racines sont vus).
- Qualité du corpus : sur 279 vidéos de `videos.csv`, 168 opérateurs sont inférés du titre, 13 de la chaîne, 9 saisis manuellement, 89 sans étiquette. Les vidéos « comparatives » peuvent porter une étiquette opérateur trompeuse — à signaler à l'équipe ML.
- Le rejeu Kappa (replay) sera fourni via `spark/replay.py` (reset checkpoint + relecture Kafka).

## ML (réalisé par Mehdi Essakhi)

Couche ML/analytics : annotations → normalisation → features → split → entraînement → analyse d'erreurs → scoring → agrégats Gold. Le code est dans `ml/` et s'exécute dans le conteneur `spark-master` (Spark 3.5.1 + MLflow). Aucune donnée synthétique n'est utilisée pour l'entraînement ou l'évaluation.

### Données annotées

- Entrée de référence (finale, non modifiée) : `data/annotation_sample_v2_annotated.csv` (1 500 commentaires annotés manuellement).
- Filtre appliqué : suppression des lignes dont `sentiment` ou `theme` est vide ou vaut `incertain` → **1 485 lignes conservées** (15 lignes `sentiment=incertain` supprimées).
- `split_humain` n'est **pas** utilisé pour l'entraînement ni la sélection du modèle ; il ne sert qu'à reporter une métrique supplémentaire sur les lignes humaines tombant dans les vidéos de test.

### Pipeline

| Étape | Fichier | Rôle |
|---|---|---|
| Normalisation | `ml/normalize.py` | Fonction pure `normalize(text, use_arabizi_map=True)` : retire URLs/`@mentions`, minuscules, retire diacritiques/tatweel arabes, unifie les aléf, mappe l'arabizi (`3→ع`, `7→ح`, `9→ق`) sur les tokens latins, réduit les lettres Unicode répétées (chiffres/emojis intacts), normalise les espaces. Tests unitaires : `ml/tests/test_normalize.py` (27 tests). |
| Features | `ml/features.py` | `add_text_norm` (UDF) puis 12 étapes Spark ML : espacement des caractères, `Tokenizer`, bigrammes de mots, N-grammes de caractères 2–5, concaténation, `HashingTF(2^18=262 144)`, `IDF(minDocFreq=2)`. IDF est appris sur le train uniquement. |
| Split | `ml/split.py` | Split déterministe (seed 42) par `video_id`, stratifié par opérateur, proportions cibles 70/15/15, sans lire les labels. Résultat sur le corpus actuel : 61 vidéos → 43 train / 9 val / 9 test ; lignes annotées 767 / 151 / 567 ; `data/video_split.csv`. |
| Entraînement | `ml/train.py` | Régression logistique multinomiale (`maxIter=100`, `regParam=0.1`, `elasticNetParam=0`, sans pondération de classes) pour `sentiment` et `theme`. Variantes `arabizi_off` / `arabizi_on` + ligne baseline classe majoritaire. Sélection par macro F1 de validation (égalité → variante avec mapping). Rapporte F1 par classe, support, matrices de confusion, métriques test et slice humaine. MLflow : expérience `trend-detection` (`file:///opt/mlruns`), 6 runs par exécution ; meilleur modèle sauvegardé dans `s3a://lakehouse/models/<task>` avec `<task>_meta.json` (classes, `use_arabizi_map`, paramètres, métriques, run MLflow), puis rechargé pour vérifier ses prédictions. |
| Analyse d'erreurs | `ml/error_analysis.py` | Applique les modèles sauvegardés aux lignes de test (567 par tâche) et exporte les 15 erreurs de plus faible confiance par tâche dans `data/exports/misclassified_test.csv` (colonnes `task, comment_id, video_id, operator, text, true, predicted, confidence`). |
| Scoring | `ml/score.py` | Applique les modèles sauvegardés à tous les commentaires réels de Silver (`is_synthetic=false`, `comment_id NOT LIKE 'cdc-%'` → 22 558 lignes sur le dernier run) et écrit `s3a://lakehouse/silver_scored/comments` en Delta : `comment_id, sentiment_pred, theme_pred, sentiment_probs, theme_probs` (probabilités alignées sur l'ordre `classes` des métadonnées). |
| Agrégats Gold | `ml/gold_build.py` | Reconstruit en batch les tables Delta Gold sous `s3a://lakehouse/gold/` : `operator_hourly`, `cube_trends`, `spikes`. `spark/gold_stream.py` n'est pas modifié. |

### Résultats de référence (split seed 42)

| Tâche | Variante retenue | Val macro F1 | Test macro F1 | Test accuracy | Test slice humaine macro F1 (n=75) |
|---|---|---:|---:|---:|---:|
| `sentiment` | `arabizi_off` (`use_arabizi_map=false`) | 0.6649 | 0.5681 | 0.8642 | 0.5529 |
| `theme` | `arabizi_on` (`use_arabizi_map=true`) | 0.3682 | 0.3959 | 0.8148 | 0.4363 |

Baseline majorité (classe majoritaire du train) : `sentiment` val 0.2688 / test 0.3011 ; `theme` val 0.1116 / test 0.1436. Les rapports détaillés par variante sont dans les runs MLflow (`mlruns/`).

Analyse d'erreurs : 77/567 erreurs de sentiment (13,58 %) et 105/567 erreurs de thème (18,52 %) sur le test. Les deux tableaux exportent 15 lignes chacun (30 lignes).

Répartition des prédictions sur le dernier run (22 558 commentaires réels scorés) :
- sentiment : `neutre=19 136`, `positif=2 196`, `negatif=1 226`
- thème : `hors_sujet=16 876`, `internet_fibre=3 407`, `autre=1 136`, `prix_offres=620`, `service_client=484`, `reseau_panne=35`

### Tables Gold produites

| Table Delta | Lignes | Contenu |
|---|---:|---|
| `s3a://lakehouse/gold/operator_hourly` | 14 147 | Même schéma que `spark/gold_stream.py` (`operator, hour_bucket, comment_count, synthetic_count, real_count, distinct_videos, avg_content_length, sentiment_label, theme_label, gold_processed_ts`). Les placeholders `unscored`/`unclassified` sont remplacés par le label prédit majoritaire par opérateur-heure (égalités tranchées alphabétiquement). Total `comment_count=22 558`, `synthetic_count=0`. |
| `s3a://lakehouse/gold/cube_trends` | 119 155 | Cube `cube(operator, theme, sentiment, hour)` avec `comment_count` ; les sous-totaux NULL sont remplacés par `'ALL'` (y compris `hour`, formaté `yyyy-MM-dd HH:00:00` en UTC) ; total général = 22 558. |
| `s3a://lakehouse/gold/spikes` | 290 | Z-score glissant du volume horaire de commentaires `negatif` par opérateur sur une grille horaire complète complétée par des zéros. Baseline = 24 heures précédentes (hors heure courante), écart-type d'échantillon ; une heure n'est évaluée que si elle a au moins `--min-baseline 5` heures de baseline et un écart-type > 0 ; les lignes avec `z_score >= 3.0` sont écrites (`operator, hour_bucket, negative_count, baseline_hours, baseline_mean, baseline_std, z_score, gold_processed_ts`). Défauts : `--window-hours 24 --min-baseline 5 --z-threshold 3.0`. |

### Commandes

```powershell
# Tests de normalisation
docker compose exec -T -e PYTHONIOENCODING=utf-8 -e PYTHONDONTWRITEBYTECODE=1 spark-master python3 -m pytest -p no:cacheprovider /opt/ml/tests/test_normalize.py -q

# Split vidéo déterministe -> data/video_split.csv
docker compose exec -T -e PYTHONIOENCODING=utf-8 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/split.py

# Smoke check des features sur Silver (optionnel)
docker compose exec -T -e PYTHONIOENCODING=utf-8 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/features.py

# Entraînement + MLflow + sauvegarde des modèles
docker compose exec -T -e PYTHONIOENCODING=utf-8 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/train.py

# Analyse d'erreurs sur le test -> data/exports/misclassified_test.csv
docker compose exec -T -e PYTHONIOENCODING=utf-8 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/error_analysis.py

# Scoring de tous les commentaires réels -> s3a://lakehouse/silver_scored/comments
docker compose exec -T -e PYTHONIOENCODING=utf-8 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/score.py

# Reconstruction batch des tables Gold
docker compose exec -T -e PYTHONIOENCODING=utf-8 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/gold_build.py
```

Sorties attendues (dernier run sur 22 558 commentaires réels) : `TRAIN_OK tasks=2`, `ERROR_ANALYSIS_OK rows=30`, `SCORE_OK rows=22558`, `GOLD_BUILD_OK hourly_rows=14147 cube_rows=119155 spike_rows=290`. Les options CLI permettent de rejouer avec d'autres paramètres (`--reg-param`, `--num-features`, `--min-doc-freq`, `--window-hours`, `--min-baseline`, `--z-threshold`, etc.).

*Couche ML réalisée par Mehdi Essakhi.*

## Livrables documentaires

| Livrable | Fichiers |
|---|---|
| Rapport (15 pages) | `docs/rapport.pdf` · `docs/rapport.docx` · source `docs/rapport.md` |
| Diaporama de soutenance (13 diapositives) | `docs/soutenance.pdf` · `docs/soutenance.pptx` |
| Preuves d'exécution | `docs/validation.md` (sections 1 à 14) |
| Fiche de contribution individuelle | `docs/fiche_contribution.md` |
| Dashboard Superset exporté | `superset/dashboard.zip` |
