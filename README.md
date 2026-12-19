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

Profils : `docker compose --profile core up -d` (défaut) ; ajouter `--profile ui` ou `--profile spark` au besoin.

## Structure

```text
infra/                  # Postgres init (schema CDC), template connecteur, scripts Kafka
ingestion/              # collecteur YouTube, générateur synthétique, contrat de schéma
data/                   # corpus de polling curaté (videos.csv + polling_videos.txt)
spark/                  # jobs Bronze/Silver/Gold + replay Kappa (Bronze disponible)
quality/                # (à venir) suites Great Expectations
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
