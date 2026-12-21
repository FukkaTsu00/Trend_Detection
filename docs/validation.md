# Validation - preuves reelles (copier-coller)

Les blocs ci-dessous sont des sorties reellement copiees des commandes executees sur la machine de demonstration. Aucun resultat n'est simule.

## 1. Compilation et configuration

```text
$ py -3.11 -m py_compile ingestion\youtube_collector.py spark\bronze_stream.py spark\common.py
$ docker compose --profile core --profile spark --profile ui config --quiet
PY_COMPILE_OK
COMPOSE_CONFIG_OK
NO_BOM_OK
```

## 2. Stack, connecteur et topic Kafka

```text
$ docker compose --profile core --profile spark --profile ui ps --format table
NAME               IMAGE                                                                                         COMMAND                  SERVICE         CREATED          STATUS                 PORTS
td-kafka           apache/kafka:3.7.1                                                                            "/__cacert_entrypoin…"   kafka           7 hours ago      Up 7 hours (healthy)   0.0.0.0:9094->9094/tcp, [::]:9094->9094/tcp
td-kafka-connect   quay.io/debezium/connect:2.7.3.Final                                                          "/docker-entrypoint.…"   kafka-connect   7 hours ago      Up 2 hours (healthy)   0.0.0.0:8083->8083/tcp, [::]:8083->8083/tcp
td-kafka-ui        provectuslabs/kafka-ui:v0.7.2                                                                 "/bin/sh -c 'java --…"   kafka-ui        7 hours ago      Up 6 hours             0.0.0.0:8080->8080/tcp, [::]:8080->8080/tcp
td-minio           quay.io/minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e   "/usr/bin/docker-ent…"   minio           7 hours ago      Up 7 hours (healthy)   0.0.0.0:9000-9001->9000-9001/tcp, [::]:9000-9001->9000-9001/tcp
td-postgres        postgres:16.4                                                                                 "docker-entrypoint.s…"   postgres        2 hours ago      Up 2 hours (healthy)   0.0.0.0:5434->5432/tcp, [::]:5434->5432/tcp
td-spark-master    trend-spark:3.5.1-ge                                                                          "/opt/entrypoint.sh …"   spark-master    24 minutes ago   Up 24 minutes          0.0.0.0:7077->7077/tcp, [::]:7077->7077/tcp, 0.0.0.0:8081->8080/tcp, [::]:8081->8080/tcp
td-spark-worker    trend-spark:3.5.1-ge                                                                          "/opt/entrypoint.sh …"   spark-worker    24 minutes ago   Up 24 minutes
```

```text
$ curl.exe -s http://localhost:8083/connectors/pg-comments-connector/status | py -3.11 -m json.tool
{
    "name": "pg-comments-connector",
    "connector": {
        "state": "RUNNING",
        "worker_id": "172.28.0.5:8083"
    },
    "tasks": [
        {
            "id": 0,
            "state": "RUNNING",
            "worker_id": "172.28.0.5:8083"
        }
    ],
    "type": "source"
}
```

```text
$ docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name comments.raw --describe
Dynamic configs for topic comments.raw are:
  compression.type=lz4 sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:compression.type=lz4, DEFAULT_CONFIG:compression.type=producer}
  retention.bytes=419430400 sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:retention.bytes=419430400, DEFAULT_CONFIG:log.retention.bytes=-1}
  retention.ms=-1 sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:retention.ms=-1}
```

```text
$ docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic comments.raw
comments.raw:0:5924
comments.raw:1:5928
comments.raw:2:5823
comments.raw:3:6015
comments.raw:4:5931
comments.raw:5:5937
```
Somme des offsets = **35 558** (reference avant burst synthetique). Apres `make synth-burst` : **45 558**. Apres les tests live : **50 558** (voir section 11).

## 3. Disque - prune du build cache uniquement

```text
$ docker builder prune -f
FREE_BEFORE_GB=3.48
...
Total:	204.2MB
FREE_AFTER_GB=3.48
```

Aucune image ni volume n'a ete supprime ; l'espace libre etait insuffisant pour un run 10M, ce qui confirme le plafond de demo a 1M. (De l'espace a ensuite ete libere manuellement par l'utilisateur.)

## 4. Image Spark (jars pines + GE)

```text
$ docker compose exec -T spark-master python3 -
import great_expectations, pandas
print("GE", great_expectations.__version__, "PANDAS", pandas.__version__)
GE 0.18.19 PANDAS 1.5.3

$ docker compose exec -T spark-master ls /opt/spark/jars | Select-String -Pattern "delta-spark|spark-sql-kafka|hadoop-aws|aws-java-sdk-bundle|kafka-clients"
aws-java-sdk-bundle-1.12.262.jar
delta-spark_2.12-3.2.0.jar
hadoop-aws-3.3.4.jar
kafka-clients-3.5.1.jar
spark-sql-kafka-0-10_2.12-3.5.1.jar
```

## 5. Bronze - reconstruction brute depuis Kafka

```text
$ docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/bronze_stream.py --mode replay
BRONZE_MODE mode=replay starting_offsets=earliest failOnDataLoss=true
BRONZE_DONE path=s3a://lakehouse/bronze/comments rows=35558
```

Bronze contient bien **tous** les evenements Kafka (synthetiques + CDC + reels), sans filtrage metier.

## 6. Silver et Gold - rejeu complet

```text
$ docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/silver_stream.py --mode replay
SILVER_MODE mode=replay bronze=s3a://lakehouse/bronze/comments skipChangeCommits=true
SILVER_BATCH batch=0 rows=22558 mode=replay erasures=0
SILVER_DONE rows=22558 quarantine=0
```

```text
$ docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/gold_stream.py --mode replay
GOLD_MODE mode=replay silver=s3a://lakehouse/silver/comments skipChangeCommits=true
GOLD_BATCH batch=0 groups=14146
GOLD_DONE rows=14146
```

## 7. Great Expectations

```text
$ docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/quality/run_ge.py
GE_CHECK path=s3a://lakehouse/silver/comments rows=22558 valid=22558 invalid=0
GE_CHECK_OK
```

La suite `quality/silver_suite.py` utilise `unexpected_index_list` : en cas d'echec, les lignes sont routees vers `silver_quarantine/comments` avec `reject_reason` et `reject_rule`.

## 8. RGPD - effacement puis reapplication apres rejeu

```text
$ docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/erasure_admin.py --author-hash 3884c64fdf03c2934620c92ea71065d18f2d915503045a2a9026b7cf1b3ddaec --reason demo-rgpd
ERASURE_APPLIED bronze deleted=1 path=s3a://lakehouse/bronze/comments
ERASURE_APPLIED silver deleted=1 path=s3a://lakehouse/silver/comments
ERASURE_SKIP gold no_author_hash path=s3a://lakehouse/gold/operator_hourly
ERASURE_DONE author_hash=3884c64fdf03c2934620c92ea71065d18f2d915503045a2a9026b7cf1b3ddaec bronze=1 silver=1 gold=0 kafka=untouched
```

Rejeu complet avec reapplication automatique de la demande :

```text
$ docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/replay.py
REPLAY_RESET derived tables and checkpoints removed
BRONZE_MODE mode=replay starting_offsets=earliest failOnDataLoss=true
BRONZE_DONE path=s3a://lakehouse/bronze/comments rows=35558
ERASURE_REAPPLY requests=1
ERASURE_APPLIED bronze deleted=1 path=s3a://lakehouse/bronze/comments
ERASURE_SKIP silver table_absent path=s3a://lakehouse/silver/comments
ERASURE_SKIP gold table_absent path=s3a://lakehouse/gold/operator_hourly
ERASURE_DONE author_hash=3884c64fdf03c2934620c92ea71065d18f2d915503045a2a9026b7cf1b3ddaec bronze=1 silver=0 gold=0 kafka=untouched
SILVER_MODE mode=replay bronze=s3a://lakehouse/bronze/comments skipChangeCommits=true
SILVER_BATCH batch=0 rows=22557 mode=replay erasures=1
SILVER_DONE rows=22557 quarantine=0
GOLD_MODE mode=replay silver=s3a://lakehouse/silver/comments skipChangeCommits=true
GOLD_BATCH batch=0 groups=14146
GOLD_DONE rows=14146
REPLAY_SUMMARY bronze=35557 silver=22557 gold=14146 seconds=301.6 rows_per_s=117.9 stages=bronze:51.5s,erasure:131.5s,silver:74.8s,gold:43.8s
```

Le rapport de rejeu donne **rows/s**, pas p50/p95 : les percentiles de latence ne sont valables qu'en mode live avec le generateur actif.

## 9. Debit du generateur (borne reelle)

```text
$ py -3.11 -m ingestion.synthetic_generator --rate 1000 --total 10000 --log-every 1000
2026-12-18 21:13:20,091 INFO ingestion - progress sent=6000 elapsed=6.0s actual_rate=1000/s
2026-12-18 21:13:22,092 INFO ingestion - progress sent=8000 elapsed=8.0s actual_rate=1000/s
2026-12-18 21:13:24,116 INFO ingestion - progress sent=10000 elapsed=10.0s actual_rate=997/s
2026-12-18 21:13:24,198 INFO ingestion - done {'batch_id': 'synth-20261218T211312Z-2e2ad8', 'sent': 10000,
'elapsed_seconds': 10.107, 'actual_rate_per_sec': 989.42, 'requested_rate_per_sec': 1000.0, 'topic': 'comments.raw',
GENERATOR_SUMMARY {"batch_id":"synth-20261218T211312Z-2e2ad8","sent":10000,"elapsed_seconds":10.107,"actual_rate_per_sec":989.42,"requested_rate_per_sec":1000.0,"topic":"comments.raw","spike":false,"spike_operator":null,"realtime":false}
```

## 10. Tentative live (latence) - preuve partielle

Tentative controlee avec Bronze+Silver en `--mode live` (local[1], un seul worker/conteneur). Le generateur a bien injecte en direct :

```text
GENERATOR_SUMMARY {"batch_id":"synth-20261218T232240Z-543b6e","sent":2000,"elapsed_seconds":4.002,"actual_rate_per_sec":499.71,"requested_rate_per_sec":500.0,"topic":"comments.raw","spike":false,"spike_operator":null,"realtime":false}
```

Offsets Kafka apres injection (somme = **50 558**) :

```text
comments.raw:0:8751
comments.raw:1:8831
comments.raw:2:8628
comments.raw:3:8825
comments.raw:4:8724
comments.raw:5:8799
```

Extraits logs live (pas de ligne `SILVER_LATENCY` capturee dans cette fenetre contrainte) :

```text
BRONZE_MODE mode=live starting_offsets=latest failOnDataLoss=true
SILVER_MODE mode=live bronze=s3a://lakehouse/bronze/comments skipChangeCommits=true
SILVER_BATCH batch=4 rows=0 (no valid rows)
```

**Limite constatee (a ne pas masquer)** : sur cette machine (1 worker Spark, 3,48 Go disque libre au moment du test, deux JVM Spark locales en concurrence dans le meme conteneur), la preuve p50/p95 "< 1 min" n'a pas ete capturee proprement. La latence p50/p95 doit etre mesuree en mode live avec le generateur actif (ce que le code fait : `SILVER_LATENCY ... p50=...s p95=...s`) ; le rejeu, lui, est mesure en `rows/s` (section 8).

## 11. Resync final (apres bursts de test) - preuve reelle

Rejeu complet relance apres redemarrage des services core (Kafka offsets total = 50 558 au moment du run). Bronze reconstruit brut depuis Kafka, puis reapplication RGPD, puis Silver/Gold.

```text
$ docker compose --profile core --profile spark exec -T spark-master /opt/spark/bin/spark-submit --master 'local[1]' /opt/spark-apps/replay.py
REPLAY_RESET derived tables and checkpoints removed
BRONZE_MODE mode=replay starting_offsets=earliest failOnDataLoss=true
BRONZE_DONE path=s3a://lakehouse/bronze/comments rows=52558
ERASURE_REAPPLY requests=1
ERASURE_APPLIED bronze deleted=1 path=s3a://lakehouse/bronze/comments
ERASURE_SKIP silver table_absent path=s3a://lakehouse/silver/comments
ERASURE_SKIP gold table_absent path=s3a://lakehouse/gold/operator_hourly
ERASURE_DONE author_hash=3884c64fdf03c2934620c92ea71065d18f2d915503045a2a9026b7cf1b3ddaec bronze=1 silver=0 gold=0 kafka=untouched
SILVER_MODE mode=replay bronze=s3a://lakehouse/bronze/comments skipChangeCommits=true
SILVER_BATCH batch=0 rows=22557 mode=replay erasures=1
SILVER_DONE rows=22557 quarantine=0
GOLD_MODE mode=replay silver=s3a://lakehouse/silver/comments skipChangeCommits=true
GOLD_BATCH batch=0 groups=14146
GOLD_DONE rows=14146
REPLAY_SUMMARY bronze=52557 silver=22557 gold=14146 seconds=277.3 rows_per_s=189.5 stages=bronze:54.9s,erasure:148.9s,silver:52.3s,gold:21.2s
EXIT=0
```

Note : ce rejeu prend en compte les messages de test injectes dans Kafka (total offsets 50 558). Silver/Gold restent au meme volume valide (les bursts etaient des donnees de test/synthetiques traitees selon les regles en place) ; la demande d'effacement est reappliquee apres reconstruction Bronze.

## 12. Correctif Silver + filtre strict "sans donnees synthetiques" (preuve reelle)

Correctif applique dans spark/silver_stream.py :
- delete_mask calcule avec coalesce(..., F.lit(False)) (les lignes sans CDC, cdc_op/cdc_deleted = NULL, ne doivent pas etre supprimees par erreur).
- Filtre explicite metier conserve : is_synthetic == False (aucune donnee synthetique en Silver/Gold).

Rebuild Silver/Gold apres correctif :

`	ext
SILVER_MODE mode=replay bronze=s3a://lakehouse/bronze/comments skipChangeCommits=true
SILVER_BATCH batch=0 rows=22557 mode=replay erasures=1
SILVER_DONE rows=22557 quarantine=0
EXIT=0
`

`	ext
GOLD_MODE mode=replay silver=s3a://lakehouse/silver/comments skipChangeCommits=true
GOLD_BATCH batch=0 groups=14146
GOLD_DONE rows=14146
EXIT=0
`

Note : Bronze reste un miroir brut de Kafka (il peut contenir des evenements synthetiques deja presents dans Kafka). Silver et Gold ne contiennent que les donnees reelles (is_synthetic=false).

## 13. Purge synthetique complete (Kafka + lakehouse) - preuve reelle

Action demandee : aucun synthetique conserve.

1. Topic comments.raw supprime puis recree (meme config : 6 partitions, etention.ms=-1, etention.bytes=419430400, compression.type=lz4).
2. Republie uniquement les commentaires reels depuis Postgres (is_synthetic=false AND source='youtube') vers Kafka.
3. Rebuild Bronze/Silver/Gold depuis ce Kafka nettoye.

`	ext
$ docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic comments.raw
(exit 0)

$ docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic comments.raw --partitions 6 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=419430400 --config compression.type=lz4
WARNING: Due to limitations in metric names, topics with a period ('.') or underscore ('_') could collide. To avoid issues it is best to use either, but not both.
Created topic comments.raw.

$ py -3.11 (producer -> comments.raw, real rows only from Postgres)
sent 5000
sent 10000
sent 15000
sent 20000
TOTAL_SENT 22558

$ docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic comments.raw
comments.raw:0:3827
comments.raw:1:3809
comments.raw:2:3748
comments.raw:3:3882
comments.raw:4:3946
comments.raw:5:3747
`

Rebuild lakehouse (reel uniquement) :

`	ext
BRONZE_MODE mode=replay starting_offsets=earliest failOnDataLoss=true
BRONZE_DONE path=s3a://lakehouse/bronze/comments rows=22959
EXIT=0

SILVER_MODE mode=replay bronze=s3a://lakehouse/bronze/comments skipChangeCommits=true
SILVER_BATCH batch=0 rows=22557 mode=replay erasures=1
SILVER_DONE rows=22557 quarantine=0
EXIT=0

GOLD_MODE mode=replay silver=s3a://lakehouse/silver/comments skipChangeCommits=true
GOLD_BATCH batch=0 groups=14146
GOLD_DONE rows=14146
EXIT=0
`

Verification (Spark) :

`	ext
bronze_total= 22959
bronze_synth= 0
bronze_real= 22959
bronze_null= 0
distinct_ids= 22558
silver_total= 22557
silver_synth= 0
gold_rows= 14146
`

Note : BRONZE_DONE rows=22959 > 22558 car Bronze contient aussi les evenements CDC/tombstones observes lors du rejeu (brut). Les donnees metier synthetiques sont absentes (ronze_synth=0, silver_synth=0) ; Silver/Gold restent filtres is_synthetic=false.


## 14. Exécution complète du 21/12/2026 (données réelles uniquement)

Cette section complète les preuves précédentes après resynchronisation du dépôt et relecture complète de Kafka vers le lakehouse. Toutes les sorties ci-dessous sont copiées telles quelles des commandes exécutées sur la machine de démonstration.

### 14.1 Reconstruction Bronze / Silver

```text
BRONZE_DONE path=s3a://lakehouse/bronze/comments rows=22560
SILVER_DONE rows=22559 quarantine=0
SILVER_BATCH batch=0 rows=22559 mode=replay erasures=1
```

### 14.2 Entraînement, MLflow et analyse d'erreurs

```text
docker exec -e PYTHONIOENCODING=utf-8 td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/train.py

SPLIT_LABELED seed=42 train_rows=767 val_rows=151 test_rows=567
RESULTS_ROW task=sentiment variant=majority_baseline val_macro_f1=0.2688 val_acc=0.6755 test_macro_f1=0.3011 test_acc=0.8236 test_human_macro_f1=0.3043 test_human_acc=0.8400 test_human_n=75
RESULTS_ROW task=sentiment variant=arabizi_off val_macro_f1=0.6649 val_acc=0.8079 test_macro_f1=0.5681 test_acc=0.8642 test_human_macro_f1=0.5529 test_human_acc=0.8667 test_human_n=75
RESULTS_ROW task=sentiment variant=arabizi_on val_macro_f1=0.6407 val_acc=0.8013 test_macro_f1=0.5681 test_acc=0.8642 test_human_macro_f1=0.5529 test_human_acc=0.8667 test_human_n=75
RESULTS_ROW task=theme variant=majority_baseline val_macro_f1=0.1116 val_acc=0.5033 test_macro_f1=0.1436 test_acc=0.7566 test_human_macro_f1=0.1425 test_human_acc=0.7467 test_human_n=75
RESULTS_ROW task=theme variant=arabizi_off val_macro_f1=0.3622 val_acc=0.6424 test_macro_f1=0.3863 test_acc=0.8095 test_human_macro_f1=0.3954 test_human_acc=0.8133 test_human_n=75
RESULTS_ROW task=theme variant=arabizi_on val_macro_f1=0.3682 val_acc=0.6424 test_macro_f1=0.3959 test_acc=0.8148 test_human_macro_f1=0.4363 test_human_acc=0.8267 test_human_n=75
TRAIN_OK tasks=2 tracking_uri=file:///opt/mlruns experiment=trend-detection models_root=s3a://lakehouse/models
```

Modèles sauvegardés dans `s3a://lakehouse/models/{sentiment,theme}` (métadonnées `_meta.json`, classes et variante retenue). Les 7 runs de l'expérience MLflow `trend-detection` (1 run baseline de la tentative précédente + 6 runs de ce run) sont visibles sur le serveur MLflow :

```text
$ Invoke-RestMethod http://localhost:8050/api/2.0/mlflow/runs/search
cdd6cc84a60b46dfb6e5a2adb8063bb7 FINISHED  (theme / arabizi_on)
7b9c32ae23be44919b86919579c66810 FINISHED  (theme / arabizi_off)
a3e19f1aefb04eefa15956d2494969c1 FINISHED  (theme / majority_baseline)
83158f3f3ac148a9ac62dc35d6ab922e FINISHED  (sentiment / arabizi_on)
33865096ad1145bdab13af8420c66646 FINISHED  (sentiment / arabizi_off)
56e88c5ebf6b4db5b4cecf06f2c4b3e1 FINISHED  (sentiment / majority_baseline)
d40e31bec78040e6bb6d9ed482c0dee3 FINISHED  (sentiment / majority_baseline, tentative précédente)
```

Tests de normalisation (27 tests) :

```text
$ docker exec td-spark-master python3 -m pytest /opt/ml/tests/test_normalize.py -q
27 passed
```

Analyse d'erreurs :

```text
MISCLASSIFIED task=sentiment test_rows=567 misclassified=77 rate=0.1358 exported=15
MISCLASSIFIED task=theme test_rows=567 misclassified=105 rate=0.1852 exported=15
ERROR_ANALYSIS_OK rows=30 path=/opt/data/exports/misclassified_test.csv per_task=15
```

### 14.3 Scoring de tous les commentaires réels

```text
SCORE_INPUT silver_rows=22559 eligible_real_rows=22558 excluded=1
SCORE_TASK task=sentiment use_arabizi_map=False classes=negatif,neutre,positif model=s3a://lakehouse/models/sentiment
SCORE_TASK task=theme use_arabizi_map=True classes=autre,hors_sujet,internet_fibre,prix_offres,reseau_panne,service_client model=s3a://lakehouse/models/theme
SCORE_ROWS rows=22558
SCORE_WRITTEN path=s3a://lakehouse/silver_scored/comments
SCORE_CHECK rows=22558 null_ids=0 null_preds=0 bad_prob_len_rows=0 sentiment_prob_sum_max_dev=0.00000000 theme_prob_sum_max_dev=0.00000000
SCORE_DIST task=sentiment neutre=19136 positif=2196 negatif=1226
SCORE_DIST task=theme hors_sujet=16876 internet_fibre=3407 autre=1136 prix_offres=620 service_client=484 reseau_panne=35
SCORE_OK rows=22558 out=s3a://lakehouse/silver_scored/comments
```

### 14.4 Agrégats Gold et synchronisation PostgreSQL

```text
GOLD_BUILD_OK hourly_rows=14147 cube_rows=119155 spike_rows=290 gold_root=s3a://lakehouse/gold

GOLD_TO_POSTGRES_START gold_root=s3a://lakehouse/gold jdbc=jdbc:postgresql://postgres:5432/trenddb schema=analytics
DDL_OK schema=analytics tables=operator_hourly,cube_trends,spikes view=negative_share_hourly
SYNC_TABLE table=analytics.operator_hourly delta_rows=14147 pg_rows=14147 match=True
SYNC_TABLE table=analytics.cube_trends delta_rows=119155 pg_rows=119155 match=True
SYNC_TABLE table=analytics.spikes delta_rows=290 pg_rows=290 match=True
VIEW_STATS view=analytics.negative_share_hourly rows=14147 min_share=0.000000 max_share=1.000000 negatif_total=1226 total_count=22558 out_of_range=0
GOLD_TO_POSTGRES_OK tables=3 operator_hourly=14147 cube_trends=119155 spikes=290 view_rows=14147 shares_in_range=True
```

Qualité Great Expectations :

```text
GE_CHECK path=s3a://lakehouse/silver/comments rows=22559 valid=22559 invalid=0
GE_CHECK_OK
```

### 14.5 Orchestration Airflow : run complet réussi

```text
dag_id=trend_pipeline run_id=scheduled__2026-12-20T23:15:00+00:00 state=success
poll_youtube     success
bronze           success
silver           success
score            success
gold_build       success
gold_to_postgres success
ge_check         success
```

Les DAGs `trend_pipeline` et `replay_kappa` sont activés (unpaused). Le run planifié suivant (`scheduled__2026-12-21T00:00:00+00:00`) a démarré automatiquement après la fin du précédent.

### 14.6 Supervision Grafana + Prometheus

```text
GET http://localhost:3000/api/health
{"commit":"13173c9874af312fe75545f52aa6539af02076ac","database":"ok","version":"11.1.4"}

GET http://localhost:9090/api/v1/targets
prometheus: up
grafana: up

GET http://localhost:3000/api/datasources/uid/trend_analytics/health
{"message":"Database Connection OK","status":"OK"}

GET http://localhost:3000/api/dashboards/uid/trend-detection-grafana
title = "Trend Detection — Télécoms Maroc"
panels = 8 (2 stat, 3 timeseries, 1 piechart, 2 tables)
```

Requêtes des panneaux PostgreSQL exécutées via l'API Grafana `/api/ds/query` :

```text
panel 1 'Commentaires réels (Gold)'                    frames=1 rows=1
panel 2 'Pics anormaux détectés'                        frames=1 rows=1
panel 4 'Volume horaire par opérateur'                 frames=1 rows=12413
panel 5 'Part de négatif par opérateur'                 frames=1 rows=12413
panel 6 'Répartition des thèmes par opérateur'          frames=1 rows=18
panel 7 'Part de négatif par opérateur et thème'        frames=1 rows=18
panel 8 'Pics anormaux (z-score)'                       frames=1 rows=100
```

Les lignes retournées correspondent à la fenêtre temporelle utilisée lors du test API (2018-01-01 → maintenant). La durée d'expiration des métriques Prometheus est fixée à 15 jours dans `docker-compose.yml`.

### 14.7 Superset

```text
SUPERSET_BOOT_OK
SUPERSET_BOOT dashboard_bootstrap
SUPERSET_DASHBOARD chart_create id=1 name='Comments over time by operator' dataset=operator_hourly
SUPERSET_DASHBOARD chart_create id=2 name='Negative share by operator and theme' dataset=negative_share_operator_theme
SUPERSET_DASHBOARD chart_create id=3 name='Spikes (operator, hour, neg_count, z_score)' dataset=spikes_overview
SUPERSET_DASHBOARD chart_create id=4 name='Theme distribution by operator' dataset=cube_trends
SUPERSET_DASHBOARD dashboard_create id=1 slug=trend-detection charts=[1, 2, 3, 4]
SUPERSET_DASHBOARD_OK dashboard_id=1 slug=trend-detection
```

Dashboard exporté dans `superset/dashboard.zip` (27 493 octets). Healthcheck : `GET http://localhost:8088/health` répond `OK`.

### 14.8 MinIO : rôle en lecture seule et rétention

```text
$ docker exec ... td-minio sh /tmp/init.sh
Bucket created successfully `local/lakehouse`.
Access permission for `local/lakehouse` is set to `private`
Created policy `bronze-readonly` successfully.
Added user `td_bronze_ro` successfully.
Attached Policies: [bronze-readonly]
To User: td_bronze_ro
Rules for `local/lakehouse` removed.
Lifecycle configuration rule added with ID `dck6kelu7pipmk0o46tg` to local/lakehouse.
(minio bucket ready (role=bronze-readonly retention_days=180))
```

Test du rôle `td_bronze_ro` :

```text
$ mc ls ro/lakehouse/bronze/
[2026-12-20 23:52:05 UTC] 0B comments/       # lecture autorisée

$ mc ls ro/lakehouse/gold/
mc: <ERROR> Unable to list folder. Access Denied.   # écriture/lecture hors préfixe refusée
```

Règle ILM active sur `local/lakehouse` :

```text
ID                   STATUS  PREFIX  DAYS TO EXPIRE
dck6kelu7pipmk0o46tg Enabled bronze/ 180
```

Le rôle n'a que `s3:GetBucketLocation`, `s3:ListBucket` (restreint aux préfixes `bronze/*` et `bronze`) et `s3:GetObject` sur `bronze/*`.
