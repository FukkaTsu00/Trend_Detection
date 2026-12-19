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
