# Détection des tendances sur les réseaux sociaux — Télécoms au Maroc

**Projet « Processus Décisionnel Big Data »**

**Équipe :** Alaaeddine Bakkar · Mehdi Essakhi · Moad Erraji

**Architecture :** Kappa + médaillon (Bronze / Silver / Gold) sur Delta Lake, déployée avec Docker Compose.

**Date :** 21 décembre 2026

---

## Résumé exécutif

Ce projet met en œuvre une plateforme Big Data de bout en bout pour surveiller l'image des trois opérateurs télécoms marocains (Maroc Telecom, inwi, Orange) à partir des commentaires YouTube. La plateforme collecte les commentaires en temps réel, les historise dans un lac de données Delta Lake sur MinIO, les nettoie et les enrichit (sentiment et thème) grâce à des modèles d'apprentissage automatique entraînés sur un corpus annoté manuellement, puis publie des agrégats analytiques dans PostgreSQL pour alimenter Apache Superset, Grafana et des alertes de pics anormaux.

L'architecture repose sur le modèle **Kappa** : Kafka (`comments.raw`) constitue la source de vérité événementielle et le rejeu complet du topic permet de reconstruire à l'identique les couches Bronze, Silver et Gold. Le stockage suit le modèle **médaillon** : Bronze conserve les événements bruts, Silver applique le nettoyage, la déduplication, le masquage des données personnelles et le filtre « données réelles uniquement », Gold produit les agrégats horaires, le cube multidimensionnel et la détection de pics par z-score.

Les principaux résultats obtenus sur la dernière exécution complète (21 décembre 2026) sont les suivants :

| Indicateur | Valeur réelle |
|---|---:|
| Commentaires dans PostgreSQL (source CDC) | 22 560 |
| Lignes Bronze (Delta, MinIO) | 22 560 |
| Lignes Silver valides (quarantaine : 0) | 22 559 |
| Commentaires réels scorés | 22 558 |
| Lignes annotées exploitables | 1 485 (61 vidéos) |
| Split train / validation / test | 767 / 151 / 567 lignes |
| Macro F1 test — sentiment (`arabizi_off`) | 0,5681 (accuracy 0,8642) |
| Macro F1 test — thème (`arabizi_on`) | 0,3959 (accuracy 0,8148) |
| Macro F1 slice humaine (n = 75) — sentiment / thème | 0,5529 / 0,4363 |
| Erreurs de sentiment / thème sur le test | 77 (13,58 %) / 105 (18,52 %) |
| `analytics.operator_hourly` | 14 147 lignes |
| `analytics.cube_trends` | 119 155 lignes |
| `analytics.spikes` (z ≥ 3) | 290 lignes |
| Vue `analytics.negative_share_hourly` | 14 147 lignes |
| Contrôle Great Expectations Silver | 22 559 valides, 0 invalide |
| Tests unitaires de normalisation | 27 réussis |
| Run Airflow `trend_pipeline` complet | 7 tâches en succès |
| Runs MLflow dans l'expérience `trend-detection` | 7 |

La chaîne complète est automatisée par Apache Airflow (`trend_pipeline`, toutes les 15 minutes) et restitue ses résultats dans Superset (tableau de bord « Trend Detection »), Grafana (8 panneaux), Prometheus (supervision des cibles) et MLflow (suivi des expériences). Un rôle MinIO en lecture seule limité au préfixe `bronze/` et une règle de cycle de vie de 180 jours complètent le dispositif de gouvernance.

---

## 1. Contexte et objectifs

### 1.1 Contexte métier

Les opérateurs télécoms marocains sont régulièrement évalués par les abonnés sur les réseaux sociaux : qualité de la couverture, pannes, prix des offres, service client, contenus internet/fibre. Ces signalements sont dispersés dans des milliers de commentaires YouTube et difficiles à exploiter manuellement. L'objectif est de transformer ce flux brut en indicateurs exploitables : évolution du volume de commentaires, tonalité (sentiment), thèmes évoqués, et détection automatique de pics anormaux de commentaires négatifs.

### 1.2 Objectifs techniques

1. Collecter des commentaires réels via l'API YouTube Data v3, les stocker dans PostgreSQL puis les propager dans Kafka via CDC (Debezium).
2. Pouvoir injecter un volume contrôlé d'événements synthétiques pour tester la montée en charge, tout en les excluant strictement de toute évaluation ML et des couches Silver/Gold.
3. Construire un lac de données fiable et rejouable (Bronze / Silver / Gold) sur Delta Lake et MinIO.
4. Mettre en place la qualité des données (Great Expectations) et la conformité RGPD (pseudonymisation, droit à l'effacement).
5. Entraîner et évaluer des modèles de classification de sentiment et de thème sur un corpus annoté, suivre les expériences dans MLflow et scorer tous les commentaires réels.
6. Publier les agrégats dans PostgreSQL et fournir des tableaux de bord (Superset, Grafana), des compteurs Prometheus et un serveur MLflow.
7. Orchestrer l'ensemble avec Airflow et documenter les preuves d'exécution.

### 1.3 Périmètre et rôles

Le dépôt couvre l'ingestion, le lakehouse, la qualité, la couche ML et la restitution. Les rôles indicatifs de l'équipe sont détaillés dans `docs/fiche_contribution.md`. Le projet est calibré pour une machine de démonstration de 16 Go de RAM ; les limites assumées (latence live, volume 10M, etc.) sont explicitées en section 12.

---

## 2. Architecture globale

### 2.1 Vue d'ensemble

```text
YouTube Data API v3
        │  (ingestion.youtube_collector)
        ▼
   PostgreSQL (trenddb, table comments)
        │  Debezium PostgreSQL Connector (CDC)
        ▼
   Kafka (topic comments.raw, 6 partitions, rétention longue)
        │  ▲
        │  └── ingestion.synthetic_generator (is_synthetic=true, volume de test)
        ▼
Spark Structured Streaming (Delta Lake / MinIO S3A)
   Bronze ──► Silver ──► (qualité GE + quarantaine)
                 │
                 ▼
        ml/score.py (modèles ML chargés depuis s3a://lakehouse/models)
                 ▼
        silver_scored/comments
                 ▼
        ml/gold_build.py ──► Delta Gold : operator_hourly, cube_trends, spikes
                 ▼
        ml/gold_to_postgres.py (JDBC) ──► PostgreSQL schéma analytics
                 ▼
   Superset (4 graphiques) · Grafana (8 panneaux) · Prometheus · alertes z-score
```

### 2.2 Choix d'architecture

- **Kappa** : Kafka est conservé sans expiration courte (`retention.ms=-1`, `retention.bytes=419430400` par partition, compression `lz4`). Le rejeu depuis `earliest` reconstruit Bronze puis Silver et Gold. Cela garantit la reproductibilité et permet de réappliquer les demandes d'effacement RGPD après reconstruction.
- **Médaillon** : chaque couche a une responsabilité unique. Bronze est un miroir brut sans filtrage métier ; Silver est la couche de confiance (nettoyée, dédupliquée, sans PII, sans synthétique) ; Gold est la couche analytique agrégée.
- **Delta Lake** : transactions ACID, time travel, `MERGE`/`DELETE`/`VACUUM`, et compatibilité Spark Structured Streaming. Les tables sont stockées dans MinIO (`s3a://lakehouse/...`).
- **PostgreSQL** : base opérationnelle source (collecte) et base analytique cible (`trenddb`, schéma `analytics`). Une base séparée `superset` héberge les métadonnées Superset.
- **Docker Compose à profils** : `core`, `spark`, `orchestration`, `viz`, `ui`. Chaque profil peut être démarré indépendamment pour maîtriser l'empreinte mémoire.

### 2.3 Services et ports

| Service | Profil | URL / port hôte | Rôle |
|---|---|---|---|
| Kafka | core | `localhost:9094` | Bus événementiel, topic `comments.raw` |
| Kafka Connect | core | http://localhost:8083 | Connecteur Debezium PostgreSQL |
| PostgreSQL | core | `localhost:5434` (base `trenddb`) | Source CDC + schéma `analytics` |
| MinIO API / Console | core | http://localhost:9000 / 9001 | Lac de données S3 compatible |
| Kafka UI | ui | http://localhost:8080 | Inspection des topics |
| Spark Master / Worker | spark | http://localhost:8081 | Traitement distribué, jobs batch et streaming |
| Airflow | orchestration | http://localhost:8082 | Orchestration `trend_pipeline`, `replay_kappa` |
| MLflow | orchestration | http://localhost:8050 | Suivi des expériences |
| Superset | viz | http://localhost:8088 | Tableaux de bord BI |
| Grafana | viz | http://localhost:3000 | Supervision et KPI métier |
| Prometheus | viz | http://localhost:9090 | Collecte de métriques, rétention 15 jours |

---

## 3. Ingestion des données

### 3.1 Collecte YouTube

Le collecteur `ingestion/youtube_collector.py` interroge l'API YouTube Data v3 en deux modes : `backfill` (collecte historique sur les vidéos curatées de `data/videos.csv` et `data/polling_videos.txt`) et `poll` (incrémental toutes les 15 minutes, plafonné à 20 vidéos les plus récemment actives par cycle pour maîtriser le quota, estimé à environ 1 900 unités par jour). Chaque commentaire est inséré dans PostgreSQL avec son identifiant, son contenu, son opérateur, sa vidéo, son horodatage et un indicateur `is_synthetic`. Les identifiants d'auteur ne sont jamais stockés en clair : un hash salé (`PII_HASH_SALT`) est calculé.

### 3.2 CDC Debezium

Le connecteur PostgreSQL est généré depuis `.env` par `scripts.render_connector` (les secrets ne sont jamais versionnés). Debezium publie chaque insertion, mise à jour et suppression de la table `comments` dans le topic Kafka `comments.raw`, avec une clé string correspondant à l'identifiant du commentaire. Le script `scripts.verify_cdc` valide le trajet insertion PostgreSQL → message Kafka. Le connecteur `pg-comments-connector` est `RUNNING` et a rejoué l'instantané complet du corpus (22 560 lignes) lors de la reconstruction.

### 3.3 Générateur synthétique

`ingestion/synthetic_generator.py` produit des commentaires réalistes marqués `is_synthetic=true` pour tester le débit et les pics. Il a démontré un débit de 1 000 événements/seconde sur 10 000 événements (989,42 événements/s mesurés), et le mode démo cible jusqu'à 1 000 000 d'événements à 500 événements/s. Les événements synthétiques sont exclus de Silver, Gold et de toute évaluation ML ; ils restent visibles dans Bronze, qui est un miroir brut du topic.

### 3.4 Configuration Kafka

Le topic `comments.raw` est créé explicitement (6 partitions, facteur de réplication 1) avec :

- `retention.ms=-1` : pas d'expiration par le temps, conservation pour le rejeu Kappa ;
- `retention.bytes=419430400` : plafond de 400 Mo par partition, soit environ 2,4 Go pour le topic ;
- `compression.type=lz4`.

Cette configuration est un compromis assumé : la conservation longue permet le rejeu, mais elle implique que le contenu brut des commentaires reste dans Kafka même après une demande d'effacement (voir section 6.4).

---

## 4. Lakehouse Delta : Bronze, Silver, Gold

### 4.1 Bronze

`spark/bronze_stream.py` lit Kafka avec Spark Structured Streaming en mode `availableNow` (une passe puis arrêt), en mode `replay` (offsets `earliest`) ou `live` (offsets `latest`). Il écrit la table Delta `s3a://lakehouse/bronze/comments` avec le schéma brut de l'événement (enveloppe Debezium, métadonnées Kafka, contenu, opérateur, vidéo, horodatage, `is_synthetic`). Bronze ne filtre ni les synthétiques ni les événements CDC (tombstones), ce qui explique un total de 22 560 lignes pour 22 558 commentaires distincts. Les checkpoints sont stockés sous `s3a://lakehouse/checkpoints/bronze_comments`.

### 4.2 Silver

`spark/silver_stream.py` lit Bronze en streaming, applique :

- le masquage des données personnelles et la suppression du contenu PII ;
- la déduplication par `comment_id` et la gestion des suppressions CDC (`cdc_deleted`) ;
- le filtre métier strict `is_synthetic == false` et l'exclusion des lignes techniques `cdc-%` ;
- la validation de schéma et de contraintes avant écriture dans `s3a://lakehouse/silver/comments` ;
- le routage des lignes invalides vers `s3a://lakehouse/silver_quarantine/comments` avec `reject_reason` et `reject_rule`.

Résultat de la dernière reconstruction : `SILVER_DONE rows=22559 quarantine=0`, avec une demande d'effacement appliquée (`erasures=1`).

### 4.3 `silver_scored` et Gold

Après le scoring ML (`ml/score.py`), `s3a://lakehouse/silver_scored/comments` contient pour chaque `comment_id` : `sentiment_pred`, `theme_pred`, `sentiment_probs` et `theme_probs`.

`ml/gold_build.py` reconstruit ensuite trois tables Delta Gold :

1. **`operator_hourly`** (14 147 lignes) : volume horaire par opérateur, nombre de vidéos distinctes, longueur moyenne, sentiment et thème majoritaires par opérateur-heure. Total `comment_count=22 558`, `synthetic_count=0`.
2. **`cube_trends`** (119 155 lignes) : cube multidimensionnel `(operator, theme, sentiment, hour)` avec `comment_count`. Les sous-totaux NULL sont remplacés par `'ALL'`, ce qui permet aux requêtes BI de filtrer les agrégats désirés. Le total général vaut 22 558.
3. **`spikes`** (290 lignes) : z-score glissant du nombre horaire de commentaires négatifs par opérateur. La série est complétée par des zéros sur une grille horaire complète ; la baseline est constituée des 24 heures précédentes (hors heure courante), avec écart-type d'échantillon ; une heure n'est évaluée que si la baseline comporte au moins 5 heures et un écart-type non nul ; les lignes dont `z_score >= 3.0` sont conservées. Sortie : `GOLD_BUILD_OK hourly_rows=14147 cube_rows=119155 spike_rows=290`.

### 4.4 Rejeu Kappa et reprise après incident

`spark/replay.py` supprime les tables dérivées et les checkpoints, relit Kafka depuis `earliest`, reconstruit Bronze, réapplique les demandes d'effacement RGPD, puis relance Silver et Gold. Le DAG `replay_kappa` automatise cette procédure (relecture, rescoring et reconstruction Gold). Lors de la remise en service, le lakehouse a été vidé puis rejoué depuis Kafka pour repartir sur un état propre et strictement réel.

---

## 5. Qualité des données et tests

### 5.1 Great Expectations

La suite `quality/silver_suite.py` valide la table Silver (colonnes obligatoires, identifiants non nuls et uniques, horodatages plausibles, cohérence des indicateurs). En cas d'échec, les lignes concernées sont routées en quarantaine. Le contrôle exécuté par Airflow (`ge_check`) produit :

```text
GE_CHECK path=s3a://lakehouse/silver/comments rows=22559 valid=22559 invalid=0
GE_CHECK_OK
```

### 5.2 Tests unitaires

La normalisation du texte (`ml/normalize.py`) est couverte par 27 tests unitaires exécutés avec pytest dans le conteneur Spark :

```text
$ docker exec td-spark-master python3 -m pytest /opt/ml/tests/test_normalize.py -q
27 passed
```

### 5.3 Qualité du corpus annoté

Le corpus `data/annotation_sample_v2_annotated.csv` contient 1 500 lignes annotées manuellement. Après suppression des lignes dont le sentiment ou le thème est vide ou `incertain`, 1 485 lignes restent exploitables. La distribution des étiquettes est déséquilibrée : le sentiment est majoritairement `neutre` (1 084 lignes sur 1 500 avant filtrage), le thème est majoritairement `hors_sujet` (907 lignes). Ce déséquilibre explique les écarts entre accuracy et macro F1 et justifie le suivi de la macro F1 comme métrique principale. Le drapeau `split_humain` (200 lignes) n'est jamais utilisé pour l'entraînement ou la sélection ; il sert uniquement à rapporter une métrique sur les lignes humaines présentes dans les vidéos de test.

---

## 6. Conformité RGPD et gouvernance

### 6.1 Pseudonymisation

Aucun identifiant d'auteur brut n'est stocké dans les couches analytiques : les auteurs sont représentés par un hash SHA-256 salé (`author_hash`). Les contenus sont nettoyés des données personnelles en Silver (mentions, URLs, etc.).

### 6.2 Droit à l'effacement

Les demandes d'effacement sont enregistrées dans Delta sous `s3a://lakehouse/governance/erasure_requests` avec la clé `author_hash`. Le job `spark/erasure_admin.py` applique un `DELETE` puis un `VACUUM` sur Bronze et Silver (et Gold lorsqu'il contient la clé), et réapplique automatiquement les demandes après un rejeu Kappa. Cette réapplication est indispensable : sans elle, le rejeu de Kafka réintroduirait les données effacées.

### 6.3 Limite assumée : rétention de Kafka

Kafka conserve le contenu brut jusqu'à expiration de la rétention (400 Mo par partition). Le droit à l'effacement est donc appliqué dans le lakehouse et dans les couches analytiques, mais pas par une réécriture du log Kafka. Cette limite doit être explicite dans toute présentation du dispositif.

### 6.4 Gouvernance MinIO

Le service `minio-init` applique désormais une politique de moindre privilège :

- policy `bronze-readonly` : `s3:GetBucketLocation`, `s3:ListBucket` restreint aux préfixes `bronze/*` et `bronze`, et `s3:GetObject` sur `bronze/*` uniquement ;
- utilisateur dédié `td_bronze_ro` (identifiants dans `.env`, non versionnés) ;
- règle de cycle de vie ILM : expiration des objets `bronze/` après 180 jours (`BRONZE_RETENTION_DAYS`), réinitialisée de façon idempotente à chaque démarrage.

Preuve d'application :

```text
$ mc ls ro/lakehouse/bronze/       -> comments/  (lecture autorisée)
$ mc ls ro/lakehouse/gold/         -> Access Denied.
```

Cette séparation permet de donner un accès d'audit en lecture seule aux données brutes sans exposer Silver, Gold, les modèles ou les checkpoints.

---

## 7. Couche d'apprentissage automatique

### 7.1 Chaîne de traitement

| Étape | Fichier | Rôle |
|---|---|---|
| Normalisation | `ml/normalize.py` | Nettoyage du texte : URLs, mentions, minuscules, diacritiques et tatweel arabes, unification des aléf, translittération arabizi (`3→ع`, `7→ح`, `9→ق`), réduction des répétitions, espaces. |
| Features | `ml/features.py` | Espacement des caractères, tokenisation, bigrammes de mots, n-grammes de caractères 2–5, `HashingTF(2^18)` et `IDF(minDocFreq=2)` appris sur le train uniquement. |
| Split | `ml/split.py` | Split déterministe (seed 42) par `video_id`, stratifié par opérateur, 70/15/15 : 61 vidéos → 43 train / 9 validation / 9 test ; 767 / 151 / 567 lignes annotées. |
| Entraînement | `ml/train.py` | Régression logistique multinomiale (`maxIter=100`, `regParam=0.1`, `elasticNetParam=0`, sans pondération de classes), variantes `arabizi_off` et `arabizi_on` plus baseline majoritaire ; sélection par macro F1 de validation ; journalisation MLflow ; sauvegarde du meilleur modèle dans `s3a://lakehouse/models/<tâche>`. |
| Analyse d'erreurs | `ml/error_analysis.py` | Applique les modèles aux lignes de test et exporte les 15 erreurs de plus faible confiance par tâche dans `data/exports/misclassified_test.csv`. |
| Scoring | `ml/score.py` | Applique les modèles à tous les commentaires réels de Silver et écrit `silver_scored/comments`. |
| Agrégats Gold | `ml/gold_build.py` | Construit `operator_hourly`, `cube_trends` et `spikes` à partir de `silver_scored`. |

Aucune donnée synthétique n'est utilisée pour l'entraînement, la validation ou l'évaluation. Les lignes `split_humain` ne participent pas à l'apprentissage.

### 7.2 Suivi MLflow

MLflow est configuré avec le backend `file:///opt/mlruns` (partagé entre le conteneur Spark et le serveur MLflow) et l'expérience `trend-detection`. Chaque exécution enregistre 6 runs : baseline majoritaire, `arabizi_off` et `arabizi_on` pour chacune des deux tâches (sentiment et thème), avec paramètres, métriques par classe, matrices de confusion et rapports JSON en artefacts. L'API MLflow et l'interface web (port 8050) exposent 7 runs terminés (6 du dernier entraînement et 1 baseline d'une tentative antérieure).

### 7.3 Résultats

| Tâche | Variante retenue | Val macro F1 | Test macro F1 | Test accuracy | Slice humaine macro F1 (n=75) |
|---|---|---:|---:|---:|---:|
| Sentiment | `arabizi_off` | 0,6649 | 0,5681 | 0,8642 | 0,5529 |
| Sentiment | `arabizi_on` | 0,6407 | 0,5681 | 0,8642 | 0,5529 |
| Sentiment | baseline majoritaire | 0,2688 | 0,3011 | 0,8236 | 0,3043 |
| Thème | `arabizi_off` | 0,3622 | 0,3863 | 0,8095 | 0,3954 |
| Thème | `arabizi_on` | 0,3682 | 0,3959 | 0,8148 | 0,4363 |
| Thème | baseline majoritaire | 0,1116 | 0,1436 | 0,7566 | 0,1425 |

Pour le sentiment, la variante `arabizi_off` est retenue car sa macro F1 de validation (0,6649) est supérieure à celle de `arabizi_on` (0,6407), bien que les scores de test soient identiques. Pour le thème, `arabizi_on` améliore la macro F1 de validation et de test par rapport à `arabizi_off`.

Détail par classe (test, meilleur modèle) :

| Tâche | Classe | F1 | Support |
|---|---|---:|---:|
| Sentiment | `negatif` | 0,3750 | 23 |
| Sentiment | `neutre` | 0,9252 | 467 |
| Sentiment | `positif` | 0,4040 | 77 |
| Thème | `autre` | 0,3636 | 65 |
| Thème | `hors_sujet` | 0,9134 | 429 |
| Thème | `internet_fibre` | 0,4675 | 36 |
| Thème | `prix_offres` | 0,3810 | 17 |
| Thème | `reseau_panne` | 0,0000 | 8 |
| Thème | `service_client` | 0,2500 | 12 |

Les classes rares (`reseau_panne`, `service_client`, `prix_offres`) restent difficiles à prédire, ce qui tire la macro F1 vers le bas malgré une accuracy élevée portée par les classes majoritaires.

### 7.4 Analyse d'erreurs

Sur les 567 lignes de test :

```text
MISCLASSIFIED task=sentiment test_rows=567 misclassified=77 rate=0.1358 exported=15
MISCLASSIFIED task=theme test_rows=567 misclassified=105 rate=0.1852 exported=15
ERROR_ANALYSIS_OK rows=30 path=/opt/data/exports/misclassified_test.csv per_task=15
```

Le fichier `data/exports/misclassified_test.csv` contient les 15 erreurs les plus incertaines par tâche (30 lignes, colonnes `task, comment_id, video_id, operator, text, true, predicted, confidence`), utilisables pour guider l'amélioration des annotations ou des features.

### 7.5 Scoring des commentaires réels

```text
SCORE_INPUT silver_rows=22559 eligible_real_rows=22558 excluded=1
SCORE_CHECK rows=22558 null_ids=0 null_preds=0 bad_prob_len_rows=0
SCORE_DIST task=sentiment neutre=19136 positif=2196 negatif=1226
SCORE_DIST task=theme hors_sujet=16876 internet_fibre=3407 autre=1136 prix_offres=620 service_client=484 reseau_panne=35
SCORE_OK rows=22558 out=s3a://lakehouse/silver_scored/comments
```

La ligne exclue correspond à un enregistrement non éligible (événement d'effacement / identifiant technique). Les probabilités sont alignées sur l'ordre des classes sauvegardé dans les métadonnées du modèle ; les sommes de probabilités par ligne sont vérifiées (`max_dev = 0.00000000`).

---

## 8. Orchestration Airflow

Airflow 2.7.1 tourne dans un conteneur dédié (image locale `trend-airflow:2.7.1`), avec SQLite et `SequentialExecutor` (une tâche à la fois, adaptée à une machine de développement). Deux DAGs sont définis :

- **`trend_pipeline`** : planifié toutes les 15 minutes (`*/15 * * * *`), `catchup=False`, `max_active_runs=1`. Chaîne de tâches : `poll_youtube → bronze → silver → score → gold_build → gold_to_postgres → ge_check`.
- **`replay_kappa`** : sans planification, déclenché manuellement pour reconstruire le lakehouse depuis Kafka, réappliquer les effacements et rescorer.

Le dernier run complet s'est terminé en succès le 21 décembre 2026 à 00:18 UTC :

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

Les tâches Spark sont lancées dans `td-spark-master` via `docker exec` et exécutées sur le cluster Spark (`spark://spark-master:7077`). Les retries sont configurés à 1 avec un délai de 2 minutes. Un run planifié suivant démarre automatiquement à la fin du précédent.

---

## 9. Restitution et supervision

### 9.1 Apache Superset

Superset 3.1.3 expose un tableau de bord publié **« Trend Detection »** (`/superset/dashboard/trend-detection/`) construit sur la base PostgreSQL `trenddb` (schéma `analytics`, connexion `trend_analytics`) et quatre graphiques :

1. **Comments over time by operator** — volume de commentaires par mois et opérateur (`analytics.operator_hourly`).
2. **Negative share by operator and theme** — part de commentaires négatifs par opérateur et thème (`cube_trends`, sous-totaux `ALL` exclus).
3. **Spikes (operator, hour, neg_count, z_score)** — tableau des pics anormaux (`analytics.spikes`).
4. **Theme distribution by operator** — répartition des thèmes par opérateur (`cube_trends`).

Le bootstrap est idempotent : `superset_bootstrap.py` crée l'admin, la connexion, les datasets et la vue `negative_share_hourly` si nécessaire ; `superset_dashboard_bootstrap.py` crée les datasets virtuels, les graphiques et le tableau de bord. L'archive `superset/dashboard.zip` (27 493 octets) est versionnée pour l'import sur une autre instance.

### 9.2 Grafana + Prometheus

Grafana 11.1.4 est provisionné automatiquement à partir de `infra/grafana/provisioning/` :

- source **PostgreSQL** `trend_analytics` (UID `trend_analytics`, healthcheck `Database Connection OK`) ;
- source **Prometheus** (UID `prometheus`, `url http://prometheus:9090`) ;
- tableau de bord **« Trend Detection — Télécoms Maroc »** avec 8 panneaux : commentaires réels, nombre de pics, cibles Prometheus (`up`), volume horaire par opérateur, part de négatif par opérateur, répartition des thèmes par opérateur, part de négatif par opérateur et thème, tableau des pics (z-score).

Prometheus v2.53.2 scrape Prometheus et Grafana (`/metrics`) toutes les 15 secondes et conserve ses séries 15 jours. Les deux cibles sont `up` après démarrage. Les requêtes SQL des panneaux ont toutes été exécutées via l'API Grafana avec succès (résultats non vides).

### 9.3 MLflow

Le serveur MLflow (`td-mlflow`, port 8050) partage le volume `./mlruns` avec Spark. Il permet de consulter l'expérience `trend-detection`, les 7 runs, leurs paramètres, métriques et rapports d'évaluation. Le backend fichier est suffisant pour la démonstration ; pour un usage d'équipe, une base PostgreSQL dédiée serait préférable.

### 9.4 Alertes de pics anormaux

Les pics sont calculés par `ml/gold_build.py` (z-score glissant sur 24 heures, seuil 3,0, minimum 5 heures de baseline) et publiés dans `analytics.spikes`, puis visualisés dans Superset et Grafana. Dans le déploiement actuel, ce calcul est **batch** (déclenché par Airflow toutes les 15 minutes) : le mécanisme d'alerte n'a pas de preuve de latence inférieure à une minute. Cette limite est documentée et assumée ; une évolution temps réel consisterait à calculer le z-score en streaming (par exemple dans `spark/gold_stream.py`) et à pousser une alerte (webhook, e-mail) dès dépassement du seuil.

### 9.5 Kafka UI

Le profil `ui` fournit Kafka UI (port 8080) pour inspecter le topic `comments.raw`, les messages et les offsets. Il n'est pas requis pour le fonctionnement de la chaîne.

---

## 10. Sécurité, secrets et exploitation

- Tous les secrets (mots de passe PostgreSQL, MinIO, Airflow, Superset, Grafana, clé YouTube, sel de hachage) sont dans `.env`, ignoré par git. `.env.example` sert de modèle.
- Le connecteur Debezium est généré à partir de `.env` ; le fichier généré est ignoré.
- Les images sont épinglées (`apache/kafka:3.7.1`, `quay.io/debezium/connect:2.7.3.Final`, `postgres:16.4`, `apache/superset:3.1.3`, `grafana/grafana:11.1.4`, `prom/prometheus:v2.53.2`, etc.) pour la reproductibilité.
- L'image Spark personnalisée (`trend-spark:3.5.1-ge`) embarque les jars Delta, Kafka, Hadoop-AWS et PostgreSQL, ainsi que Great Expectations, MLflow et pytest. Le `Dockerfile` correspondant est dans `infra/spark/Dockerfile`.
- Docker Compose valide pour les quatre profils (`docker compose --profile core --profile spark --profile orchestration --profile viz config --quiet`).
- Les profils permettent de n'activer la partie visualisation ou MLflow que lorsque c'est nécessaire, afin de respecter l'enveloppe de 16 Go de RAM.

---

## 11. Validation et preuves d'exécution

Les preuves complètes et les sorties copiées sont consignées dans `docs/validation.md` (sections 1 à 14). Les principales commandes de validation sont :

```powershell
# Configuration Compose
docker compose --profile core --profile spark --profile orchestration --profile viz config --quiet

# Tests de normalisation
docker exec td-spark-master python3 -m pytest /opt/ml/tests/test_normalize.py -q

# Entraînement + MLflow + sauvegarde des modèles
docker exec -e PYTHONIOENCODING=utf-8 td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/train.py

# Analyse d'erreurs, scoring, Gold, synchronisation PostgreSQL
docker exec -e PYTHONIOENCODING=utf-8 td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/error_analysis.py
docker exec -e PYTHONIOENCODING=utf-8 td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/score.py
docker exec -e PYTHONIOENCODING=utf-8 td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/gold_build.py
docker exec -e PYTHONIOENCODING=utf-8 td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/ml/gold_to_postgres.py

# Qualité
docker exec td-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/quality/run_ge.py
```

Contrôles d'intégrité relevés :

| Contrôle | Résultat |
|---|---|
| Delta vs PostgreSQL `operator_hourly` | 14 147 = 14 147 |
| Delta vs PostgreSQL `cube_trends` | 119 155 = 119 155 |
| Delta vs PostgreSQL `spikes` | 290 = 290 |
| Part de négatif dans `negative_share_hourly` | bornes [0 ; 1], 0 hors bornes |
| Somme des commentaires Gold | 22 558 (aucun synthétique) |
| Probabilités ML par ligne | somme = 1 (écart max 0,00000000) |
| Quarantaine Silver | 0 |
| Great Expectations | 22 559 valides / 0 invalide |

---

## 12. Limites et écarts assumés

1. **Latence temps réel < 1 minute** : la preuve p50/p95 n'a pas été capturée proprement sur la machine de démonstration (un seul worker Spark, contrainte mémoire et disque). La chaîne Bronze/Silver/Gold fonctionne en streaming/replay, mais le rapport de latence live reste à produire dans de meilleures conditions. Le débit du générateur et le rejeu sont mesurés (rows/s).
2. **Alertes de pics** : calcul batch toutes les 15 minutes (z-score), pas d'alerte temps réel < 1 minute. Les pics sont exposés dans Superset et Grafana.
3. **Volume 10M événements** : non testé sur cette machine (disque et RAM insuffisants). La démonstration est plafonnée à 1M événements à 500 événements/s ; le générateur a prouvé 1 000 événements/s sur 10 000 événements.
4. **Filtre « hors sujet » en amont** : `hors_sujet` est une classe prédite du modèle de thème (16 876 commentaires prédits sur 22 558), pas un filtre d'ingestion. Les commentaires hors sujet restent donc présents dans Silver et Gold, avec leur étiquette.
5. **RGPD et Kafka** : le log Kafka n'est pas réécrit lors d'une demande d'effacement ; la demande est réappliquée au lakehouse après rejeu. Kafka conserve le brut jusqu'à la limite de rétention.
6. **Métriques ML** : les classes rares du thème (notamment `reseau_panne`) ne sont pas apprises correctement (F1 = 0), ce qui limite la macro F1. Le corpus annoté est déséquilibré et de taille modeste (1 485 lignes).
7. **MLflow** : backend fichier local (`file:///opt/mlruns`), partagé par volume ; convient à la démo, à migrer vers une base pour un usage multi-utilisateurs.
8. **OpenMetadata** : non déployé (catalogue de données hors périmètre de la démonstration) ; la gouvernance est assurée par MinIO (RBAC, ILM), Great Expectations et les preuves documentées.

---

## 13. Conclusion et perspectives

La plateforme livrée couvre la chaîne complète : ingestion réelle et volumétrique, bus Kafka avec CDC, lakehouse Delta sur MinIO, qualité et conformité RGPD, entraînement et évaluation de modèles avec MLflow, scoring de tous les commentaires réels, agrégats Gold publiés dans PostgreSQL, tableaux de bord Superset et Grafana, supervision Prometheus, orchestration Airflow et gouvernance MinIO. Le dernier run complet a validé les 7 tâches Airflow et l'ensemble des contrôles d'intégrité (Delta/PostgreSQL, qualité, probabilités).

Les perspectives prioritaires sont :

- calculer le z-score de pics en streaming et brancher une alerte temps réel (webhook/e-mail) pour tenir l'objectif de latence < 1 minute ;
- enrichir le corpus annoté, notamment les classes rares (pannes, service client, offres), et tester des modèles complémentaires (SVM, Naive Bayes) avec validation croisée et kappa de Cohen ;
- ajouter un filtre amont « hors sujet » si le besoin métier est de réduire le bruit avant stockage ;
- migrer MLflow vers un backend PostgreSQL et ajouter un catalogue de données (OpenMetadata) pour la découverte de schémas ;
- tester la montée en charge à 10M événements sur une infrastructure dédiée, avec mesure des percentiles de latence en mode live.

---

## Annexe A — Structure du dépôt

```text
infra/      # Postgres init, connecteur, images Airflow/Superset/Spark,
            # Grafana/Prometheus/MinIO
ingestion/  # collecteur YouTube, générateur synthétique, contrat
data/       # vidéos curatées, échantillon annoté, split vidéo
spark/      # jobs Bronze/Silver/Gold, replay Kappa, erasure_admin
ml/         # normalisation, features, split, entraînement, erreurs,
            # scoring, Gold
airflow/    # DAGs trend_pipeline et replay_kappa
quality/    # suites Great Expectations
superset/   # configuration, bootstraps, dashboard.zip
docs/       # contrat de schéma, validation, rapport, contribution
scripts/    # render_connector, verify_cdc
```

## Annexe B — Glossaire

| Terme | Définition |
|---|---|
| Kappa | Architecture où un journal d'événements rejouable (Kafka) est l'unique source de vérité ; le retraitement se fait par rejeu. |
| Médaillon | Organisation du lakehouse en couches Bronze (brut), Silver (nettoyé), Gold (agrégé). |
| CDC | Change Data Capture : capture des changements d'une base via son journal de transactions (Debezium). |
| Delta Lake | Format de table transactionnel au-dessus de fichiers Parquet, avec ACID, time travel et contraintes. |
| Macro F1 | Moyenne non pondérée des F1 par classe ; sensible aux classes rares, contrairement à l'accuracy. |
| Arabizi | Écriture de l'arabe en caractères latins et chiffres (3, 7, 9, etc.). |
| z-score | Écart entre une valeur et la moyenne de sa baseline, divisé par l'écart-type. |
| ILM | Information Lifecycle Management : règles d'expiration/transition d'objets MinIO. |
