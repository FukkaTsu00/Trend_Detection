# Fiche de contribution individuelle

**Projet :** Détection des tendances sur les réseaux sociaux — Télécoms au Maroc
**Cours :** Processus Décisionnel Big Data
**Date :** 21 décembre 2026

> Les pourcentages et la répartition ci-dessous sont indicatifs et doivent être confirmés par les trois membres avant remise. Chaque membre coche les tâches réalisées et signe la déclaration en bas de page.

## Équipe et répartition

| Membre | Périmètre principal | Contribution indicative |
|---|---|---:|
| **Alaaeddine Bakkar** | Ingestion, lakehouse, qualité, sécurité / RGPD, infrastructure | 34 % |
| **Mehdi Essakhi** | Couche ML / analytics : normalisation, entraînement, MLflow, scoring, Gold | 33 % |
| **Moad Erraji** | Orchestration, visualisation, supervision, documentation et restitution | 33 % |

## Détail des tâches

| Tâche / livrable | Alaaeddine | Mehdi | Moad |
|---|:---:|:---:|:---:|
| Collecteur YouTube (`ingestion/youtube_collector.py`) et corpus de vidéos | ☑ | | |
| CDC PostgreSQL → Kafka : Debezium, `render_connector`, `verify_cdc`, topic `comments.raw` | ☑ | | |
| Générateur synthétique et tests de débit | ☑ | | |
| Jobs Spark Bronze / Silver / Gold, rejeu Kappa (`spark/`) | ☑ | | |
| RGPD : pseudonymisation, `erasure_admin.py`, réapplication après rejeu | ☑ | | |
| Contrat de schéma, documentation d'architecture | ☑ | ☑ | ☑ |
| Great Expectations (`quality/`) et tests de normalisation | ☑ | ☑ | |
| MinIO : RBAC `bronze-readonly`, ILM 180 jours, secrets `.env` | ☑ | | |
| Normalisation, features, split (seed 42) | | ☑ | |
| Entraînement des modèles, variantes arabizi, évaluation et MLflow | | ☑ | |
| Analyse d'erreurs et scoring des commentaires réels | | ☑ | |
| Agrégats Gold (`gold_build.py`) et synchronisation PostgreSQL (`gold_to_postgres.py`) | | ☑ | |
| Orchestration Airflow (`trend_pipeline`, `replay_kappa`), déclenchement et suivi des runs | | | ☑ |
| Superset : datasets, dashboard « Trend Detection », export `dashboard.zip` | | | ☑ |
| Grafana + Prometheus : provisioning, 8 panneaux, métriques | | | ☑ |
| Serveur MLflow et supervision de la plateforme | | | ☑ |
| Rapport, diaporama de soutenance, preuves de validation | ☑ | ☑ | ☑ |

## Déclaration sur l'honneur

Nous certifions que la répartition des contributions décrite ci-dessus reflète notre travail respectif sur le projet et que chaque membre a contribué à la réalisation et à la compréhension de l'ensemble de la plateforme.

| Membre | Signature | Date |
|---|---|---|
| Alaaeddine Bakkar |  |  |
| Mehdi Essakhi |  |  |
| Moad Erraji |  |  |

*Fiche à ajuster si la répartition réelle diffère ; les pourcentages doivent totaliser 100 %.*
