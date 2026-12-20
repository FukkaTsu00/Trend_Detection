# Contrat de schéma — Détection des tendances

Ce document est la référence commune (ingestion / lakehouse / ML / dashboard).  
Source de vérité code : `ingestion/schemas.py` et `infra/postgres/init/01_schema.sql`.

## 1) Topics Kafka

| Topic | Clé | Producteurs | Consommateurs | Rétention | Notes |
|---|---|---|---|---|---|
| `comments.raw` | `comment_id` (string brut) | Debezium (CDC Postgres) + générateur synthétique | Spark Bronze | `retention.ms=-1`, `retention.bytes=419430400` (400 Mo **par partition**, soit ~2,4 Go au total), `compression.type=lz4`, 6 partitions | Topic unique (Kappa). Debezium route `dbserver.public.comments` -> `comments.raw` via `RegexRouter`. La clé est extraite via `ExtractField$Key` (`StringConverter`). |

**Clé canonique :** la clé Kafka est exactement la valeur `comment_id` (UTF-8 string), identique pour les messages CDC et synthétiques. Cela garantit le partitionnement stable et la déduplication downstream.

## 2) Table source PostgreSQL (`public.comments`)

| Colonne | Type | Null | Description |
|---|---|---:|---|
| `comment_id` | TEXT (PK) | non | ID YouTube (`Ug...`) ou UUID synthétique (`synth-...`) |
| `parent_id` | TEXT | oui | ID du commentaire parent (réponse) ; `NULL` si commentaire racine |
| `video_id` | TEXT | non | ID vidéo YouTube ou `synthetic-video-*` |
| `operator` | TEXT | non | `maroc_telecom` \| `inwi` \| `orange` \| `unknown` \| `unlabeled` (null/blank becomes `unlabeled` in Silver) |
| `author_hash` | TEXT | oui | SHA-256 salé de l'identifiant auteur plateforme. **Jamais d'ID/nom brut** |
| `content` | TEXT | non | Texte du commentaire (brut en Bronze ; PII nettoyées en Silver) |
| `published_at` | TIMESTAMPTZ | non | Date de publication originale (UTC ISO-8601) |
| `collected_at` | TIMESTAMPTZ | non | Date de collecte/ingestion (UTC ISO-8601) |
| `script` | TEXT | oui | Script détecté de façon déterministe : `arabic` \| `latin` \| `mixed` \| `none` (pas un label de langue) |
| `source` | TEXT | non | `youtube` \| `synthetic` |
| `is_synthetic` | BOOLEAN | non | `true` pour les données générées. **À exclure de l'évaluation ML** |
| `batch_id` | TEXT | oui | Identifiant de lot (backfill/générateur) |

Contraintes techniques : `REPLICA IDENTITY FULL` sur `comments` (CDC avant/après complet).

## 3) Événement canonique (`comments.raw`)

```json
{
  "comment_id": "Ugxy...",
  "parent_id": null,
  "video_id": "abc123",
  "operator": "inwi",
  "author_hash": "<sha256>",
  "content": "Connexion kat9ta3...",
  "published_at": "2026-05-10T18:22:11+00:00",
  "collected_at": "2026-05-10T18:30:00+00:00",
  "script": "latin",
  "source": "youtube",
  "is_synthetic": false,
  "batch_id": "backfill-20260510T183000Z-a1b2c3"
}
```

Notes :
- Les messages CDC Debezium contiennent aussi des métadonnées `__op`, `__source_ts_ms`, etc. (unwrap + add.fields).
- Les messages synthétiques sont émis directement au format canonique.

## 4) Schémas Lakehouse (Delta)

### Bronze (`s3a://lakehouse/bronze/comments`)
Brut, append-only. Aucune suppression métier.
- Colonnes métier canoniques (ci-dessus)
- `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `kafka_key`
- `ingestion_ts` (timestamp Spark)
- `raw_payload` (JSON brut)

### Silver (`s3a://lakehouse/silver/comments`)
Nettoyé, typé, dédupliqué (MERGE sur `comment_id`), PII scrub.
- Colonnes métier canoniques normalisées
- `content_clean` (PII masquées : emails/téléphones -> `[PII]`)
- `has_pii_removed` (boolean)
- `published_date`, `published_hour`
- `ingestion_ts`, `silver_processed_ts`

### Silver quarantine (`s3a://lakehouse/silver_quarantine/comments`)
Enregistrements invalides (schéma manquant, type invalide, règle qualité bloquante).
- `raw_payload`, `kafka_*`, `ingestion_ts`
- `reject_reason`, `reject_rule`, `rejected_ts`

### Erasure requests (`s3a://lakehouse/governance/erasure_requests`)
Demandes d'effacement RGPD (pilotées par hash auteur).
| Colonne | Type | Description |
|---|---|---|
| `author_hash` | STRING | Clé d'effacement (hash salé auteur) |
| `requested_at` | TIMESTAMP | Date de demande |
| `reason` | STRING | Motif / ticket |
| `status` | STRING | `requested` \| `applied` |

## 5) Définition latence

**Latence bout-en-bout (temps quasi réel)** = `silver_processed_ts` - `kafka_timestamp`  
(`kafka_timestamp` = timestamp du record Kafka ; `silver_processed_ts` = heure d'écriture Silver).  
Cible proposition : < 1 minute après ingestion.

## 6) Rejeu (Kappa) vs effacement (RGPD)

- **Rejeu** : on relit le topic Kafka (`comments.raw`, rétention longue) depuis un offset/checkpoint choisi, puis on reconstruit Bronze/Silver/Gold. Le rejeu peut réintroduire des données supprimées logiquement si l'effacement n'est pas réappliqué.
- **Effacement** : Kafka conserve le contenu brut (log immuable, nécessaire au rejeu Kappa). L'effacement RGPD est appliqué en **Bronze, Silver et Gold** par **anti-jointure** avec `erasure_requests` (clé `author_hash`) lors des traitements/rejeux, puis par `DELETE + VACUUM` sur les tables Delta. Le chemin de gouvernance est `s3a://lakehouse/governance/erasure_requests` (hors couches analytiques).
- **Limite assumée** : les identifiants auteurs ne sont jamais stockés en clair (hash salé) ; le contenu brut reste dans Kafka jusqu'à expiration de la rétention (400 Mo par partition ici). Le rapport doit l'énoncer explicitement : le rejeu Kappa réintroduirait les données effacées si la demande n'était pas réappliquée après reconstruction.
- **Conséquence technique** : les lectures en streaming Bronze → Silver et Silver → Gold utilisent `skipChangeCommits=true`, sinon un `DELETE` sur une table Delta source fait échouer le flux avec « deleted data detected ».
