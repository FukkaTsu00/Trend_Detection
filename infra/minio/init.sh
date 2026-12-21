#!/bin/sh
set -eu

mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb -p "local/$MINIO_BUCKET" || true
mc anonymous set none "local/$MINIO_BUCKET" || true

# Least-privilege role: read-only on the Bronze prefix (raw PII-scrubbed feed).
cat > /tmp/bronze-readonly.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation"],
      "Resource": ["arn:aws:s3:::$MINIO_BUCKET"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::$MINIO_BUCKET"],
      "Condition": {
        "StringLike": {"s3:prefix": ["bronze/*", "bronze"]}
      }
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::$MINIO_BUCKET/bronze/*"]
    }
  ]
}
EOF
mc admin policy create local bronze-readonly /tmp/bronze-readonly.json || true

if [ -n "${MINIO_BRONZE_RO_USER:-}" ] && [ -n "${MINIO_BRONZE_RO_PASSWORD:-}" ]; then
  mc admin user add local "$MINIO_BRONZE_RO_USER" "$MINIO_BRONZE_RO_PASSWORD" || true
  mc admin policy attach local bronze-readonly --user "$MINIO_BRONZE_RO_USER" || true
fi

# Retention: expire raw Bronze objects after BRONZE_RETENTION_DAYS.
# Silver/Gold keep the curated aggregates; adjust in .env for production.
# --all --force keeps the init idempotent on repeated `docker compose up`.
mc ilm rule rm "local/$MINIO_BUCKET" --all --force || true
mc ilm rule add "local/$MINIO_BUCKET" \
  --prefix "bronze/" \
  --expire-days "${BRONZE_RETENTION_DAYS:-180}" || true

echo "minio bucket ready (role=bronze-readonly retention_days=${BRONZE_RETENTION_DAYS:-180})"
