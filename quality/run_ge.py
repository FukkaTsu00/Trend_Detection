"""Great Expectations checkpoint on the Silver Delta table.

Prints the row counts and the failing rules. Exits non-zero when invalid rows
are found, so it can be used as an acceptance check.
"""
from __future__ import annotations

import os
import sys

try:
    from common import build_spark
except ImportError:  # host run / different mount layout
    sys.path.append("/opt/spark-apps")
    from common import build_spark

try:
    from silver_suite import validate_with_ge
except ImportError:
    from quality.silver_suite import validate_with_ge


def main() -> None:
    spark = build_spark("ge-silver-check")
    bucket = os.getenv("MINIO_BUCKET", "lakehouse")
    silver_path = os.getenv("SILVER_TABLE_PATH", f"s3a://{bucket}/silver/comments")
    sample = int(os.getenv("GE_SAMPLE_ROWS", "50000"))
    df = (spark.read.format("delta").load(silver_path)
          .select("comment_id", "video_id", "operator", "author_hash", "content",
                  "published_at", "collected_at", "script", "source", "is_synthetic")
          .limit(sample))
    pdf = df.toPandas()
    if "_row_id" in pdf.columns:
        pdf = pdf.set_index("_row_id")
    else:
        pdf.index.name = "_row_id"
    valid, invalid, reasons = validate_with_ge(pdf)
    print(f"GE_CHECK path={silver_path} rows={len(pdf)} valid={len(valid)} invalid={len(invalid)}")
    if reasons:
        print("GE_FAIL_RULES " + ", ".join(sorted({r.split(', ')[0] for r in reasons.values()})))
        sys.exit(1)
    print("GE_CHECK_OK")
    spark.stop()


if __name__ == "__main__":
    main()
