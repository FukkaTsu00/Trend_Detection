"""Great Expectations suite for Silver micro-batches.

Runs on the driver with Pandas (GE 0.18.19) and uses `unexpected_index_list`
so failing rows can be routed to silver_quarantine. Row rules are the source
of truth; GE is the documented validation layer that enforces them.
"""
from __future__ import annotations

from typing import Dict, List, Tuple

import pandas as pd
from great_expectations.dataset import PandasDataset

OPERATORS = ["maroc_telecom", "inwi", "orange", "unknown", "unlabeled"]
SOURCES = ["youtube", "synthetic"]
SCRIPTS = ["arabic", "latin", "mixed", "none"]


def validate_with_ge(pdf: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[int, str]]:
    """Return (valid, invalid, row_id -> reject_reason). Index must be `_row_id`."""
    if pdf.empty:
        return pdf, pdf, {}
    pdf = pdf.copy()
    # author_hash is nullable by contract; fill nulls so the regex rule only
    # rejects malformed non-null hashes.
    pdf["author_hash_check"] = pdf["author_hash"].fillna("0" * 64)
    # Micro-batch uses *_ts before renaming; final Silver uses typed columns.
    for base in ("published_at", "collected_at"):
        ts_col = f"{base}_ts"
        if base not in pdf.columns and ts_col in pdf.columns:
            pdf[base] = pdf[ts_col]
    ds = PandasDataset(pdf)
    checks: List[Tuple[str, object]] = [
        ("comment_id_missing", ds.expect_column_values_to_not_be_null("comment_id")),
        ("comment_id_blank", ds.expect_column_values_to_match_regex("comment_id", r"^\S+$")),
        ("video_id_missing", ds.expect_column_values_to_not_be_null("video_id")),
        ("operator_invalid", ds.expect_column_values_to_be_in_set("operator", OPERATORS)),
        ("source_invalid", ds.expect_column_values_to_be_in_set("source", SOURCES)),
        ("content_missing", ds.expect_column_values_to_not_be_null("content")),
        ("published_at_unparseable", ds.expect_column_values_to_not_be_null("published_at")),
        ("collected_at_unparseable", ds.expect_column_values_to_not_be_null("collected_at")),
        ("author_hash_invalid", ds.expect_column_values_to_match_regex("author_hash_check", r"^[0-9a-f]{64}$")),
        ("is_synthetic_missing", ds.expect_column_values_to_not_be_null("is_synthetic")),
        ("script_invalid", ds.expect_column_values_to_be_in_set("script", SCRIPTS)),
    ]
    reasons: Dict[int, List[str]] = {}
    for rule, result in checks:
        for idx in result.get("result", {}).get("unexpected_index_list", []):
            reasons.setdefault(int(idx), []).append(rule)
    invalid_mask = pdf.index.isin(list(reasons.keys()))
    valid = pdf.loc[~invalid_mask]
    invalid = pdf.loc[invalid_mask].copy()
    if not invalid.empty:
        invalid["reject_reason"] = [", ".join(reasons[int(i)]) for i in invalid.index]
        invalid["reject_rule"] = [reasons[int(i)][0] for i in invalid.index]
    return valid, invalid, {i: ", ".join(r) for i, r in reasons.items()}
