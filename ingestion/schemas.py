"""
Event contract shared by collector, generator, Kafka, and Spark jobs.

Keep this file as the single source of truth. If a field changes, update:
- infra/postgres/init/01_schema.sql
- spark/bronze_stream.py (raw normalization)
- docs/schema-contract.md
"""
from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Optional, Literal

OPERATORS = ("maroc_telecom", "inwi", "orange", "unknown", "unlabeled")
# Deterministic script detection (not a language label).
SCRIPTS = ("arabic", "latin", "mixed", "none")
SOURCES = ("youtube", "synthetic")

Operator = Literal["maroc_telecom", "inwi", "orange", "unknown", "unlabeled"]
Script = Literal["arabic", "latin", "mixed", "none"]
Source = Literal["youtube", "synthetic"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def detect_script(text: str) -> Script:
    """Deterministic script classifier based on Unicode blocks.
    - arabic: contains Arabic-script chars and no Latin letters
    - latin:  contains Latin letters and no Arabic-script chars
    - mixed:  contains both
    - none:   contains neither (emoji, digits, punctuation only)
    """
    has_arabic = False
    has_latin = False
    for ch in text or "":
        o = ord(ch)
        if (0x0600 <= o <= 0x06FF) or (0x0750 <= o <= 0x077F) or (0x08A0 <= o <= 0x08FF) or (0xFB50 <= o <= 0xFDFF) or (0xFE70 <= o <= 0xFEFF):
            has_arabic = True
        elif ("A" <= ch <= "Z") or ("a" <= ch <= "z") or (0x00C0 <= o <= 0x024F):
            has_latin = True
        if has_arabic and has_latin:
            return "mixed"
    if has_arabic:
        return "arabic"
    if has_latin:
        return "latin"
    return "none"


@dataclass
class CommentEvent:
    comment_id: str
    parent_id: Optional[str]
    video_id: str
    operator: Operator
    author_hash: Optional[str]          # salted SHA-256 hex; never raw author id
    content: str
    published_at: str                   # ISO-8601 UTC
    collected_at: str                   # ISO-8601 UTC
    script: Script                      # deterministic: arabic|latin|mixed|none
    source: Source
    is_synthetic: bool
    batch_id: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)

    def validate(self) -> None:
        if not self.comment_id or not isinstance(self.comment_id, str):
            raise ValueError("comment_id is required")
        if not self.video_id:
            raise ValueError("video_id is required")
        if self.operator not in OPERATORS:
            raise ValueError(f"invalid operator: {self.operator}")
        if self.script not in SCRIPTS:
            raise ValueError(f"invalid script: {self.script}")
        if self.source not in SOURCES:
            raise ValueError(f"invalid source: {self.source}")
        if not isinstance(self.is_synthetic, bool):
            raise ValueError("is_synthetic must be bool")
        if not self.content or not self.content.strip():
            raise ValueError("content is required")
        # basic ISO-8601 sanity
        datetime.fromisoformat(self.published_at.replace("Z", "+00:00"))
        datetime.fromisoformat(self.collected_at.replace("Z", "+00:00"))


# Columns that must never contain raw PII in Silver/Gold.
PII_SENSITIVE_COLUMNS = ("author_hash", "content")

# Regex patterns used in Silver/GE to detect residual PII (best-effort).
PII_PATTERNS = {
    "email": r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
    "phone_ma": r"(?:\+212|0)(?:[ \-]?\d){9}",
    "phone_generic": r"\+?\d[\d \-]{8,}\d",
}
