"""Text normalization shared by feature extraction and scoring.

Pure Python (no Spark dependency) so it is easy to unit-test.

Rules, applied in order:
1. strip URLs and @mentions (replaced by a space);
2. lowercase;
3. remove Arabic diacritics and tatweel;
4. unify alef forms (أ إ آ ٱ) to ا;
5. arabizi mapping on Latin tokens only (3->ع, 7->ح, 9->ق), controlled by
   ``use_arabizi_map``. Edge punctuation/symbols are kept aside while matching
   the token core, then re-attached unchanged;
6. collapse runs of repeated Unicode letters to a single letter (digits and
   emojis are not collapsed);
7. collapse whitespace to single spaces and trim.
"""
from __future__ import annotations

import re
import unicodedata

URL_RE = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
MENTION_RE = re.compile(r"@\S+")
ARABIC_DIACRITICS_RE = re.compile(r"[\u0610-\u061A\u064B-\u065F\u0670\u06D6-\u06ED]")
TATWEEL = "\u0640"
ALEF_TABLE = str.maketrans({"أ": "ا", "إ": "ا", "آ": "ا", "ٱ": "ا"})
ARABIZI_TABLE = str.maketrans({"3": "ع", "7": "ح", "9": "ق"})
LATIN_TOKEN_RE = re.compile(r"^[a-z0-9]+$")
HAS_LATIN_RE = re.compile(r"[a-z]")
REPEATED_LETTER_RE = re.compile(r"([^\W\d_])\1+")


def _map_arabizi_token(token: str) -> str:
    """Map 3/7/9 in a Latin alphanumeric token, keeping edge non-alnum chars."""
    start = 0
    end = len(token)
    while start < end and not token[start].isalnum():
        start += 1
    while end > start and not token[end - 1].isalnum():
        end -= 1
    prefix, core, suffix = token[:start], token[start:end], token[end:]
    if not core or not LATIN_TOKEN_RE.match(core) or not HAS_LATIN_RE.search(core):
        return token
    return prefix + core.translate(ARABIZI_TABLE) + suffix


def normalize(text: str, use_arabizi_map: bool = True) -> str:
    """Return the normalized form of ``text`` (emojis are kept)."""
    if not text:
        return ""
    value = URL_RE.sub(" ", text)
    value = MENTION_RE.sub(" ", value)
    value = value.lower()
    value = ARABIC_DIACRITICS_RE.sub("", value)
    value = value.replace(TATWEEL, "")
    value = value.translate(ALEF_TABLE)

    tokens = value.split()
    if use_arabizi_map:
        tokens = [_map_arabizi_token(token) for token in tokens]
    value = " ".join(tokens)

    value = REPEATED_LETTER_RE.sub(r"\1", value)
    return " ".join(value.split())
