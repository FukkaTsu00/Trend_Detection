"""Unit tests for ml.normalize.normalize."""
from __future__ import annotations

import pytest

from ml.normalize import normalize


@pytest.mark.parametrize(
    "text, expected",
    [
        # 1. lowercase
        ("BONJOUR WiFi", "bonjour wifi"),
        # 2. URLs stripped (https and www)
        ("regarde https://example.com/x?y=1 stp", "regarde stp"),
        ("voir www.maroc-telecom.ma maintenant", "voir maintenant"),
        # 3. @mentions stripped
        ("@ANIMONI2 ما كاين حتى مشكل", "ما كاين حتى مشكل"),
        # 4. mention + URL + punctuation together
        ("شكرا @user_1 https://youtu.be/abc !", "شكرا !"),
        # 5. Arabic diacritics removed (fatha, damma, kasra, shadda, sukun, tanwin)
        ("السَّلَامُ عَلَيْكُمْ", "السلام عليكم"),
        # 6. tatweel removed
        ("مرحـــبا بيك", "مرحبا بيك"),
        # 7. alef forms unified
        ("أحمد إسلام آمال ٱبن", "احمد اسلام امال ابن"),
        # 8. arabizi mapping on by default
        ("3lik 7it 9bel", "عlik حit قbel"),
        # 9. edge punctuation kept around mapped token
        ("(3lik), 7it!!!", "(عlik), حit!!!"),
        # 10. Arabic punctuation kept around mapped token
        ("9bel، 3afak.", "قbel، عafak."),
        # 11. edge emoji / marks kept around mapped token
        ("3lik❤️ 7it😂😂", "عlik❤️ حit😂😂"),
        # 12. only Latin tokens: pure numbers never mapped
        ("2026 115 379 95", "2026 115 379 95"),
        # 13. only Latin tokens: Arabic token containing a digit untouched
        ("انترنت3 4g", "انترنت3 4g"),
        # 14. inner hyphen means the token is not a pure Latin alnum token
        ("3lik-7it", "3lik-7it"),
        # 15. repeated Latin letters collapsed
        ("cooooolll bzzzzaf", "col bzaf"),
        # 16. repeated Arabic letters collapsed
        ("بتاااااتا", "بتاتا"),
        # 17. repeated digits not collapsed
        ("20000 115", "20000 115"),
        # 18. emojis kept verbatim (repeats not collapsed)
        ("❤️❤️ 😂🔥", "❤️❤️ 😂🔥"),
        # 19. whitespace collapsed and trimmed
        ("  سلام\t\n  عليكم  ", "سلام عليكم"),
        # 20. combined mention + arabizi + URL
        ("@user 3lik 7it 9bel!! https://x.co", "عlik حit قbel!!"),
    ],
)
def test_normalize(text: str, expected: str) -> None:
    assert normalize(text) == expected


@pytest.mark.parametrize(
    "text, expected",
    [
        ("3lik 7it 9bel", "3lik 7it 9bel"),
        ("(3lik), 7it!!!", "(3lik), 7it!!!"),
        ("hadchi 3adi", "hadchi 3adi"),
    ],
)
def test_normalize_without_arabizi_map(text: str, expected: str) -> None:
    assert normalize(text, use_arabizi_map=False) == expected


@pytest.mark.parametrize("text", ["", "   ", "\t\n"])
def test_normalize_empty_and_whitespace(text: str) -> None:
    assert normalize(text) == ""
