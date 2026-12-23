"""ClickHouse's TSV is read back with every escape it writes (L2-12).

ClickHouse's TabSeparated format escapes backspace, form feed and NUL as
`\\b`, `\\f` and `\\0`. `unescape` knew only `\\t`, `\\n`, `\\r` and `\\\\`, so
`PROMO\\bX\\fY` read back as `PROMObXfY`: a promocode or comment carrying one
came back from the round trip as another string, and the zero-tolerance
comparison blamed the copy. Python only reads now; the writer is the Rust
worker, held to the same escapes (`rust/contract/ch_sync.json`).
"""
from __future__ import annotations

import pytest

from core.ch_common import _UNESCAPES, unescape
from tests.helpers.ch_copy import CONTRACT


@pytest.mark.parametrize("escaped,raw", [
    ("PROMO\\bX\\fY", "PROMO\x08X\x0cY"),
    ("a\\0b", "a\x00b"),
    ("tab\\there", "tab\there"),
    ("line\\nbreak\\r", "line\nbreak\r"),
    ("back\\\\slash", "back\\slash"),
    ("back\\\\0slash", "back\\0slash"),
    ("\\\\b is not a backspace", "\\b is not a backspace"),
    ("", ""),
    ("Олена \\\\ кавычки ' \"", "Олена \\ кавычки ' \""),
])
def test_every_escape_is_read_back(escaped, raw):
    """Mutation: drop `b`, `f` or `0` from `_UNESCAPES` — 'PROMObXfY'."""
    assert unescape(escaped) == raw


def test_the_escapes_read_are_the_ones_the_worker_writes():
    """One set on both sides. Mutation: drop a pair from either."""
    assert {"\\" + letter: char for letter, char in _UNESCAPES.items()} == {
        escaped: char for char, escaped in CONTRACT["escapes"]}
