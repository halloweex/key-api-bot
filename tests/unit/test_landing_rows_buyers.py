"""A buyer's birthday, read twice by one grammar.

KeyCRM serves whatever somebody typed. The Rust worker reads it and stores an
unreadable one as NULL; the buyers step counts those by Python's own reading
(`core.landing_rows.birthday_is_unreadable`), which /api/health publishes. The
worker is held to the cases of `rust/contract/buyers.json`, and here so is
Python's copy: read apart, the count would name birthdays the worker stored,
or miss ones it dropped.

What the grammar protects is the reading itself: a birthday a person could
type becomes the date they meant, and one that cannot be a date becomes None,
which costs that birthday and nothing else. It was measured against DuckDB
1.5.5's own CAST when it was written (80 shapes, the parser's comment); the
literal cases state its answers.
"""
from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pytest

from core.landing_rows import _as_date, birthday_is_unreadable

CONTRACT = json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract"
                       / "buyers.json").read_text(encoding="utf-8"))["parse_cases"]
BIRTHDAYS = [case for case in CONTRACT
             if isinstance(case["payload"], dict) and "birthday" in case["payload"]]


class TestTheWorkersCases:
    @pytest.mark.parametrize("case", BIRTHDAYS, ids=[c["label"] for c in BIRTHDAYS])
    def test_a_birthday_reads_as_the_worker_reads_it(self, case):
        """Kills: a rule moved in Python's copy alone."""
        typed, worker = case["payload"]["birthday"], case["python"]
        if "error" in worker:
            # A year past C's int: the worker refuses the batch it comes in.
            with pytest.raises(OverflowError):
                birthday_is_unreadable(typed)
            return
        read = _as_date(typed)
        assert (read and read.isoformat()) == worker["row"]["birthday"]
        assert birthday_is_unreadable(typed) is worker["unreadable_birthday"]

    def test_the_contract_holds_birthdays_of_both_kinds(self):
        """Not vacuous: the file still carries read and unread ones."""
        unread = [c["python"].get("unreadable_birthday") for c in BIRTHDAYS]
        assert unread.count(True) >= 10 and unread.count(False) >= 10


class TestBirthdays:
    @pytest.mark.parametrize("text,expected", [
        # Read as the date a person meant.
        ("1990-1-5", date(1990, 1, 5)),          # the incident: one store refused it
        (" 1990-01-05 ", date(1990, 1, 5)),
        ("1990-01-05T10:00", date(1990, 1, 5)),  # a time after the day
        ("1990/01/05", date(1990, 1, 5)),        # another separator, used twice
        ("01990-01-05", date(1990, 1, 5)),       # zeros in front of the year
        ("epoch", date(1970, 1, 1)),
        ("\x001990-01-05", date(1990, 1, 5)),    # a leading NUL is skipped
        # Not a date Python, or Postgres through asyncpg, could hold.
        ("1990-01-05 (BC)", None),
        ("0000-01-01", None),                    # year 0
        ("12345-01-01", None),                   # past 9999
        # Not a date at all.
        ("05-01-1990", None),                    # day first never reads as year 5
        ("1990-01-051", None),                   # a digit after the day
        ("\u0661990-01-05", None),               # ASCII digits only
        ("\xa01990-01-05", None),                # a no-break space in front
    ])
    def test_a_birthday_reads_as_a_date_or_none(self, text, expected):
        assert _as_date(text) == expected
        assert birthday_is_unreadable(text) is (expected is None)

    def test_a_date_or_datetime_passes_through(self):
        assert _as_date(date(1990, 1, 5)) == date(1990, 1, 5)
        assert _as_date(datetime(1990, 1, 5, 23, 59)) == date(1990, 1, 5)
        assert _as_date(None) is None

    @pytest.mark.parametrize("text", ["", "0000-00-00", "1990-02-30", "05.01.1990"])
    def test_an_unreadable_one_is_none_not_an_exception(self, text):
        assert _as_date(text) is None
        assert birthday_is_unreadable(text)

    def test_no_birthday_is_not_an_unreadable_one(self):
        assert not birthday_is_unreadable(None)
        assert not birthday_is_unreadable("1990-01-05")
