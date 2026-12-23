"""Chain 6's record of its own write instants, as the standing watch reads it.

The products and the categories are written by the Rust worker (`rust/crates/
ks-worker/src/landing/{products,categories}.rs`), the whole catalogue each
time; К2 step 5c deleted Python's writer. What it leaves behind every write is
read here: `core.pg_chain_invariants` judges the two tables by it four times a
day.

RETIRED IS TOLD FROM LOST BY ONE CLOCK (OD-15 (a))

Each write upserts every row with `mirrored_at = now()` and, in the same
transaction, stamps `meta.mirror_state.last_ok_at = now()`. One transaction,
one `now()`, so after a write:

- a row it carried has `mirrored_at = last_ok_at`, exactly;
- a row it did not carry has `mirrored_at < last_ok_at` — KeyCRM no longer
  serves it, and the writer never deletes, so it is RETIRED and still named;
- a row with `mirrored_at > last_ok_at` was written by something that is not a
  full write — round the chain.

"Lost" — a row the last full write carried that is gone — is told from
`last_rows`, which the writer counts after dropping a payload's repeated ids.

THE CHAIN KEEPS A RECORD OF ITS OWN INSTANTS

"Later than `last_ok_at`" is evidence only until the next full write: that
write moves `last_ok_at` past a row written round the chain, and a row KeyCRM
does not serve is not in its payload, so nothing re-stamps it. An hour later it
read as RETIRED, "not a defect" (the chain-6 review reproduced it).

So every write keeps, in the same transaction, a record of the instants the
chain has written at: the row `writes:<table>` in `meta.chain_watermarks`
(`record_key`), JSON `{"stamps": [...], "previous": ...}` in whole
microseconds since the epoch (`STAMP_SQL`). `stamps` is the write's `now()`
plus every earlier stamp a row still carries, so the record is bounded by the
number of distinct `mirrored_at` values in the table, never by the number of
writes. `previous` is `last_ok_at` as the write found it — the full write
before it — which is what the short-write check measures against.

From the latch on, "the chain wrote this row" is `mirrored_at` being one of the
recorded stamps: any other instant at or after it was written round the chain,
CRITICAL for as long as the row keeps it, however many full writes pass. It
clears when KeyCRM serves the row again, or when a human deletes or restores it.
What it cannot see: a write that leaves `mirrored_at` alone, or copies an
instant the chain did write.

The worker reaches the record through two functions of revision 0044 and no
other way (`meta.k2_catalogue_record_open`/`_close`), and refuses to write over
one it cannot read (`WriteRecordUnreadable`).
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import FrozenSet, Optional

# A share of the previous full write's rows that the LAST write left out,
# above which it is not KeyCRM retiring goods: it is a catalogue that arrived
# short — `paginate` stops on the first short page, so an API hiccup hands the
# sync a silently truncated list (WARN `chain_catalogue_short_write`). One
# write against the one before, never everything ever retired against the
# table: the writer never deletes, so that share only rises, and once past
# this it warned after every complete write (the chain-6 review). Reasoned,
# not measured: KeyCRM retires a product or two between two hourly writes.
RETIRED_WARN_PCT = 5.0
# And at least this many rows: the category tree is ~28 rows, where two
# categories KeyCRM retired in one week are 7% and ordinary. A truncated page
# of the products is 50.
RETIRED_WARN_MIN_ROWS = 10

# The record's key lives beside the owner rows in `meta.chain_watermarks`;
# nothing reads that table except by an exact key or the `owner:` prefix, so a
# third family of keys is seen by nobody but the watch.
RECORD_PREFIX = "writes:"

# A row's `mirrored_at` as the record keeps it: whole microseconds since the
# epoch. `extract(epoch …)` is exact to the microsecond from PostgreSQL 14 on.
STAMP_SQL = "(extract(epoch FROM mirrored_at) * 1000000)::bigint"


class WriteRecordUnreadable(ValueError):
    """`writes:<table>` holds something `parse_record` cannot read. The watch is
    blind, and says so: it may not guess which instants were the chain's."""


@dataclass(frozen=True)
class WriteRecord:
    """The record of one table's chain writes (module docstring).

    `stamps` — the instants, in microseconds since the epoch, of every chain
    write some row still carries; `previous` — `last_ok_at` as the last write
    found it, None when no full write had stamped the table before it."""
    stamps: FrozenSet[int] = frozenset()
    previous: Optional[int] = None


def record_key(table: str) -> str:
    return f"{RECORD_PREFIX}{table}"


def parse_record(value: str) -> WriteRecord:
    """The record as stored. Raises `WriteRecordUnreadable` on anything but
    `{"stamps": [int, ...], "previous": int | null}` — a bool is not an int."""
    def whole(x) -> bool:
        return isinstance(x, int) and not isinstance(x, bool)

    try:
        doc = json.loads(value)
    except (TypeError, ValueError) as exc:
        raise WriteRecordUnreadable(f"not JSON ({type(exc).__name__})") from None
    if not isinstance(doc, dict):
        raise WriteRecordUnreadable("not an object")
    stamps, previous = doc.get("stamps"), doc.get("previous")
    if not isinstance(stamps, list) or not all(whole(s) for s in stamps):
        raise WriteRecordUnreadable("'stamps' is not a list of integers")
    if previous is not None and not whole(previous):
        raise WriteRecordUnreadable("'previous' is not an integer")
    return WriteRecord(stamps=frozenset(stamps), previous=previous)
