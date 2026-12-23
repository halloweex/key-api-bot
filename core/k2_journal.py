"""The journal between Python's К2 steps and the Rust worker.

`core/k2_executor.py` hands every batch of a landing over through it, and the
worker answers in it: a row of `meta.k2_journal` a batch, and each payload's
JSON text once in `meta.k2_payloads`, by its sha256. The minute's window hands
over the trailing 24 hours of orders on every tick, almost none of them
changed, so a payload is stored once however many batches name it (revision
0041).

THE BOUND

`trim`, the job `k2_journal_trim`, every night (`core/scheduler.py`). What
stays, and what bounds it:

- a batch answered within the last day (`KEEP_ANSWERED_S`): what a day hands
  over, one an orders tick and a few an hour beside it, about two thousand;
- a batch the worker still owes an answer to, whatever its age: at most one a
  landing, because a step journals nothing while one waits;
- an answer that came after its step stopped waiting, until the landing's next
  step collects it (`k2_executor._collect`): at most one a landing, the same;
- a refusal: the newest `REFUSED_KEPT` of its landing, for whoever reads what
  was refused and why. By count, not by age: a landing that is stuck refuses
  one a tick, and one that refused once keeps it until fifty more follow.

A batch without an answer and without the mark that leaves it with the worker
is an older image's, for a batch carries the mark from the moment it is
written now: nobody will write it, and it goes after an hour
(`ORPHAN_AGE_S`). A payload goes with the last batch that
names it, so the bodies are those of the batches above: a day's distinct
versions of what KeyCRM served.

A night that did not trim is said by `core/k2_watch.py`.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, List, Sequence, Tuple

# The worker's command for each landing (revision 0041's CHECK).
LANDINGS = ("buyers", "categories", "expense-types", "managers", "offers", "orders",
            "products", "stocks")

JOURNAL = "meta.k2_journal"
PAYLOADS = "meta.k2_payloads"

# The marks `k2_executor` and the worker put into a row's `answer`: a refusal,
# a batch left with the worker, and one whose step stopped waiting.
REFUSED = "refused"
WAITS = "waits"
LEFT = "left"

KEEP_ANSWERED_S = 86_400.0
REFUSED_KEPT = 50
ORPHAN_AGE_S = 3_600.0

# A hand-over takes it shared while it reads which payloads are stored and
# writes the batch that names them; the trim takes it alone. Otherwise a
# payload read as stored could be deleted, unnamed, before the batch naming it
# commits, and the worker would refuse the batch for want of it.
PAYLOADS_LOCK_KEY = 0x6B73_0000_0000_0A02
_SHARE = "SELECT pg_advisory_xact_lock_shared($1)"
_ALONE = "SELECT pg_advisory_xact_lock($1)"


def encode(payloads: Sequence[Any]) -> Tuple[List[bytes], Dict[bytes, str]]:
    """Each payload's JSON text and its sha256, in the batch's order.

    ASCII: a lone surrogate KeyCRM's JSON can carry is escaped rather than
    refused by the UTF-8 the database stores (the worker refuses it either
    way, as the harness names). NaN is written as `NaN`, which the worker
    refuses as the harness names too."""
    hashes: List[bytes] = []
    bodies: Dict[bytes, str] = {}
    for payload in payloads:
        body = json.dumps(payload)
        digest = hashlib.sha256(body.encode("utf-8")).digest()
        hashes.append(digest)
        bodies.setdefault(digest, body)
    return hashes, bodies


_KNOWN = f"SELECT sha256 FROM {PAYLOADS} WHERE sha256 = ANY($1::bytea[])"
_STORE = (f"INSERT INTO {PAYLOADS} (sha256, body) VALUES ($1, $2) "
          "ON CONFLICT (sha256) DO NOTHING")

_TRIM_BATCHES = f"""
WITH refused AS (
    SELECT id, row_number() OVER (PARTITION BY landing ORDER BY id DESC) AS nth
      FROM {JOURNAL} WHERE answer ? '{REFUSED}'
), gone AS (
    DELETE FROM {JOURNAL} AS batch
     WHERE (replayed_at < now() - make_interval(secs => $1)
            AND NOT COALESCE(answer ? '{LEFT}', false)
            AND NOT EXISTS (SELECT 1 FROM refused
                             WHERE refused.id = batch.id AND refused.nth <= $2))
        OR (replayed_at IS NULL
            AND NOT COALESCE(answer ? '{WAITS}', false)
            AND journalled_at < now() - make_interval(secs => $3))
    RETURNING 1)
SELECT count(*) FROM gone
"""
_TRIM_PAYLOADS = f"""
WITH named AS (
    SELECT DISTINCT unnest(payloads) AS sha256 FROM {JOURNAL}
), gone AS (
    DELETE FROM {PAYLOADS} AS payload
     WHERE NOT EXISTS (SELECT 1 FROM named WHERE named.sha256 = payload.sha256)
    RETURNING 1)
SELECT count(*) FROM gone
"""


async def trim(conn: Any) -> Dict[str, int]:
    """The bound above, in one transaction of its own on `conn`: how many
    batches and payloads went."""
    async with conn.transaction():
        await conn.execute(_ALONE, PAYLOADS_LOCK_KEY)
        batches = await conn.fetchval(_TRIM_BATCHES, KEEP_ANSWERED_S, REFUSED_KEPT,
                                      ORPHAN_AGE_S)
        payloads = await conn.fetchval(_TRIM_PAYLOADS)
    return {"batches": int(batches), "payloads": int(payloads)}


async def run_trim() -> Dict[str, int]:
    """The nightly job. Raises what Postgres raises: a night that did not trim
    is a failed run in the job's history."""
    from core.pg import get_pool

    pool = await get_pool()
    async with pool.acquire() as conn:
        return await trim(conn)
