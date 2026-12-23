"""Chain 4: the gender verdicts Python writes, and the worker's answer read back.

The buyers, their contacts and each one's verdict beside them are written by
the Rust worker (`core.sync_service.land_buyers`, `rust/crates/ks-worker/src/
landing/buyers/`), which took the write over from this module; К2 step 5c
deleted Python's. Left here is the hourly derivation, `derive_gender_pg`
(`replicate_operational`, and `scripts/backfill_gender.py`): the buyers with
no verdict of the current rules — new rules, or a portion whose verdicts the
worker had to mark stale — decided by `core.gender.classify`, of which the
worker has a copy held to it (`tests/rust_gender_contract.py`).

A VERDICT LANDS ONLY BESIDE THE NAME IT WAS DECIDED FROM

A verdict is a fact about a buyer's NAME, so the writer of a name writes that
name's verdict, in the name's transaction. The derivation runs beside it, and
a derivation that read a buyer's old name and wrote after a rename committed
would store the old name's verdict at the current rules version, which nothing
would ever select again (the plan's critic, a11). So it takes a `FOR SHARE`
lock on the buyers it is about to decide, reads their names under it, and
drops a verdict whose name moved; and the statement joins `bronze.buyers` on
the name as well.

A person's decision is never overwritten (`override_by_human`), and a verdict
equal to the stored one is not rewritten, so `decided_at` keeps the moment the
answer last changed: the web process's UTC clock, passed in, never Postgres'
`now()`.

`derive_gender_pg` never raises. It latches the chain (`core/chain_latch.py`)
and claims its three owner rows like every chain writer, once it has something
to decide: an hourly run with nothing pending takes neither.
"""
from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from core import chain_latch

logger = logging.getLogger(__name__)

WRITE_ENV = "KS_WRITE_BUYERS"

# What this chain is called in `core.write_chains`, in the local latch marker
# and in the `/api/health` block. One spelling, so a marker written by one
# release is still read by the next.
CHAIN = "pg_buyers_write"

# The tables this chain writes. `core.write_chains` reads this, and through it
# the hourly shipper (`app.buyer_gender`), the buyers mirror and the daily
# comparisons (and the copy-back, until step 14's S14-04 deleted it). The two
# bronze tables are `pg_buyers.BUYER_UNIT`
# — what one writer writes in one transaction changes hands as one — and the
# gender rides with them because it is decided from their names.
CHAIN_TABLES: Tuple[str, ...] = (
    "bronze.buyers", "bronze.buyer_contacts", "app.buyer_gender")

# The one `sync_metadata` key that moves with it — what the buyers step stamps
# after a batch lands. The store's getter and setter route it through
# `core.write_chains.chain_for_sync_key` to `meta.chain_watermarks`.
CHAIN_SYNC_KEYS: Tuple[str, ...] = ("last_sync_buyers",)

# Not judged by `core.pg_chain_invariants`. The canary already pages
# `buyer_sync_stalled` at 90 minutes without a successful step, from the
# step's own state, and since this chain `buyer_sync_stalled_chain` at three
# hours; a second limit on the stamp the same step writes would say one stall
# twice under two names (chain 6a's reasoning, the plan critic's a10).
# `_freshness_check` still judges the key, at its own threshold.
CHAIN_WATERMARK_MAX_AGE_MIN: Optional[int] = None


# How many verdicts one derivation transaction carries: a full re-derivation is
# ~20 000 names, and one transaction holding a share lock on all of them would
# hold the buyers step for its whole length.
DERIVE_PORTION = 2000

# Per statement, inside every transaction here. Nothing on the client side
# cancels a statement in flight without leaving the connection in doubt
# (DN-05a: a bare `wait_for` over asyncpg waited 150 s past a 10 s bound), so
# the server is asked to give up instead.
STATEMENT_TIMEOUT = "30s"


# How long an acquire may wait. The pool sets none (`core.pg.get_pool`), and
# the buyers step runs inside the incremental tick, under the heavy-job lock.
ACQUIRE_TIMEOUT_S = 10


def _latch() -> str:
    """Take the local half of the latch before this process writes Postgres.

    Called with a connection already acquired, after `require_revision()` has
    passed — `pg_expenses_write._latch` has the reason: the latch is permanent,
    and a write that never reaches Postgres must not spend the rollback.
    """
    return chain_latch.latch(CHAIN, WRITE_ENV)


async def _pool():
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


async def _write_gender_rows(conn, verdicts: Sequence[Tuple[int, str, Any]],
                             decided_at: datetime) -> int:
    """Write one verdict per buyer; returns how many rows changed.

    Beside the name it was decided from, and only there: the JOIN on
    `full_name` drops a verdict whose buyer has since been renamed. Never over
    a human's decision, and never a rewrite of an equal verdict, so
    `decided_at` is the moment the answer last changed. In `buyer_id` order,
    like every buyer write, so two writers take their locks the same way round.
    Never deletes: a buyer's verdict outlives a sync that did not mention it.
    """
    from core.gender import RULES_VERSION

    if not verdicts:
        return 0
    ordered = sorted(verdicts, key=lambda v: v[0])
    status = await conn.execute(
        """
        INSERT INTO app.buyer_gender AS g
            (buyer_id, gender, method, confidence, decided_from,
             rules_version, decided_at)
        SELECT v.buyer_id, v.gender, v.method, v.confidence, v.decided_from,
               $7, $8
        FROM unnest($1::int[], $2::text[], $3::text[], $4::text[],
                    $5::text[], $6::text[])
             AS v(buyer_id, name, gender, method, confidence, decided_from)
        JOIN bronze.buyers b
          ON b.id = v.buyer_id AND b.full_name IS NOT DISTINCT FROM v.name
        ORDER BY v.buyer_id
        ON CONFLICT (buyer_id) DO UPDATE SET
            gender        = EXCLUDED.gender,
            method        = EXCLUDED.method,
            confidence    = EXCLUDED.confidence,
            decided_from  = EXCLUDED.decided_from,
            rules_version = EXCLUDED.rules_version,
            decided_at    = EXCLUDED.decided_at
        WHERE NOT g.override_by_human
          AND (g.gender, g.method, g.confidence, g.decided_from, g.rules_version)
              IS DISTINCT FROM
              (EXCLUDED.gender, EXCLUDED.method, EXCLUDED.confidence,
               EXCLUDED.decided_from, EXCLUDED.rules_version)
        """,
        [v[0] for v in ordered], [v[1] for v in ordered],
        [v[2].gender for v in ordered], [v[2].method for v in ordered],
        [v[2].confidence for v in ordered], [v[2].decided_from for v in ordered],
        RULES_VERSION, decided_at,
    )
    return int(status.rsplit(" ", 1)[-1])


# ─── What the Rust worker answers ────────────────────────────────────────────
#
# The buyers step hands KeyCRM's answers to the worker
# (`core.sync_service.land_buyers`), which answers how many it wrote, `buyers`,
# and the ids it skipped, `skipped`: each id as the payload gave it, so it may
# be a float, text, a boolean or null. Never under `refused`: that key is the
# hand-over's word for a batch nobody wrote.
LIVE_ANSWER_KEYS: Tuple[str, ...] = ("buyers", "skipped")


class LiveAnswerUnreadable(ValueError):
    """The worker wrote a batch and answered in a shape this build does not
    read. The batch is written; the step fails as a failed write fails it,
    holds its watermark, and the next selection asks only for what is still
    missing."""


def result_of_live_answer(answer: Mapping[str, Any]) -> Tuple[int, List[Any]]:
    """The worker's answer as `(written, skipped)`: how many buyers, and the
    ids it skipped. Raises `LiveAnswerUnreadable`."""
    missing = [key for key in LIVE_ANSWER_KEYS if key not in answer]
    if missing:
        raise LiveAnswerUnreadable(
            f"the worker's answer lacks {', '.join(missing)}: {answer!r}"[:500])
    written, skipped = answer["buyers"], answer["skipped"]
    if isinstance(written, bool) or not isinstance(written, int) or written < 0 \
            or not isinstance(skipped, list):
        raise LiveAnswerUnreadable(
            f"the worker's answer does not read as the writer's: {answer!r}"[:500])
    return written, list(skipped)


async def _pending(conn, rebuild_all: bool) -> List[Tuple[int, str]]:
    """The buyers that need a verdict — `gender_backfill`'s question, asked of
    Postgres. Read before the latch, so a run with nothing to decide takes
    nothing."""
    from core.gender_backfill import pending_sql
    from core.sql_dialect import POSTGRES, numbered

    sql, params = pending_sql(POSTGRES.buyers, POSTGRES.buyer_gender,
                              rebuild_all=rebuild_all)
    return [(r[0], r[1]) for r in await conn.fetch(numbered(sql), *params)]


async def _current_names(conn, ids: Sequence[int]) -> Dict[int, Any]:
    """The names of these buyers as they stand, share-locked until the caller's
    transaction ends: a rename now waits for the verdicts, or was already
    seen. In id order, like every other lock taken on these rows."""
    rows = await conn.fetch(
        "SELECT id, full_name FROM bronze.buyers WHERE id = ANY($1::int[]) "
        "ORDER BY id FOR SHARE", list(ids))
    return {r["id"]: r["full_name"] for r in rows}


async def derive_gender_pg(*, rebuild_all: bool = False) -> Dict[str, Any]:
    """Decide every buyer Postgres holds without a verdict of the current rules.
    Never raises — `derive_gender`'s contract and its result's shape.

    One connection for the whole run: the pending read before the latch, then
    a transaction per `DERIVE_PORTION` holding share locks on that portion's
    buyers. A full re-derivation (`rebuild_all`) holds one of the pool's five
    connections while it runs.
    """
    from core.gender import RULES_VERSION, classify

    out: Dict[str, Any] = {
        "pending": 0, "written": 0, "female": 0, "male": 0, "null": 0,
        "rules_version": RULES_VERSION, "error": None, "ms": 0,
    }
    started = time.monotonic()
    try:
        pool = await _pool()
        async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
            rows = await _pending(conn, rebuild_all)
            out["pending"] = len(rows)
            if not rows:
                return out
            verdicts = [(bid, name, classify(name)) for bid, name in rows]
            out["female"] = sum(1 for v in verdicts if v[2].gender == "f")
            out["male"] = sum(1 for v in verdicts if v[2].gender == "m")
            out["null"] = sum(1 for v in verdicts if v[2].gender is None)
            decided_at = _now_utc()
            stamp = _latch()
            for start in range(0, len(verdicts), DERIVE_PORTION):
                portion = verdicts[start:start + DERIVE_PORTION]
                async with conn.transaction():
                    await conn.execute(
                        f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
                    await chain_latch.claim(conn, CHAIN_TABLES, stamp)
                    names = await _current_names(conn, [v[0] for v in portion])
                    kept = [v for v in portion
                            if v[0] in names and names[v[0]] == v[1]]
                    out["written"] += await _write_gender_rows(conn, kept, decided_at)
                # Let the buyers step take its locks between portions.
                await asyncio.sleep(0)
        logger.info(
            "gender (postgres): %d written of %d pending (f=%d m=%d null=%d, "
            "rules v%d)", out["written"], out["pending"], out["female"],
            out["male"], out["null"], RULES_VERSION)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — returned, never raised
        out["error"] = f"{type(exc).__name__}: {exc}"
        out["error_class"] = type(exc).__name__
        logger.error("gender derivation failed (postgres): %s", out["error"],
                     exc_info=True)
    finally:
        out["ms"] = int((time.monotonic() - started) * 1000)
    return out
