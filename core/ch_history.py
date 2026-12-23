"""history.order_versions, ClickHouse's copy of the archive, as Python judges it.

Not a layer of the trunk and not a second bronze: `app.order_versions` in
Postgres remains the archive of record (it is where the RETURNING writes, in
the transaction that writes the order), and ClickHouse *inherits* it. The Rust
worker appends to it hourly (`rust/crates/ks-worker/src/ch_sync.rs`, since
2026-12-02): an **ids-diff**, everything Postgres holds and the copy lacks, so
a row lost below the copy's own high-water mark heals within the hour. Python's
own ship went with К1's last step; what stays here is the daily check of the
copy, read-only (`reconcile_ch_history`, 07:30, layer `mirror_landing`).

A heal is loud: the worker stamps `HEAL_ROW` in `meta.mirror_state`, and the
check files an INFO finding from it, because a repair the comparison never
sees would otherwise be measuring the already-repaired.

Append-only is a property of the engine here — plain MergeTree receives only
the worker's INSERTs — and of the source: revision 0010 pins by test that
nothing UPDATEs or DELETEs the Postgres side.

The database is `history` (`KS_CH_HISTORY_DB` to override, read by the worker
too).

The comparison is bucketed counts, `dq_mirror_landing`'s cheapest shape:
both sides are append-only, so below ClickHouse's own MAX(id) the sets must
match exactly — a count per 10,000-id bucket sees any loss, and there is no
update for it to miss (the fingerprint subtlety that haunts `bronze.orders`
does not exist for a table nothing rewrites). A short bucket the next hourly
diff will refill still files its finding first: the check runs on the state
it sees, and the heal leaves its own trace.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from core.ch_common import configured, execute as _execute
from core.data_quality import IntegrityIssue, Severity

# The last below-watermark heal, read by reconcile_ch_history and the alerts'
# machine note: a repair the daily check never gets to see must leave a trace
# in the findings, not only in the worker's log. Taken from HEAL_ROW by the
# daily comparison, and kept here for the note, which reads no database.
last_heal: Dict[str, Any] = {}

DB_ENV = "KS_CH_HISTORY_DB"
STATE_ROW = "clickhouse.order_versions"
# The heal's durable trace, in meta.mirror_state: `last_ok_at` is when,
# `last_rows` how many versions were re-shipped below the copy's watermark.
# The Rust worker, which ships the archive, stamps it.
HEAL_ROW = STATE_ROW + ".heal"


def table() -> str:
    db = os.getenv(DB_ENV, "history").strip() or "history"
    return f"{db}.order_versions"


async def _ch_max_id() -> int:
    """The copy's own high-water mark. A missing table is an honest WARN,
    not something a check should build."""
    text = await _execute(f"SELECT coalesce(max(id), 0) FROM {table()}")
    return int(text.strip() or 0)


def _refresh_heal(row) -> None:
    """Take the worker's trace into `last_heal` when it is newer than what this
    process knows: it reaches the finding below and the alerts' machine note
    (`data_quality.machine_attempts_note`)."""
    if row is None or row["last_ok_at"] is None:
        return
    at = row["last_ok_at"]
    if last_heal.get("at") is None or at > last_heal["at"]:
        last_heal.update(at=at, shipped=int(row["last_rows"] or 0))


# What only the comparison below re-examines. `ch_history_buckets` resolves
# when "a human repairs the archive copy" — and until the OD-08 review, the
# first run that could not read the copy announced it resolved instead:
# without KS_CH_URL this returns [], and on an outage `ch_history_unreachable`
# (WARN), neither of which is a CRITICAL, so `resolve_group` saw nothing
# still firing. `ch_silver.GOLD_WATCH_CONDITIONS` is the same hold for the
# night's comparison of Gold.
# `ch_history_stalled` (L2-02) is judged from the copy's MAX(id) too, so the
# same run that could not read the copy cannot announce it resolved.
HISTORY_WATCH_CONDITIONS: Tuple[str, ...] = ("ch_history_buckets", "ch_history_stalled")
HISTORY_UNREACHABLE = "ch_history_unreachable"

# How long the copy may go without a successful ship, or a version wait to be
# shipped, before the comparison says the copy has stopped (L2-02): the hourly
# cadence plus grace, the reconciliation's gate. CRITICAL past a day.
STALL_WARN_S = 3 * 3600
STALL_CRITICAL_S = 24 * 3600


def _stall(now: datetime, ceiling: int, unshipped, state) -> Optional[IntegrityIssue]:
    """`ch_history_stalled`, or None (L2-02).

    The buckets are compared below the copy's own MAX(id), so a copy that
    stopped receiving read as PASS for ever: stopped at 47 000 while Postgres
    held 52 448, the comparison filed nothing. Judged from Postgres' side of
    the ship: versions above the copy's ceiling captured more than
    `STALL_WARN_S` ago, or the archive's state row failing, or without a
    success for that long."""
    reasons: List[str] = []
    age = 0.0
    waiting = int(unshipped["n"] or 0) if unshipped is not None else 0
    oldest = unshipped["oldest"] if unshipped is not None else None
    if waiting and oldest is not None:
        waited = (now - oldest).total_seconds()
        if waited > STALL_WARN_S:
            reasons.append(f"{waiting} version(s) above the copy's MAX(id) {ceiling}, "
                           f"the oldest captured {waited / 3600:.1f} h ago")
            age = max(age, waited)
    last_ok = state["last_ok_at"] if state is not None else None
    failures = int(state["failures_since_ok"] or 0) if state is not None else 0
    if failures:
        reasons.append(f"meta.mirror_state '{STATE_ROW}' counts {failures} failed "
                       f"ship(s) since the last success")
    if last_ok is None:
        reasons.append(f"meta.mirror_state '{STATE_ROW}' records no successful ship")
    else:
        since = (now - last_ok).total_seconds()
        if since > STALL_WARN_S:
            reasons.append(f"the last successful ship was {since / 3600:.1f} h ago")
            age = max(age, since)
    if not reasons:
        return None
    description = ("the archive copy has stopped receiving: " + "; ".join(reasons)
                   + ". The comparison below its MAX(id) cannot see what never "
                   "arrived; ks-rust-worker ships it hourly, and its error is in "
                   "meta.mirror_state")
    if age > STALL_CRITICAL_S:
        return IntegrityIssue(
            check_name="ch_history_stalled", table_name=table(),
            severity=Severity.CRITICAL, count=max(waiting, 1), description=description)
    return IntegrityIssue(
        check_name="ch_history_stalled", table_name=table(),
        severity=Severity.WARN, count=max(waiting, 1), description=description)


def history_unverified_conditions(
    issues: Sequence[IntegrityIssue], *, compared: bool,
) -> List[str]:
    """The archive conditions a `dq_mirror_landing` run could not re-examine
    — `_resolve_dq_layer`'s `unverified`. Held when the comparison raised or
    was never reached (`compared` False), stood down without KS_CH_URL, or
    could not read the copy. Only a run that counted both sides' buckets may
    announce `ch_history_buckets` resolved."""
    if (not compared or not configured()
            or any(i.check_name == HISTORY_UNREACHABLE for i in issues)):
        return list(HISTORY_WATCH_CONDITIONS)
    return []


async def reconcile_ch_history(*, max_samples: int = 10) -> List[IntegrityIssue]:
    """Bucketed counts below ClickHouse's own high-water mark, tolerance zero."""
    from core.pg import get_pool

    if not configured():
        return []
    try:
        ceiling = await _ch_max_id()
        ch_text = await _execute(
            f"SELECT intDiv(id, 10000) AS b, count() FROM {table()} "
            f"WHERE id <= {ceiling} GROUP BY b FORMAT TabSeparated"
        )
    except Exception as e:
        return [IntegrityIssue(
            check_name="ch_history_unreachable",
            table_name=table(), severity=Severity.WARN, count=1,
            description=f"could not read the archive copy: {type(e).__name__}: {e}",
        )]

    ch_buckets: Dict[int, int] = {}
    for line in ch_text.split("\n"):
        if line:
            b, n = line.split("\t")
            ch_buckets[int(b)] = int(n)

    pool = await get_pool()
    async with pool.acquire() as conn:
        records = await conn.fetch(
            "SELECT id / 10000 AS b, COUNT(*) FROM app.order_versions "
            "WHERE id <= $1 GROUP BY 1",
            ceiling,
        )
        unshipped = await conn.fetchrow(
            "SELECT count(*) AS n, min(captured_at) AS oldest "
            "FROM app.order_versions WHERE id > $1",
            ceiling,
        )
        state = await conn.fetchrow(
            "SELECT last_ok_at, failures_since_ok FROM meta.mirror_state "
            "WHERE table_name = $1",
            STATE_ROW,
        )
        heal = await conn.fetchrow(
            "SELECT last_ok_at, last_rows FROM meta.mirror_state WHERE table_name = $1",
            HEAL_ROW,
        )
    _refresh_heal(heal)
    pg_buckets = {int(r[0]): int(r[1]) for r in records}

    issues: List[IntegrityIssue] = []
    now = datetime.now(timezone.utc)
    stalled = _stall(now, ceiling, unshipped, state)
    if stalled is not None:
        issues.append(stalled)
    if last_heal and (now - last_heal["at"]).total_seconds() < 24 * 3600:
        issues.append(IntegrityIssue(
            check_name="ch_history_selfhealed",
            table_name=table(), severity=Severity.INFO,
            count=int(last_heal["shipped"]),
            description=(
                f"the hourly ids-diff re-shipped {last_heal['shipped']} "
                f"version(s) below the copy's watermark at "
                f"{last_heal['at'].isoformat()} — loss this comparison would "
                f"otherwise never have seen. Once is housekeeping; daily is "
                f"a leak wearing a bandage."
            ),
        ))

    bad = sorted(
        b for b in set(ch_buckets) | set(pg_buckets)
        if ch_buckets.get(b, 0) != pg_buckets.get(b, 0)
    )
    if not bad:
        return issues
    issues.append(IntegrityIssue(
        check_name="ch_history_buckets",
        table_name=table(), severity=Severity.CRITICAL,
        count=len(bad),
        sample_ids=tuple(bad[:max_samples]),
        description=(
            f"{len(bad)} id-bucket(s) below the archive copy's own MAX(id) "
            f"disagree on row count. Both sides are append-only, so below the "
            f"watermark the sets must match exactly — a short bucket is loss, "
            f"a long one is a writer that is not the Rust worker"
        ),
    ))
    return issues
