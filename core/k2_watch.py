"""What became of the batches handed to the Rust worker, asked of the journal.

A step says its own batch: `core.k2_executor` raises an alert for one that has
waited over ten minutes and for one refused. It says so when that landing's
step next runs, and two landings run once a week (`categories` and
`expense-types`, the full sync's). A batch of theirs the worker never came back
to, or refused after its step stopped waiting, would be said a week later. The
К2 shadow's nightly judge asked for all of them; since revision 0051 the
integrity job does, four times a day (01, 07, 13 and 19 Kyiv), and the 09:00
digest carries it.

The same two conditions the executor raises, WARN: the alert goes out by
itself, this is the digest's line, and never a page (`is_watch_finding`).
Beside them, whether the journal's nightly trim happened
(`k2_journal.trim`): a journal nobody trims has no bound, and the job's own
history is read by nobody.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from core import k2_executor, k2_journal

logger = logging.getLogger(__name__)

WAITS = k2_executor.WAITS_CONDITION
REFUSED = k2_executor.REFUSED_CONDITION
UNTRIMMED = "k2_journal_untrimmed"
UNWATCHED = "k2_live_unwatched"
CONDITIONS = (WAITS, REFUSED, UNTRIMMED, UNWATCHED)

CLEARS: Dict[str, str] = {
    WAITS: "the worker answers every live batch inside ten minutes",
    REFUSED: "a day in which the worker refused no live batch",
    UNTRIMMED: "the job k2_journal_trim runs",
    UNWATCHED: "the integrity job reads meta.k2_journal",
}

HUMAN_NAMES: Dict[str, str] = {
    WAITS: "К2 batches waited over ten minutes for the Rust worker",
    REFUSED: "the Rust worker refused К2 batches nobody wrote",
    UNTRIMMED: "the К2 journal was not trimmed",
    UNWATCHED: "the К2 journal could not be read",
}

# The 09:00 digest reads the 07:00 run, so a run looks a day back.
REFUSED_WINDOW_S = 86_400.0
# A day kept, a night's trim, and one night missed: a deploy can land on it.
UNTRIMMED_AFTER_S = 3 * 86_400.0

_WAITING_SQL = (
    "SELECT landing, count(*) AS n, min(id) AS first, "
    "(extract(epoch FROM now() - min(journalled_at)) / 60)::bigint AS minutes "
    f"FROM {k2_journal.JOURNAL} WHERE replayed_at IS NULL AND answer ? '{k2_journal.WAITS}' "
    "AND journalled_at < now() - make_interval(secs => $1) GROUP BY landing ORDER BY landing")
_REFUSED_SQL = (
    f"SELECT landing, count(*) AS n, max(id) AS last FROM {k2_journal.JOURNAL} "
    f"WHERE answer ? '{k2_journal.REFUSED}' "
    "AND replayed_at > now() - make_interval(secs => $1) GROUP BY landing ORDER BY landing")
_UNTRIMMED_SQL = (
    f"SELECT count(*) FROM {k2_journal.JOURNAL} WHERE replayed_at IS NOT NULL "
    f"AND NOT answer ? '{k2_journal.REFUSED}' AND NOT answer ? '{k2_journal.LEFT}' "
    "AND replayed_at < now() - make_interval(secs => $1)")


@dataclass(frozen=True)
class Facts:
    # (landing, how many, the oldest's id, how many minutes it has waited)
    waiting: Tuple[Tuple[str, int, int, int], ...] = ()
    # (landing, how many in a day, the newest's id)
    refused: Tuple[Tuple[str, int, int], ...] = ()
    untrimmed: int = 0
    unread: Optional[str] = None


async def read_facts() -> Facts:
    """Never raises: a journal that cannot be read is its own finding."""
    try:
        from core.pg import get_pool

        pool = await get_pool()
        async with pool.acquire() as conn:
            waiting = await conn.fetch(_WAITING_SQL, k2_executor.WAITS_ALERT_S)
            refused = await conn.fetch(_REFUSED_SQL, REFUSED_WINDOW_S)
            untrimmed = await conn.fetchval(_UNTRIMMED_SQL, UNTRIMMED_AFTER_S)
        return Facts(waiting=tuple(tuple(r) for r in waiting),
                     refused=tuple(tuple(r) for r in refused), untrimmed=int(untrimmed))
    except Exception as exc:  # noqa: BLE001 — the integrity run carries other verdicts
        logger.warning("K2 watch: meta.k2_journal could not be read: %s", exc)
        return Facts(unread=f"{type(exc).__name__}: {exc}"[:300])


def judge(facts: Facts) -> List[Any]:
    """WARN findings for the digest, one a landing, or none."""
    from core.data_quality import IntegrityIssue, Severity

    def issue(name: str, part: str, count: int, description: str) -> Any:
        return IntegrityIssue(check_name=name, table_name=part, severity=Severity.WARN,
                              count=count, description=description)

    if facts.unread is not None:
        return [issue(UNWATCHED, k2_journal.JOURNAL, 1,
                      f"meta.k2_journal could not be read ({facts.unread}): whether a batch "
                      "waits or was refused is not judged")]
    found = [
        issue(WAITS, landing, count,
              f"{count} {landing} batch(es) wait for ks-rust-worker, the oldest (id {first}) "
              f"for {minutes} min. Nobody else writes them, and {landing} takes no new data "
              "until they are written")
        for landing, count, first, minutes in facts.waiting]
    found += [
        issue(REFUSED, landing, count,
              f"ks-rust-worker refused {count} {landing} batch(es) in the last day, and nobody "
              f"wrote them; the answer of the newest (id {last}) in meta.k2_journal says why")
        for landing, count, last in facts.refused]
    if facts.untrimmed:
        found.append(issue(
            UNTRIMMED, k2_journal.JOURNAL, facts.untrimmed,
            f"{facts.untrimmed} answered batch(es) are over three days old: the nightly job "
            "k2_journal_trim has not run, and the journal grows without it"))
    return found


def is_watch_finding(issue: Any) -> bool:
    """Whether `issue` is one `judge` files: digested, never paged."""
    return getattr(issue, "check_name", None) in CONDITIONS
