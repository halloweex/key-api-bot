"""The gender classifier's two copies, Python's `core.gender` and the Rust
worker's (`rust/crates/ks-worker/src/gender.rs`), on the same names,
tolerance zero; and `ks-worker gender-check` against a seeded Postgres.

* The comparison draws `RANDOM_COUNT` names from a fixed seed
  (`tests.rust_gender_contract.random_names`): every dictionary entry, marker
  and ending, the dictionary through its Latin look-alikes, mutated (case,
  NFD, combining marks, digits of other scripts, look-alike letters,
  apostrophes, punctuation, odd code points) and joined by every kind of
  separator Python reads as one, now and then empty, null or very long.
  Python's `classify` and `ks-worker gender --names` decide each, and every
  one of the four values must agree. The contract
  (`rust/contract/gender.json`) is the cargo job's; this is the same
  question asked of many more names, on every pull request.
* The check seeds buyers and Python's verdicts for them, gives the worker's
  login what revisions 0041 and 0042 give it on these two tables, and runs
  `ks-worker gender-check` as that login: first over verdicts all Python's,
  then with four of them changed by hand, a human's override, a verdict of
  older rules and a buyer without one. It must count each, list the four by
  kind and id, write nothing, and print no name.

Runs where `rust/harness/k2.sh` or CI's `k2` job starts it: the worker built
from `rust/`, and for the check a throwaway Postgres 17.2. It empties the
tables it uses. Every name in it is synthetic or a dictionary entry: the
repository is public.
"""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Optional

import asyncpg
import pytest

from tests import migration_replay as replay
from tests.rust_gender_contract import BRANCHES, random_names, unicode_edges

DSN = os.getenv("KS_PG_DSN")
WORKER_BIN = os.getenv("KS_RUST_WORKER_BIN")
WORKER = "ks_rust_worker"
# Two markers, as the K2 harnesses have: CI's suite has a Postgres and no
# worker, so the worker's skip must not name Postgres.
needs_worker = pytest.mark.skipif(
    not WORKER_BIN,
    reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it")
needs_store = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)")

TABLES = ("bronze.buyer_contacts", "bronze.buyers", "app.buyer_gender")


def _rust(names: List[Optional[str]], tmp_path: Path) -> List[List[Optional[str]]]:
    path = tmp_path / "names.json"
    path.write_text(json.dumps(names, ensure_ascii=False), encoding="utf-8")
    done = subprocess.run([WORKER_BIN, "gender", "--names", str(path)],
                          capture_output=True, text=True, timeout=600)
    assert done.returncode == 0, done.stderr[-4000:]
    return json.loads(done.stdout)


@needs_worker
def test_both_copies_decide_every_drawn_name_alike(tmp_path):
    from core.gender import classify

    names = random_names()
    decided = _rust(names, tmp_path)
    assert len(decided) == len(names)
    differences = []
    for name, rust in zip(names, decided):
        python = list(classify(name))
        if python != rust:
            differences.append({"name": name, "python": python, "rust": rust})
    assert not differences, (
        f"{len(differences)} of {len(names)} names decided differently, the first: "
        f"{json.dumps(differences[:5], ensure_ascii=False)}")


@needs_worker
def test_the_worker_refuses_a_list_it_cannot_read(tmp_path):
    for text in ("{}", "[1]", "[\"a\", {}]", "not json"):
        path = tmp_path / "names.json"
        path.write_text(text, encoding="utf-8")
        done = subprocess.run([WORKER_BIN, "gender", "--names", str(path)],
                              capture_output=True, text=True, timeout=60)
        assert done.returncode == 2, (text, done.stdout, done.stderr)
        assert done.stdout == ""


# ── gender-check ─────────────────────────────────────────────────────────────

def _grants() -> List[str]:
    """What production's revisions grant the worker's login on the two
    tables the check reads, and on their schema; the harness makes the
    login after migrating, so the revisions granted nothing here."""
    shadow = replay.load(replay.VERSIONS / "0041_k2_shadow.py")
    live = replay.load(replay.VERSIONS / "0042_k2_live.py")
    grants = [g for g in (*shadow.SHADOW_GRANTS, *live.LIVE_GRANTS)
              if g.endswith((f" ON SCHEMA bronze TO {WORKER}",
                             f" ON bronze.buyers TO {WORKER}",
                             f" ON app.buyer_gender TO {WORKER}"))]
    assert len(grants) == 3, grants
    return grants


def _names() -> List[Optional[str]]:
    """Every hand-written name of the contract Postgres can hold, then
    enough drawn ones for the check to read three pages."""
    names: List[Optional[str]] = []
    for _, name in (*BRANCHES, *unicode_edges()):
        if name is None or "\x00" not in name:
            names.append(name)
    for name in random_names(seed=7, count=12_000):
        if name is not None and "\x00" not in name:
            names.append(name)
    return names


async def _clean(conn) -> None:
    for table in TABLES:
        await conn.execute(f"DELETE FROM {table}")


async def _fingerprint(conn) -> List[Any]:
    """Every row of both tables, to prove the check wrote nothing."""
    return [
        await conn.fetch("SELECT * FROM bronze.buyers ORDER BY id"),
        await conn.fetch("SELECT * FROM app.buyer_gender ORDER BY buyer_id"),
    ]


def _check() -> subprocess.CompletedProcess:
    login = os.getenv("KS_K2_WORKER_PG_DSN") or DSN
    assert login
    return subprocess.run([WORKER_BIN, "gender-check"],
                          env={**os.environ, "KS_PG_DSN": login},
                          capture_output=True, text=True, timeout=600)


def _first(verdicts: Dict[int, List[Optional[str]]], taken: set, field: int,
           value: str) -> int:
    buyer = next(i for i, v in verdicts.items() if v[field] == value and i not in taken)
    taken.add(buyer)
    return buyer


@needs_store
@needs_worker
@pytest.mark.asyncio
async def test_gender_check_compares_every_stored_verdict_and_names_nobody():
    from core.gender import RULES_VERSION, classify

    names = _names()
    conn = await asyncpg.connect(DSN)
    try:
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in _grants():
                await conn.execute(grant)
        await _clean(conn)
        rows = [(1000 + n, name) for n, name in enumerate(names)]
        await conn.executemany("INSERT INTO bronze.buyers (id, full_name) VALUES ($1, $2)", rows)
        verdicts = {buyer: list(classify(name)) for buyer, name in rows}
        await conn.executemany(
            "INSERT INTO app.buyer_gender (buyer_id, gender, method, confidence, decided_from, "
            "rules_version) VALUES ($1, $2, $3, $4, $5, $6)",
            [(buyer, *v, RULES_VERSION) for buyer, v in verdicts.items()])

        # Every verdict Python's: nothing differs.
        before = await _fingerprint(conn)
        done = _check()
        assert done.returncode == 0, (done.stdout, done.stderr[-4000:])
        report = json.loads(done.stdout)
        assert report == {
            "rules_version": RULES_VERSION, "buyers": len(rows), "without_verdict": 0,
            "overrides": 0, "other_rules": 0, "checked": len(rows), "same": len(rows),
            "different": 0, "by_kind": {}, "ids": {}}
        assert await _fingerprint(conn) == before

        # Four changed by hand, one field each; and three the check leaves out.
        taken: set = set()
        gender = _first(verdicts, taken, 0, "f")
        method = _first(verdicts, taken, 1, "dictionary")
        confidence = _first(verdicts, taken, 2, "high")
        role = _first(verdicts, taken, 3, "given")
        override = _first(verdicts, taken, 0, "f")
        older = _first(verdicts, taken, 0, "f")
        missing = _first(verdicts, taken, 0, "f")
        for sql, buyer in (
                ("UPDATE app.buyer_gender SET gender = 'm' WHERE buyer_id = $1", gender),
                ("UPDATE app.buyer_gender SET method = 'given_morphology' WHERE buyer_id = $1",
                 method),
                ("UPDATE app.buyer_gender SET confidence = 'medium' WHERE buyer_id = $1",
                 confidence),
                ("UPDATE app.buyer_gender SET decided_from = 'surname' WHERE buyer_id = $1",
                 role),
                ("UPDATE app.buyer_gender SET gender = 'm', override_by_human = TRUE "
                 "WHERE buyer_id = $1", override),
                ("UPDATE app.buyer_gender SET gender = 'm', rules_version = 0 "
                 "WHERE buyer_id = $1", older),
                ("DELETE FROM app.buyer_gender WHERE buyer_id = $1", missing)):
            assert await conn.execute(sql, buyer) in ("UPDATE 1", "DELETE 1")

        before = await _fingerprint(conn)
        done = _check()
        assert done.returncode == 1, (done.stdout, done.stderr[-4000:])
        report = json.loads(done.stdout)
        checked = len(rows) - 3
        assert report == {
            "rules_version": RULES_VERSION, "buyers": len(rows), "without_verdict": 1,
            "overrides": 1, "other_rules": 1, "checked": checked, "same": checked - 4,
            "different": 4,
            "by_kind": {"gender m->f": 1, "method given_morphology->dictionary": 1,
                        "confidence medium->high": 1, "decided_from surname->given": 1},
            "ids": {"gender m->f": [gender], "method given_morphology->dictionary": [method],
                    "confidence medium->high": [confidence],
                    "decided_from surname->given": [role]}}
        assert await _fingerprint(conn) == before
        # Counts and ids: nothing that is not ASCII, so no Cyrillic name, and
        # none of the hand-written names in Latin letters either.
        assert done.stdout.isascii()
        for _, name in (*BRANCHES, *unicode_edges()):
            shown = (name or "").strip()
            if len(shown) >= 4 and any(c.isalpha() for c in shown):
                assert shown not in done.stdout, shown
    finally:
        await _clean(conn)
        await conn.close()


@needs_worker
def test_gender_check_refuses_without_a_store():
    done = subprocess.run([WORKER_BIN, "gender-check"],
                          env={k: v for k, v in os.environ.items() if k != "KS_PG_DSN"},
                          capture_output=True, text=True, timeout=60)
    assert done.returncode == 2
    assert "KS_PG_DSN" in json.loads(done.stdout)["error"]
