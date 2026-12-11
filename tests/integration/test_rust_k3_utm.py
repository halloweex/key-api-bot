"""The UTM parse's two copies, Python's `core.utm_classify` and the Rust
worker's (`rust/crates/ks-worker/src/utm.rs`), on the same comments,
tolerance zero (К3 step 1, the plan's revision 4).

The comparison draws `RANDOM_COUNT` comments from the seed after the
contract's (`tests.rust_k3_utm_contract.random_comments`) — "UTM:" blocks of
pairs between section lines, tags in query strings and bare, separators and
characters `re` reads otherwise than Rust's `regex` would — and adds the
contract's edges and the golden's comments. Python's `parse_utm_from_comment`
and `utm_columns` and `ks-worker utm --comments` parse each, and the pairs,
in their order, and the row must agree. The contract (`rust/contract/
utm.json`) is the cargo job's; this is the same question asked of many more
comments, on every pull request.

Runs where CI's `k2` job starts it, with the worker built from `rust/`. No
database. Every comment is synthetic: the repository is public.
"""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any, List, Optional

import pytest

from core.utm_classify import parse_utm_from_comment, utm_columns
from tests.rust_k3_utm_contract import (
    EDGE_COMMENTS,
    RANDOM_COUNT,
    RANDOM_SEED,
    golden_comments,
    random_comments,
)

WORKER_BIN = os.getenv("KS_RUST_WORKER_BIN")
needs_worker = pytest.mark.skipif(
    not WORKER_BIN,
    reason="needs the Rust worker (KS_RUST_WORKER_BIN): CI's k2 job runs it")


def _rust(comments: List[Optional[str]], tmp_path: Path) -> List[Any]:
    path = tmp_path / "comments.json"
    path.write_text(json.dumps(comments, ensure_ascii=False), encoding="utf-8")
    done = subprocess.run([WORKER_BIN or "", "utm", "--comments", str(path)],
                          capture_output=True, text=True, timeout=600)
    assert done.returncode == 0, done.stderr[-4000:]
    return json.loads(done.stdout)


def _python(comment: Optional[str]) -> List[Any]:
    parsed = parse_utm_from_comment(comment or "")
    return [[[k, v] for k, v in parsed.items()], list(utm_columns(comment))]


@needs_worker
def test_both_copies_parse_every_drawn_comment_alike(tmp_path):
    comments = [*EDGE_COMMENTS, *golden_comments(),
                *random_comments(RANDOM_SEED + 1, RANDOM_COUNT)]
    rust = _rust(comments, tmp_path)
    assert len(rust) == len(comments)
    differ = [(comment, python, theirs)
              for comment, theirs in zip(comments, rust)
              if (python := _python(comment)) != theirs]
    shown = "\n".join(f"{c!r}\n  python {p}\n  rust   {r}" for c, p, r in differ[:20])
    assert not differ, f"{len(differ)} of {len(comments)} comments differ:\n{shown}"
    tagged = sum(row[-1] is not None for _, row in rust)
    assert tagged > len(comments) // 4, "the draw stopped reaching the classifier"


@needs_worker
def test_the_worker_refuses_a_list_it_cannot_read(tmp_path):
    for content in ("not json", "[1]", '{"a": "b"}'):
        path = tmp_path / "comments.json"
        path.write_text(content, encoding="utf-8")
        done = subprocess.run([WORKER_BIN or "", "utm", "--comments", str(path)],
                              capture_output=True, text=True, timeout=60)
        assert done.returncode == 2, (content, done.stdout, done.stderr)
        assert done.stdout == ""
    done = subprocess.run([WORKER_BIN or "", "utm"], capture_output=True, text=True, timeout=60)
    assert done.returncode == 2
