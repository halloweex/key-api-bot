"""Every migration's id begins with a number, and the numbers only grow.

`ks-rust-api` tells a database ahead of its build from one behind it by that
number (rust/crates/ks-api/src/schema.rs): ahead it serves, for the minutes a
deploy runs the new schema under the old image, and behind it refuses. An id
that broke the order would stop the revenue chart at the next migration, or
serve it from a schema the build was never written for.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Dict, Optional

VERSIONS = Path(__file__).resolve().parents[2] / "migrations" / "versions"


def _chain() -> Dict[str, Optional[str]]:
    """Each revision with the one before it, read off the files."""
    chain = {}
    for path in VERSIONS.glob("*.py"):
        said = {target.id: node.value.value
                for node in ast.parse(path.read_text()).body if isinstance(node, ast.Assign)
                for target in node.targets
                if isinstance(target, ast.Name) and isinstance(node.value, ast.Constant)}
        assert said["revision"] not in chain, path.name
        chain[said["revision"]] = said["down_revision"]
    return chain


def _number(revision: str) -> int:
    match = re.fullmatch(r"([0-9]+)_\w+", revision)
    assert match, f"{revision!r} does not begin with a number"
    return int(match.group(1))


def test_the_numbers_grow_along_the_chain():
    chain = _chain()
    assert len(chain) > 50
    first = [revision for revision, before in chain.items() if before is None]
    assert len(first) == 1, first
    for revision, before in chain.items():
        if before is not None:
            assert _number(revision) > _number(before), (before, revision)


def test_the_revision_the_code_requires_is_the_last():
    """What `rust/contract/access.json` carries, and the service is built for."""
    from core.pg import REQUIRED_REVISION

    chain = _chain()
    assert [r for r in chain if r not in chain.values()] == [REQUIRED_REVISION]
    assert max(chain, key=_number) == REQUIRED_REVISION
