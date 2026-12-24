"""The Rust service as a test asks it: signed in as a hardcoded admin.

`KS_RUST_PILOT_URL` names a running service, on the Postgres `KS_PG_DSN`
names; `.github/workflows/rust-pilot.yml` starts one from the harness image.
Without it the tests that need it skip. What only the service answers is held
in that workflow, which runs on every pull request.
"""
from __future__ import annotations

import os
import secrets
from contextlib import asynccontextmanager
from itertools import count
from typing import Any, AsyncIterator, Dict, Optional

import pytest

from tests.sessions import hardcoded_admin, session_cookie

URL = os.getenv("KS_RUST_PILOT_URL", "").rstrip("/")
TREND = "/api/revenue/trend"

needs_rust = pytest.mark.skipif(
    not URL, reason="needs the Rust service at KS_RUST_PILOT_URL")

# Either app limits a client by its address, and the service outlives a test
# process: every request is a client nobody was before.
_RUN, _NTH = secrets.token_hex(3), count(1)


def a_new_client() -> Dict[str, str]:
    return {"X-Real-IP": f"test-{_RUN}-{next(_NTH)}"}


class Service:
    def __init__(self, http: Any):
        self._http = http

    async def get(self, url: str, now: Optional[str] = None) -> Any:
        """Its answer. `now` is the instant to take for the present, which
        only the harness build listens to."""
        pinned = {"X-Pilot-Now": now} if now else {}
        return await self._http.get(url, headers={**a_new_client(), **pinned})

    async def trend(self, query: str, now: Optional[str] = None) -> Any:
        return await self.get(f"{TREND}?{query}", now)

    async def failed(self) -> Dict[str, int]:
        """The requests it failed since it started, by reason."""
        return (await self.get("/stats")).json()["since_start"]["failed"]


@asynccontextmanager
async def service() -> AsyncIterator[Service]:
    import httpx

    cookie = session_cookie(hardcoded_admin(), "admin")
    async with httpx.AsyncClient(base_url=URL, timeout=60,
                                 headers={"Cookie": cookie}) as http:
        yield Service(http)
