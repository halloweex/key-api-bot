"""A fake of KeyCRM's web cabinet, for the finance journal import's tests
(`core/finance_journal.py` over `core/keycrm_cabinet.py`).

It answers `GET /finance/payments` as the cabinet did when the robot read it
on 2026-12-08: the cabinet's own order (`orderBy=payment_date&direction=desc`)
required, without it a 500; the kind filter only in its list form,
`filters[payment_type][]`, the scalar form a 500; at most 50 rows a page,
whatever `per_page` asks; the pages in `meta.pagination`. A login hands out a
token, a logout answers 204. Every value here is invented.
"""
from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

import httpx

from core import keycrm_cabinet as kc

USER, PASSWORD = "robot@example.test", "robot-password-1"
PAID = datetime(2026, 11, 3, 9, 0, tzinfo=timezone.utc)
CAP = 50


def stamp(at: datetime) -> str:
    """The cabinet's spelling of a time: `2026-11-03T09:00:00.000000Z`."""
    return at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def entry(payment_id: int, kind: str = "global", *, paid: datetime = PAID, amount: Any = 1250.5,
          is_expense: bool = True, expense_type_id: Optional[int] = 7,
          description: Optional[str] = "Оренда складу, листопад", **over: Any) -> Dict[str, Any]:
    """One journal entry as the cabinet serves it, with the objects it embeds."""
    row: Dict[str, Any] = {
        "id": payment_id,
        "destination_id": None if kind == "global" else 3,
        "destination_type": None if kind == "global" else "source",
        "amount": amount,
        "source_currency": "UAH",
        "actual_amount": amount,
        "actual_currency": "UAH",
        "is_expense": is_expense,
        "expense_type_id": expense_type_id,
        "transaction_uuid": None,
        "invoice_url": None,
        "gateway_id": None,
        "gateway_transaction_id": None,
        "register_id": None,
        "bill_id": None,
        "bill_type": None,
        "related_payment_id": None,
        "fiscal_result": [],
        "fiscal_status": None,
        "description": description,
        "status": "paid",
        "payment_date": stamp(paid),
        "created_at": stamp(paid + timedelta(hours=2)),
        "updated_at": stamp(paid + timedelta(hours=2)),
        "type": "Оренда",
        "user": {"id": 41, "first_name": "Тест", "last_name": "Робот", "full_name": "Тест Робот"},
        "gateway": None,
        "related": [],
        "destination": None,
        "bill": None,
    }
    row.update(over)
    return row


def journal(n_global: int = 120, n_source: int = 2, n_adjust: int = 1,
            n_transfer: int = 0) -> Dict[str, List[Dict[str, Any]]]:
    """A journal by kind: `n_global` general entries a day apart (three
    pages at 120), and a few of each other kind."""
    return {
        "global": [entry(1000 + i, "global", paid=PAID - timedelta(days=i), amount=100 + i)
                   for i in range(n_global)],
        "source": [entry(5000 + i, "source", paid=PAID - timedelta(days=i, hours=1))
                   for i in range(n_source)],
        "balance_adjustment": [entry(6000 + i, "balance_adjustment", is_expense=False,
                                     expense_type_id=None, paid=PAID - timedelta(days=i, hours=2))
                               for i in range(n_adjust)],
        "transfer": [entry(7000 + i, "transfer", expense_type_id=None,
                           paid=PAID - timedelta(days=i, hours=3))
                     for i in range(n_transfer)],
    }


class FakeCabinet:
    """The cabinet over a journal by kind. `calls` records every request;
    `on_journal(n)` runs before the journal's n-th answer, so a test can
    change the journal between two pages; `total_bias[kind]` is added to the
    total a kind's pages name."""

    def __init__(self, rows: Dict[str, List[Dict[str, Any]]], *, login_status: int = 200):
        self.rows = rows
        self.calls: List[httpx.Request] = []
        self.login_status = login_status
        self.on_journal: Optional[Callable[[int], None]] = None
        self.total_bias: Dict[str, int] = {}
        self.journal_requests = 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        path = request.url.path
        if path == "/auth/login":
            if self.login_status != 200:
                return httpx.Response(self.login_status, json={
                    "alias": "auth", "errorCode": 1,
                    "message": f"Пароль не вірний або такого користувача не існує ({USER})"})
            return httpx.Response(200, json={"access_token": "a1", "expires_in": 3600,
                                             "refresh_token": "r1"})
        if path == "/auth/logout":
            return httpx.Response(204)
        if request.headers.get("authorization") != "Bearer a1":
            return httpx.Response(401, json={"message": "Unauthenticated."})
        if path != "/finance/payments":
            return httpx.Response(404, json={"message": "Not Found"})
        self.journal_requests += 1
        if self.on_journal is not None:
            self.on_journal(self.journal_requests)
        params = request.url.params
        if params.get("orderBy") != "payment_date" or params.get("direction") != "desc":
            return httpx.Response(500, json={"message": "Server Error"})
        if "filters[payment_type]" in params:
            return httpx.Response(500, json={"message": "Server Error"})
        kinds = params.get_list("filters[payment_type][]")
        rows = [r for kind in kinds for r in self.rows.get(kind, [])]
        rows.sort(key=lambda r: (r["payment_date"], r["id"]), reverse=True)
        per_page = min(int(params.get("per_page", 25)), CAP)
        page = int(params.get("page", 1))
        data = rows[(page - 1) * per_page:page * per_page]
        total = len(rows) + sum(self.total_bias.get(kind, 0) for kind in kinds)
        return httpx.Response(200, json={"data": data, "meta": {"pagination": {
            "total": total, "count": len(data), "per_page": per_page, "current_page": page,
            "total_pages": max(1, math.ceil(len(rows) / per_page)), "links": {}}}})


async def _no_sleep(_seconds: float) -> None:
    return None


def session(fake: FakeCabinet, *, sleep: Any = None) -> kc.CabinetSession:
    """The robot's session over `fake`, waiting for nothing unless told to."""
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    return kc.CabinetSession(username=USER, password=PASSWORD, url="https://cab.test",
                             http=http, sleep=sleep or _no_sleep)
