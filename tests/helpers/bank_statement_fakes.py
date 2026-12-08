"""A fake of KeyCRM's `GET /payments/external-transactions`, for the bank
statement import's tests (`core/bank_statement.py`).

It answers as KeyCRM did when read on 2026-12-08: newest `created_at` first,
50 to a page, `total` and `last_page` beside `data`; `filter[created_between]`
is two UTC times, inclusive; any other filter is refused, as KeyCRM's 400
refuses `filter[updated_between]`. Every value here is invented.
"""
from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional


def stamp(at: datetime) -> str:
    """KeyCRM's spelling of a time: `2026-12-08T08:31:13.000000Z`."""
    return at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000000Z")


def operation(op_id: int, created: datetime, amount: Any = -100.5, *,
              description: Optional[str] = "Оплата за послуги згідно рахунку",
              gateway_id: int = 3, currency: str = "UAH", lag: timedelta = timedelta(minutes=5),
              **over: Any) -> Dict[str, Any]:
    """One operation as KeyCRM serves it, reaching KeyCRM `lag` after it
    happened."""
    row = {
        "id": op_id,
        "uuid": f"op_{op_id}",
        "source_uuid": f"op_{op_id}",
        "gateway_id": gateway_id,
        "payments_data": {"amount": amount},
        "amount": amount,
        "description": description,
        "currency": currency,
        "transaction_date": stamp(created - lag),
        "is_archived": False,
        "payload": [],
        "created_at": stamp(created),
        "updated_at": stamp(created),
    }
    row.update(over)
    return row


class FakeKeyCRM:
    """KeyCRM's statement over a list of operations. `calls` records every
    request's params; `fail_on`, when set, is raised on that request number
    (1-based)."""

    def __init__(self, rows: List[Dict[str, Any]], *, fail_on: Optional[int] = None,
                 exc: Optional[BaseException] = None):
        self.rows = rows
        self.calls: List[Dict[str, Any]] = []
        self.fail_on = fail_on
        self.exc = exc or RuntimeError("KeyCRM is down")

    @staticmethod
    def _window(value: str):
        first, last = (part.strip() for part in value.split(","))
        parse = lambda s: datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)  # noqa: E731
        return parse(first), parse(last)

    async def get_external_transactions(self, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        params = dict(params or {})
        self.calls.append(params)
        if self.fail_on is not None and len(self.calls) == self.fail_on:
            raise self.exc
        rows = list(self.rows)
        for key, value in params.items():
            if key.startswith("filter["):
                if key != "filter[created_between]":
                    raise ValueError(f"HTTP 400: unknown filter {key}")
                first, last = self._window(value)
                rows = [r for r in rows
                        if first <= datetime.fromisoformat(r["created_at"]) <= last]
        rows.sort(key=lambda r: (-datetime.fromisoformat(r["created_at"]).timestamp(), r["id"]))
        limit = int(params.get("limit", 15))
        page = int(params.get("page", 1))
        total = len(rows)
        return {
            "total": total,
            "per_page": limit,
            "current_page": page,
            "last_page": max(1, math.ceil(total / limit)),
            "data": rows[(page - 1) * limit:page * limit],
        }


def month_of_operations(year: int, month: int, count: int, first_id: int,
                        day: int = 10) -> List[Dict[str, Any]]:
    """`count` operations reaching KeyCRM on `day` of a month, a minute
    apart, ids from `first_id`."""
    start = datetime(year, month, day, 9, 0, tzinfo=timezone.utc)
    return [operation(first_id + i, start + timedelta(minutes=i),
                      amount=-(i + 1) if i % 3 else (i + 1) * 10.25)
            for i in range(count)]
