"""A fake of KeyCRM's web cabinet's stock movements, for the goods movements
import's tests (`core/goods_movements.py` over `core/keycrm_cabinet.py`).

It answers as the cabinet did when the robot read it on 2026-12-11:

- `GET /stocks/movements` lists by id, oldest first, whatever `sort` asks;
  its kind filter is the scalar `filters[event]`, whose list form is ignored
  (every kind listed) and whose unknown kind answers nothing; at most 50
  rows a page, whatever `per_page` asks; Laravel's pages (`current_page`,
  `last_page`, `total` beside `data`). A row's `inventories` are its
  per-warehouse totals, `positions` among them;
- `GET /stocks/inventories/{movement}` serves the movement's positions the
  same way, each with the offer and its product embedded.

Times are written as the cabinet writes them, with no zone, in UTC. A login
hands out a token, a logout answers 204. Every value here is invented.
"""
from __future__ import annotations

import math
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set

import httpx

from core import keycrm_cabinet as kc

USER, PASSWORD = "robot@example.test", "robot-password-1"
MADE = datetime(2026, 11, 20, 9, 30, tzinfo=timezone.utc)
CAP = 50

_LINES = re.compile(r"^/stocks/inventories/(\d+)$")


def stamp(at: datetime) -> str:
    """The cabinet's spelling of a time: `2026-11-20 09:30:00`, UTC, no zone."""
    return at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def position(position_id: int, movement_id: int, *, offer_id: int = 700, warehouse_id: int = 1,
             quantity: Any = 5, quantity_before: Any = 0, price: Any = 0,
             purchased_price: Any = 120.5, currency_code: Optional[str] = "UAH",
             made: datetime = MADE, **over: Any) -> Dict[str, Any]:
    """One position as the cabinet serves it, the offer and its product embedded."""
    row: Dict[str, Any] = {
        "id": position_id,
        "offer_id": offer_id,
        "warehouse_id": warehouse_id,
        "movement_id": movement_id,
        "quantity": quantity,
        "quantity_before": quantity_before,
        "price": price,
        "currency_code": currency_code,
        "created_at": stamp(made),
        "properties": [{"name": "Обʼєм", "value": "50 мл"}],
        "name": "Крем для обличчя тестовий",
        "thumbnail_url": "https://cdn.example.test/t.jpg",
        "picture": "https://cdn.example.test/p.jpg",
        "purchased_price": purchased_price,
        "in_fact": (quantity_before + quantity
                    if isinstance(quantity, int) and isinstance(quantity_before, int) else 0),
        "offer": {"id": offer_id, "product_id": 9, "sku": "SKU-TEST", "price": 450,
                  "purchased_price": purchased_price, "quantity": 10, "in_reserve": 0,
                  "product": {"id": 9, "name": "Крем для обличчя тестовий"}},
    }
    row.update(over)
    return row


def movement(movement_id: int, event: str = "edit", *, lines: Optional[List[Dict[str, Any]]] = None,
             made: datetime = MADE, user_id: int = 41, warehouse_id: int = 1,
             target_id: Optional[int] = None, comment: Optional[str] = None,
             **over: Any) -> Dict[str, Any]:
    """One listed movement, its per-warehouse totals read off `lines`."""
    totals: Dict[int, Dict[str, Any]] = {}
    for line in lines or []:
        entry = totals.setdefault(line["warehouse_id"], {
            "movement_id": movement_id, "warehouse_id": line["warehouse_id"],
            "currency_code": line["currency_code"], "quantity": 0, "positions": 0, "amount": 0})
        entry["quantity"] += line["quantity"] if isinstance(line["quantity"], int) else 0
        entry["positions"] += 1
        price = line["price"] if isinstance(line["price"], (int, float)) else 0
        entry["amount"] += price * (line["quantity"] if isinstance(line["quantity"], int) else 0)
    row: Dict[str, Any] = {
        "id": movement_id,
        "user_id": user_id,
        "order_id": None,
        "order_product_id": None,
        "event": event,
        "destination_id": warehouse_id,
        "destination_type": "warehouse",
        "target_id": target_id,
        "comment": comment,
        "created_at": stamp(made),
        "user": {"id": user_id, "full_name": "Тест Робот", "email": USER},
        "destination": {"id": warehouse_id, "name": "Основний склад"},
        "inventories": list(totals.values()),
    }
    row.update(over)
    return row


class Stock:
    """Movements by id, with their positions: what the fake cabinet serves."""

    def __init__(self) -> None:
        self.rows: Dict[int, Dict[str, Any]] = {}
        self.lines: Dict[int, List[Dict[str, Any]]] = defaultdict(list)

    def add(self, movement_id: int, event: str = "edit", *, positions: int = 1,
            made: Optional[datetime] = None, **over: Any) -> Dict[str, Any]:
        """A movement of `event` with `positions` positions, ids
        `movement_id * 1000 + n`; a transfer's go out of warehouse 1 and
        into 2, two a pair."""
        at = made or MADE - timedelta(hours=movement_id)
        lines: List[Dict[str, Any]] = []
        for n in range(positions):
            pid = movement_id * 1000 + n + 1
            if event == "transfer":
                out = n % 2 == 0
                lines.append(position(pid, movement_id, offer_id=700 + n // 2,
                                      warehouse_id=1 if out else 2, quantity=-3 if out else 3,
                                      price=450, made=at))
            elif event in ("sold", "canceled"):
                lines.append(position(pid, movement_id, quantity=-1 if event == "sold" else 1,
                                      price=450, made=at))
            else:
                lines.append(position(pid, movement_id, offer_id=700 + n, quantity=5 + n,
                                      price=100 if event in ("receipt", "stocktaking") else 0,
                                      made=at))
        self.lines[movement_id] = lines
        row = movement(movement_id, event, lines=lines, made=at,
                       target_id=2 if event == "transfer" else None, **over)
        if event in ("sold", "canceled"):
            row.update(order_id=50_000 + movement_id, order_product_id=60_000 + movement_id,
                       destination_type="client", destination_id=900,
                       destination={"id": 900, "full_name": "Клієнт Тестовий",
                                    "phone": "+380000000000"})
        self.rows[movement_id] = row
        return row

    def relist(self, movement_id: int) -> None:
        """Recount a movement's per-warehouse totals after its positions changed."""
        row = self.rows[movement_id]
        fresh = movement(movement_id, row["event"], lines=self.lines[movement_id])
        row["inventories"] = fresh["inventories"]


def stock(n_edit: int = 60, n_receipt: int = 2, n_transfer: int = 1, n_sold: int = 5,
          n_canceled: int = 1, *, empty_edits: int = 0) -> Stock:
    """A stock's movements: `n_edit` edits of one position each (two pages
    at 60), the first `empty_edits` of them holding none, receipts of three
    positions, a transfer of sixty (two pages, both warehouses), and a few
    sales and cancelled sales. Ids run 1.. in that order."""
    out = Stock()
    next_id = 1
    for n in range(n_edit):
        out.add(next_id, "edit", positions=0 if n < empty_edits else 1)
        next_id += 1
    for _ in range(n_receipt):
        out.add(next_id, "receipt", positions=3)
        next_id += 1
    for _ in range(n_transfer):
        out.add(next_id, "transfer", positions=60)
        next_id += 1
    for _ in range(n_sold):
        out.add(next_id, "sold")
        next_id += 1
    for _ in range(n_canceled):
        out.add(next_id, "canceled")
        next_id += 1
    return out


def _page(rows: List[Dict[str, Any]], params: httpx.QueryParams, bias: int = 0) -> Dict[str, Any]:
    per_page = min(int(params.get("per_page", 15)), CAP)
    page = int(params.get("page", 1))
    data = rows[(page - 1) * per_page:page * per_page]
    last = max(1, math.ceil(len(rows) / per_page))
    return {"current_page": page, "data": data, "first_page_url": "https://cab.test/?page=1",
            "from": (page - 1) * per_page + 1 if data else None, "last_page": last,
            "last_page_url": f"https://cab.test/?page={last}", "links": [],
            "next_page_url": None, "path": "https://cab.test", "per_page": per_page,
            "prev_page_url": None, "to": (page - 1) * per_page + len(data) if data else None,
            "total": len(rows) + bias}


class FakeCabinet:
    """The cabinet over a `Stock`. `calls` records every request;
    `on_request(path, n)` runs before the n-th answer to a stock path, so a
    test can change the stock between two pages; `total_bias[event]` is
    added to the total a kind's pages name; `line_status[movement]` answers
    a movement's positions with that HTTP status instead."""

    def __init__(self, store: Stock, *, login_status: int = 200):
        self.store = store
        self.calls: List[httpx.Request] = []
        self.login_status = login_status
        self.on_request: Optional[Callable[[str, int], None]] = None
        self.total_bias: Dict[str, int] = {}
        self.line_status: Dict[int, int] = {}
        self.stock_requests = 0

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
        if path != "/stocks/movements" and not _LINES.match(path):
            return httpx.Response(404, json={"message": "Not Found"})
        self.stock_requests += 1
        if self.on_request is not None:
            self.on_request(path, self.stock_requests)
        params = request.url.params
        if "orderBy" in params:
            return httpx.Response(500, json={"message": "Server Error"})
        lines = _LINES.match(path)
        if lines:
            movement_id = int(lines.group(1))
            if movement_id in self.line_status:
                return httpx.Response(self.line_status[movement_id], json={"message": "No"})
            if movement_id not in self.store.rows:
                return httpx.Response(404, json={"message": "Not Found"})
            rows = sorted(self.store.lines[movement_id], key=lambda r: r["id"])
            return httpx.Response(200, json=_page(rows, params))
        event = params.get("filters[event]")
        rows = sorted(self.store.rows.values(), key=lambda r: r["id"])
        if event is not None:
            rows = [r for r in rows if r["event"] == event]
        return httpx.Response(200, json=_page(rows, params, self.total_bias.get(event or "", 0)))

    def asked(self, path: str) -> List[httpx.Request]:
        return [r for r in self.calls if r.url.path == path]

    def asked_lines(self) -> Set[int]:
        return {int(m.group(1)) for r in self.calls if (m := _LINES.match(r.url.path))}


async def _no_sleep(_seconds: float) -> None:
    return None


def session(fake: FakeCabinet, *, sleep: Any = None) -> kc.CabinetSession:
    """The robot's session over `fake`, waiting for nothing unless told to."""
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    return kc.CabinetSession(username=USER, password=PASSWORD, url="https://cab.test",
                             http=http, sleep=sleep or _no_sleep)
