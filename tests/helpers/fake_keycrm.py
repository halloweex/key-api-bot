"""A KeyCRM of our own: what the load asks for, invented, and failures on
order. The load's two clients run against it, Python's and Rust's
(`tests/integration/test_rust_k5_keycrm.py`), over real connections, and so do
the two checks of the load (`crm`, below).

Of the real one it copies the pages (`limit`, `page`), an answer of `data`
and `total`, a 404 for a record it does not have, and the two filters of the
orders. `created_between` goes by when an order was entered, never by the day
it is dated: measured on production, and told in
`core/store.py::find_backdated_order_ids`. Every ninth order here is dated ten
days before it was entered, so a filter by the wrong date finds others.

    with FakeKeyCRM() as crm:
        crm.on("page=2", lambda answer: Answer(status=503), times=2)
        ...  # ask crm.url
        assert crm.asked == [...]
"""
from __future__ import annotations

import gzip
import json
import ssl
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone, tzinfo
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Iterator, List, Optional
from urllib.parse import parse_qsl

import pytest


@dataclass(frozen=True)
class Answer:
    body: bytes = b""
    status: int = 200
    headers: Dict[str, str] = field(default_factory=dict)
    # How much of the whole answer leaves, as the end of a slice: 0 is
    # nothing, -9 all but the last nine bytes. Then the connection is closed,
    # or with `hangs` held and silent.
    sent: Optional[int] = None
    hangs: bool = False
    # Seconds before each tenth of it.
    drip: float = 0.0
    # In chunks and without a length, as a server that packs as it goes.
    chunked: bool = False

    @property
    def raw(self) -> bytes:
        length, body = f"Content-Length: {len(self.body)}", self.body
        if self.chunked:
            parts = [part for part in (body[:99], body[99:]) if part]
            length = "Transfer-Encoding: chunked"
            body = b"".join(b"%x\r\n%b\r\n" % (len(part), part) for part in [*parts, b""])
        head = [f"HTTP/1.1 {self.status} Invented", length]
        head += [f"{name}: {value}" for name, value in self.headers.items()]
        return "\r\n".join([*head, "", ""]).encode("latin-1") + body


Change = Callable[[Answer], Answer]


@dataclass
class _Order:
    ending: str
    change: Change
    times: int


def invented() -> Dict[str, List[Dict[str, Any]]]:
    """What there is, by endpoint: a listing of a page, of several, of whole
    pages only, and of nothing."""
    orders = []
    for n in range(1, 261):
        entered = datetime(2026, 1, 1) + timedelta(hours=6 * n)
        orders.append({
            "id": 9000 + n, "created_at": str(entered),
            "updated_at": str(entered + timedelta(days=n % 5)),
            "ordered_at": str(entered - timedelta(days=0 if n % 9 else 10)),
            "status_id": n % 23, "grand_total": n * 10.25, "buyer": {"id": n % 40 + 1},
            "manager_comment": f"Їжак №{n} «нотатка»\n" if n % 2 else None,
            "products": [{"offer": {"id": n % 330 + 1}, "quantity": 1 + n % 3, "price_sold": 0.1}],
        })
    return {
        "users": [{"id": n, "first_name": f"Менеджер {n}"} for n in range(1, 8)],
        "products": [{"id": n, "name": f"Товар {n}", "custom_fields": []} for n in range(1, 121)],
        "products/categories": [{"id": n, "parent_id": n // 7} for n in range(1, 101)],
        "order/expense-type": [],
        "offers": [{"id": n, "sku": f"SKU-{n:04}", "price": n + 0.5} for n in range(1, 331)],
        "offers/stocks": [{"id": n, "sku": f"SKU-{n:04}", "quantity": n % 7,
                           "barcode": 12345678901234567890 + n} for n in range(1, 331)],
        "order": orders,
        "buyer": [{"id": n, "full_name": f"Покупець {n}", "loyalty": {"amount": 1e-7}}
                  for n in range(1, 41)],
    }


class FakeKeyCRM:
    """`lists` is what it holds, `asked` every request's target in the order
    they came, `heard` their headers, `served` the texts it answered with,
    `most` how many requests were in the air at once, and `connections` how
    many were opened."""

    def __init__(self, tls: Optional[ssl.SSLContext] = None, host: str = "127.0.0.1") -> None:
        self.lists = invented()
        # The zone it reads the bounds of a filter in. Only a record whose
        # stamp carries an offset can tell.
        self.reads_in: tzinfo = timezone.utc
        self.asked: List[str] = []
        self.heard: List[Dict[str, str]] = []
        self.served: List[str] = []
        self.most = self.connections = 0
        self._now = 0
        self._orders: List[_Order] = []
        self._lock = threading.Lock()
        self._closing = threading.Event()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(self))
        self._server.daemon_threads = True
        if tls is not None:
            self._server.socket = tls.wrap_socket(self._server.socket, server_side=True)
        scheme = "http" if tls is None else "https"
        self.url = f"{scheme}://{host}:{self._server.server_port}/v1"

    def __enter__(self) -> "FakeKeyCRM":
        threading.Thread(target=self._server.serve_forever, args=(0.01,), daemon=True).start()
        return self

    def __exit__(self, *_: Any) -> None:
        self._closing.set()
        self._server.shutdown()
        self._server.server_close()

    def on(self, ending: str, change: Change, times: int = 1) -> None:
        """The next `times` requests whose target ends so are answered with
        what `change` makes of the usual answer."""
        self._orders.append(_Order(ending, change, times))

    def _answer(self, target: str, headers: Dict[str, str]) -> Answer:
        with self._lock:
            self.asked.append(target)
            self.heard.append(headers)
            self._now += 1
            self.most = max(self.most, self._now)
            change = next((order for order in self._orders
                           if order.times and target.endswith(order.ending)), None)
            if change:
                change.times -= 1
            status, body = self._usual(target)
            # Spaces and escapes, so that a text written again is not the same.
            text = json.dumps(body, separators=(" , ", " : "))
            self.served.append(text)
        packed = "gzip" in headers.get("accept-encoding", "")
        answer = Answer(gzip.compress(text.encode()) if packed else text.encode(), status,
                        {"Content-Type": "application/json",
                         **({"Content-Encoding": "gzip"} if packed else {})})
        try:
            # Outside the lock: a change may wait for the other requests.
            answer = change.change(answer) if change else answer
            if "Content-Encoding" not in answer.headers:
                self.served.append(answer.body.decode("utf-8", "replace"))
            return answer
        finally:
            with self._lock:
                self._now -= 1

    def _read(self, stamp: str) -> datetime:
        at = datetime.fromisoformat(stamp)
        return at.astimezone(self.reads_in).replace(tzinfo=None) if at.tzinfo else at

    def _usual(self, target: str) -> tuple[int, Dict[str, Any]]:
        path, _, query = target.partition("?")
        endpoint = path.removeprefix("/v1/")
        params = dict(parse_qsl(query))
        kind, _, last = endpoint.rpartition("/")
        if last.isdigit():
            found = [row for row in self.lists[kind] if row["id"] == int(last)]
            return (200, found[0]) if found else (404, {"message": "Not found"})
        rows = self.lists[endpoint]
        for name in ("created", "updated"):
            window = params.get(f"filter[{name}_between]")
            if window:
                start, end = map(datetime.fromisoformat, window.split(", "))
                rows = [row for row in rows if row[f"{name}_at"]
                        and start <= self._read(row[f"{name}_at"]) <= end]
        page, limit = int(params.get("page", 1)), int(params["limit"])
        return 200, {"total": len(rows), "current_page": page,
                     "data": rows[(page - 1) * limit:page * limit]}


@pytest.fixture
def crm(monkeypatch) -> Iterator[FakeKeyCRM]:
    """One that every `core.keycrm` client asks, with a breaker of its own and no
    cap on a minute."""
    from core import keycrm
    from core.resilience import CircuitBreaker

    with FakeKeyCRM() as held:
        monkeypatch.setattr(keycrm, "KEYCRM_BASE_URL", held.url)
        monkeypatch.setattr(keycrm, "KEYCRM_API_KEY", "an-invented-key")
        monkeypatch.setattr(keycrm, "MAX_REQUESTS_60S", 10 ** 6)
        monkeypatch.setattr(keycrm, "_circuit_breaker",
                            CircuitBreaker(config=keycrm.CIRCUIT_BREAKER_CONFIG))
        yield held


def _handler(crm: FakeKeyCRM) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def setup(self) -> None:
            super().setup()
            with crm._lock:
                crm.connections += 1

        def do_GET(self) -> None:
            answer = crm._answer(self.path, {k.lower(): v for k, v in self.headers.items()})
            raw = answer.raw[:answer.sent]
            step = max(1, len(raw) // 10) if answer.drip else max(1, len(raw))
            try:
                for at in range(0, len(raw), step):
                    crm._closing.wait(answer.drip)
                    self.wfile.write(raw[at:at + step])
                    self.wfile.flush()
            except OSError:  # the client has given up
                self.close_connection = True
            if answer.hangs:
                crm._closing.wait(30)
            if answer.sent is not None:
                self.close_connection = True

        def log_message(self, format: str, *args: Any) -> None:
            pass

    return Handler
