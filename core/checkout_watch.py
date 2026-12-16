"""Is buying on the site broken? Four checks, and one person told.

The owner asked on 2026-12-10 to hear at once when buying on
koreanstory.com.ua breaks. Four jobs of `core/scheduler.py`, every ten
minutes, each with its own switch:

1. **Add to cart** (`checkout_cart_watch`, GA4 realtime). Product views keep
   coming and nobody adds to the cart. Counted as product views (`view_item`)
   since the last `add_to_cart`, from Ukraine and the visitors GA4 could not
   place: abroad is mostly bots, which reached 6 813 views with no add in an
   evening. Calibrated on 2026-10-10..12-09, minute by minute: in those 61
   days the most product views between two adds was 305, so `CART_VIEWS` is
   350 with at least `CART_MINUTES` (45) since the last add. A zero over one
   30-minute window is no evidence: in the daytime it happened in 2-8 % of
   windows, because the adds come from 3-4 people a half hour, in bursts.
   Daytime detection takes 80-125 minutes, faster when traffic is heavier.
2. **Checkout** (`checkout_probe`, `core/checkout_probe.py`). An item in a
   cart, the storefront's cart, Chekly's checkout page and Chekly's cart API;
   an incident after `PROBE_FAILURES` (2) failed probes in a row. Off until
   `KS_CHECKOUT_WATCH_PROBE=on`: it leaves one cart and one Chekly checkout a
   day behind (that module's docstring has what was measured).
3. **Site orders** (`checkout_orders_watch`, Postgres). No Shopify order
   (KeyCRM source 4) for `ORDERS_GAP_MINUTES` minutes counted inside
   `ORDERS_HOURS` (09-24 Kyiv), so a night is not a gap. Judged only while
   the order sync is landing (`SYNC_FRESH_MINUTES`); a stopped sync is the
   canary's to page. Calibrated on 90 days of site orders to 2026-12-10,
   simulated every ten minutes as the job runs and waiting for KeyCRM, which
   lists a site order ~15 minutes after it is placed (31 at p99): 240
   minutes gave 7 incidents in 89 days, 300 one, 360 none. Orders come at
   1.4-2.0 an hour from 09 to midnight, 23-24 as many as 09-10, so the last
   hour counts. An outage that starts before 20:00 is told after 220-240
   minutes; one that starts later, the next morning.
4. **Chekly's script** (`checkout_script_watch`, the shop's cart page). The
   page loads Chekly's script exactly once, from the block their app keeps
   in the theme's `layout/theme.liquid`. With none, Chekly's redirect to its
   checkout is gone, in Chekly's words, and what falls through to Shopify's
   own checkout still makes orders, so the third check stays quiet. Twice is
   what 2026-12-11 brought: the theme loaded the script from a snippet of
   its own, Chekly's check looks in theme.liquid, their app added its block
   there, and for an hour and a half every page started the script twice;
   it has no guard against that. An incident after `SCRIPT_FAILURES` (2)
   readings in a row. One GET of the page, about 140 KB on the wire: no
   cart, no JavaScript, no analytics visit.

**Who is told: `KS_CHECKOUT_ALERT_RECIPIENTS`, and nobody else.** Not through
`core.alerting.raise_alert`: the Gate sends to every admin, the escalator
pages a firing condition to every admin again after six hours, and the 09:00
digest reads the alert journal — and an admin who must not receive technical
alerts is on that list (the owner's rule). So these messages go through the
transport alone (`send_admin_message_http`: the kill switch, the signature,
the plain-text fallback) to a list a human typed into `.env`, empty by
default, and never enter the journal. Empty, the checks still run, and log
what they would have said. `tests/unit/test_alert_recipients.py` holds the
one send to that list.

**One incident, one message.** A check's verdict is ok, fail, pending (no
verdict yet: not enough traffic, or not long enough) or unknown (it could not
look: GA4, Postgres or the shop refused it). The first confirmed fail is
announced once; the next ok announces the recovery once, and only if the fail
reached someone. A check that cannot look for `BLIND_MINUTES` says so once,
and once more when it can look again. The state survives restarts in
`data/checkout-watch.json` (`KS_ALERT_GATE_STATE_DIR`, the Gate's directory;
empty keeps it in memory, the test suite's setting): a deploy inside an
incident neither repeats the alert nor loses the recovery. The file holds
four entries, whatever happens.

Never raises: a check that raises is an unknown verdict, logged.
"""
from __future__ import annotations

import html
import json
import logging
import os
import re
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import httpx

logger = logging.getLogger(__name__)

KYIV = ZoneInfo("Europe/Kyiv")

# ─── Who is told ────────────────────────────────────────────────────────────

RECIPIENTS_ENV = "KS_CHECKOUT_ALERT_RECIPIENTS"


def recipients() -> List[int]:
    """Telegram ids from `KS_CHECKOUT_ALERT_RECIPIENTS`, comma-separated.

    The whole audience: never widened by `ADMIN_USER_IDS` or by anyone's tabs.
    A value that is not a number is dropped with a warning rather than raising,
    as `core.traffic_report.extra_recipients` does: one bad character must not
    silence the rest."""
    out: List[int] = []
    for chunk in os.getenv(RECIPIENTS_ENV, "").replace(";", ",").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        try:
            out.append(int(chunk))
        except ValueError:
            _warn_once(f"{RECIPIENTS_ENV}: {chunk!r} is not a Telegram id, skipping")
    return list(dict.fromkeys(out))


async def _send(text: str) -> int:
    """`text` to the recipients alone. Returns how many it reached."""
    readers = recipients()
    if not readers:
        _warn_once(f"{RECIPIENTS_ENV} is empty: checkout alerts reach nobody")
        logger.info("checkout watch, not sent: %s", text.replace("\n", " | "))
        return 0
    from core.telegram_alerts import send_admin_message_http

    return await send_admin_message_http(text, "HTML", chat_ids=readers)


# ─── Switches and thresholds ────────────────────────────────────────────────

CART_VIEWS = 350
CART_MINUTES = 45
PROBE_FAILURES = 2
SCRIPT_FAILURES = 2
ORDERS_GAP_MINUTES = 240
ORDERS_HOURS: Tuple[int, int] = (9, 24)
SYNC_FRESH_MINUTES = 20
BLIND_MINUTES = 180

_warned: set = set()


def _warn_once(message: str) -> None:
    if message not in _warned:
        _warned.add(message)
        logger.warning(message)


def _switch(name: str, default: bool) -> bool:
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    if raw in {"on", "1", "true", "yes"}:
        return True
    if raw in {"off", "0", "false", "no"}:
        return False
    _warn_once(f"{name}={raw!r} is neither on nor off: {'on' if default else 'off'}, the default")
    return default


def _number(name: str, default: int, low: int, high: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        value = None
    if value is None or not low <= value <= high:
        _warn_once(f"{name}={raw!r} is not a whole number in {low}..{high}: {default}, the default")
        return default
    return value


def _hours(name: str, default: Tuple[int, int]) -> Tuple[int, int]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        start, end = (int(part) for part in raw.split("-"))
    except ValueError:
        start, end = -1, -1
    if not 0 <= start < end <= 24:
        _warn_once(f"{name}={raw!r} is not hours like 9-24: "
                   f"{default[0]}-{default[1]}, the default")
        return default
    return start, end


@dataclass(frozen=True)
class Settings:
    cart_views: int
    cart_minutes: int
    probe_failures: int
    script_failures: int
    orders_gap_minutes: int
    orders_hours: Tuple[int, int]
    blind_minutes: int


def settings() -> Settings:
    """Read on every run, so a changed `.env` and `up -d web` is enough."""
    return Settings(
        cart_views=_number("KS_CHECKOUT_CART_VIEWS", CART_VIEWS, 50, 100_000),
        cart_minutes=_number("KS_CHECKOUT_CART_MINUTES", CART_MINUTES, 10, 24 * 60),
        probe_failures=_number("KS_CHECKOUT_PROBE_FAILURES", PROBE_FAILURES, 1, 100),
        script_failures=_number("KS_CHECKOUT_SCRIPT_FAILURES", SCRIPT_FAILURES, 1, 100),
        orders_gap_minutes=_number("KS_CHECKOUT_ORDERS_GAP_MINUTES", ORDERS_GAP_MINUTES,
                                   30, 24 * 60),
        orders_hours=_hours("KS_CHECKOUT_ORDERS_HOURS", ORDERS_HOURS),
        blind_minutes=_number("KS_CHECKOUT_BLIND_MINUTES", BLIND_MINUTES, 30, 7 * 24 * 60),
    )


# ─── Verdicts and checks ────────────────────────────────────────────────────

OK, FAIL, PENDING, UNKNOWN = "ok", "fail", "pending", "unknown"
BLIND = "blind"


@dataclass
class Verdict:
    status: str
    #: One line in human words, with the number that matters.
    summary: str
    #: At most three short lines under it, in an alert.
    details: Tuple[str, ...] = ()
    #: What the job's history keeps beside the status.
    evidence: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Check:
    #: The state's key.
    name: str
    job_id: str
    title: str
    switch_env: str
    default_on: bool
    #: What to do, when it fails.
    lever: str
    #: What to do, when it cannot look.
    blind_lever: str


CART = Check(
    "cart", "checkout_cart_watch", "Add to cart", "KS_CHECKOUT_WATCH_CART", True,
    "add a product to the cart on the site yourself; if that works, GA4 "
    "stopped receiving add_to_cart",
    "check the GA4 key (KS_GA4_KEY_FILE) and /api/traffic/funnel",
)
PROBE = Check(
    "probe", "checkout_probe", "Checkout", "KS_CHECKOUT_WATCH_PROBE", False,
    "open a cart on the site and press «Оформити замовлення»; if Chekly's "
    "page does not load the cart, write to Chekly's support",
    "open a cart on the site and press «Оформити замовлення» yourself",
)
ORDERS = Check(
    "orders", "checkout_orders_watch", "Site orders", "KS_CHECKOUT_WATCH_ORDERS", True,
    "look for failed payments in Chekly's and Shopify's admin; if both look "
    "right, place a test order",
    "check the order sync: /api/health and the web log",
)
SCRIPT = Check(
    "script", "checkout_script_watch", "Chekly script", "KS_CHECKOUT_WATCH_SCRIPT", True,
    "look at the theme's last changes (koreanstory-shopify): Chekly's block "
    "belongs in layout/theme.liquid, once",
    "open koreanstory.com.ua/cart yourself; if it loads, the shop is refusing "
    "this server",
)
CHECKS: Tuple[Check, ...] = (CART, PROBE, ORDERS, SCRIPT)


def enabled(check: Check) -> bool:
    return _switch(check.switch_env, check.default_on)


# ─── State ──────────────────────────────────────────────────────────────────

STATE_FILE = "checkout-watch.json"

_state: Optional[Dict[str, Dict[str, Any]]] = None


def _state_path() -> Optional[Path]:
    """`data/checkout-watch.json`, in the Gate's directory. Empty keeps the
    state in memory, the test suite's setting (`tests/conftest.py`)."""
    root = os.getenv("KS_ALERT_GATE_STATE_DIR", "data")
    if not root.strip():
        return None
    return Path(root) / STATE_FILE


def _section(name: str) -> Dict[str, Any]:
    global _state
    if _state is None:
        _state = {}
        path = _state_path()
        if path is not None:
            try:
                loaded = json.loads(path.read_text())
                if isinstance(loaded, dict):
                    _state = {k: v for k, v in loaded.items() if isinstance(v, dict)}
            except FileNotFoundError:
                pass
            except Exception as exc:  # noqa: BLE001 — a lost state costs one repeat
                logger.warning("checkout watch state unreadable (%s); starting empty",
                               type(exc).__name__)
    return _state.setdefault(name, {})


def _save() -> None:
    path = _state_path()
    if path is None or _state is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name)
        with os.fdopen(fd, "w") as handle:
            handle.write(json.dumps(_state))
        os.replace(tmp, path)
    except Exception as exc:  # noqa: BLE001 — the next run saves again
        logger.warning("checkout watch state not saved (%s)", type(exc).__name__)


def reset_state() -> None:
    """For tests."""
    global _state
    _state = None
    _warned.clear()


# ─── Words ──────────────────────────────────────────────────────────────────

def _hhmm(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, KYIV).strftime("%H:%M")


def _span(seconds: float) -> str:
    minutes = max(0, int(seconds // 60))
    if minutes < 60:
        return f"{minutes} min"
    return f"{minutes // 60}h {minutes % 60:02d}m"


def _fire_text(check: Check, verdict: Verdict) -> str:
    lines = [f"🛒 {check.title}: {verdict.summary}"]
    if verdict.details:
        lines.append(" · ".join(verdict.details[:3]))
    lines.append(f"→ {check.lever}")
    return html.escape("\n".join(lines), quote=False)


def _recovered_text(check: Check, verdict: Verdict, since: float, now: float) -> str:
    return html.escape(
        f"✅ {check.title} works again: {verdict.summary} (stood {_span(now - since)})",
        quote=False)


def _blind_text(check: Check, verdict: Verdict, since: float, now: float) -> str:
    return html.escape(
        f"👁 {check.title}: cannot check for {_span(now - since)} — {verdict.summary}\n"
        f"→ {check.blind_lever}", quote=False)


def _sees_again_text(check: Check, since: float, now: float) -> str:
    return html.escape(
        f"✅ {check.title}: checking again, after {_span(now - since)} without a verdict",
        quote=False)


# ─── One incident, one message ──────────────────────────────────────────────

Sender = Callable[[str], Awaitable[int]]


async def settle(check: Check, verdict: Verdict, *, now: float,
                 confirm_after: int = 1, blind_minutes: int = BLIND_MINUTES,
                 send: Optional[Sender] = None) -> Dict[str, Any]:
    """Apply one verdict to the check's incident and say what changed.

    An incident is `{"kind": "fail"|"blind", "since", "alerted_at"}`;
    `alerted_at` is set only by a delivered message, so an alert nobody
    received is tried again on the next run, and a recovery is announced only
    for an alert somebody read."""
    send = send or _send
    st = _section(check.name)
    incident = st.get("incident") if isinstance(st.get("incident"), dict) else None
    result: Dict[str, Any] = {"verdict": verdict.status, "summary": verdict.summary}
    result.update(verdict.evidence)

    if verdict.status == FAIL:
        st["unknown_since"] = None
        st["fails"] = int(st.get("fails") or 0) + 1
        if incident is None or incident.get("kind") != FAIL:
            # A blind incident is superseded: the check can look again, and
            # what it sees is the failure.
            incident = st["incident"] = {"kind": FAIL, "since": now, "alerted_at": None}
        if incident.get("alerted_at") is None and st["fails"] >= confirm_after:
            delivered = await send(_fire_text(check, verdict))
            if delivered:
                incident["alerted_at"] = now
            result["alert"] = "sent" if delivered else "not delivered"
    elif verdict.status == UNKNOWN:
        since = float(st.get("unknown_since") or now)
        st["unknown_since"] = since
        if incident is None and now - since >= blind_minutes * 60:
            incident = st["incident"] = {"kind": BLIND, "since": since, "alerted_at": None}
        if incident is not None and incident.get("kind") == BLIND \
                and incident.get("alerted_at") is None:
            delivered = await send(_blind_text(check, verdict, since, now))
            if delivered:
                incident["alerted_at"] = now
            result["alert"] = "sent" if delivered else "not delivered"
    else:
        st["unknown_since"] = None
        if verdict.status == OK:
            st["fails"] = 0
        if incident is not None and (verdict.status == OK or incident.get("kind") == BLIND):
            if incident.get("alerted_at") is not None:
                since = float(incident.get("since") or now)
                text = (_sees_again_text(check, since, now) if incident.get("kind") == BLIND
                        else _recovered_text(check, verdict, since, now))
                delivered = await send(text)
                result["recovered"] = "sent" if delivered else "not delivered"
            st["incident"] = None

    still = st.get("incident")
    if isinstance(still, dict):
        result["incident"] = {"kind": still.get("kind"),
                              "since": _hhmm(float(still.get("since") or now)),
                              "alerted": still.get("alerted_at") is not None}
    _save()
    return result


# ─── 1. Add to cart, from GA4 realtime ──────────────────────────────────────

VIEW_ITEM = "view_item"
ADD_TO_CART = "add_to_cart"


async def read_realtime() -> Dict[int, Dict[str, int]]:
    """The last 30 minutes of product views and adds, from Ukraine and the
    visitors GA4 could not place (`core.ga4.SCOPES["ua"]`, the funnel's)."""
    from core import ga4

    if not ga4.configured():
        raise ga4.GA4Unavailable("GA4 is not configured")
    async with httpx.AsyncClient() as client:
        token = await ga4.access_token(client)
        return await ga4.run_realtime(client, token, (VIEW_ITEM, ADD_TO_CART),
                                      ga4.SCOPES["ua"])


def cart_verdict(minutes: Dict[int, Dict[str, int]], st: Dict[str, Any], *,
                 now_min: int, min_views: int, min_minutes: int,
                 window: int = 30) -> Verdict:
    """The product views since the last add to cart, kept across runs.

    `minutes` is `{minutes ago: {event: count}}` for the last `window`
    minutes; `now_min` is now in whole minutes since the epoch. Minute 0 is
    still being collected, so its views wait for the next run; its adds count
    at once. A run that misses more than the window starts the count again
    from the window, never from before it: what happened in the gap is not
    known, and counting it as no adds would be a guess."""
    def views(ago: int) -> int:
        return int((minutes.get(ago) or {}).get(VIEW_ITEM, 0) or 0)

    complete = range(1, window)
    adds = sorted(ago for ago, events in minutes.items()
                  if int(events.get(ADD_TO_CART, 0) or 0) > 0)
    if adds:
        last_add = now_min - adds[0]
        st.update(last_add=last_add, stretch_start=last_add + 1,
                  counted_through=now_min - 1,
                  views=sum(views(ago) for ago in complete if now_min - ago > last_add))
        return Verdict(OK, f"an add to cart at {_hhmm(last_add * 60)}",
                       evidence={"views_since_add": st["views"]})

    window_start = now_min - (window - 1)
    counted = st.get("counted_through")
    if (not isinstance(counted, int) or counted < window_start - 1
            or not isinstance(st.get("stretch_start"), int)):
        st.update(stretch_start=window_start, last_add=None,
                  views=sum(views(ago) for ago in complete))
    else:
        st["views"] = int(st.get("views") or 0) + sum(
            views(ago) for ago in complete if now_min - ago > counted)
    st["counted_through"] = now_min - 1
    quiet = now_min - int(st["stretch_start"])
    seen = int(st["views"])
    evidence = {"views_since_add": seen, "minutes_since_add": quiet}
    if seen >= min_views and quiet >= min_minutes:
        last_add = st.get("last_add")
        details = [f"last add_to_cart {_hhmm(last_add * 60)}" if isinstance(last_add, int)
                   else f"none since {_hhmm(int(st['stretch_start']) * 60)}",
                   "GA4 realtime, Ukraine"]
        last_order = _section(ORDERS.name).get("last_order_at")
        if isinstance(last_order, (int, float)):
            details.append(f"last site order {_hhmm(last_order)}")
        return Verdict(FAIL, f"{seen} product views and no add to cart for {quiet} min",
                       tuple(details), evidence)
    return Verdict(PENDING, f"{seen} product views in {quiet} min since the last add",
                   evidence=evidence)


async def judge_cart(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    from core.ga4 import GA4Unavailable

    try:
        minutes = await read_realtime()
    except GA4Unavailable as exc:
        return Verdict(UNKNOWN, f"GA4 realtime: {exc}")
    return cart_verdict(minutes, st, now_min=int(now // 60),
                        min_views=conf.cart_views, min_minutes=conf.cart_minutes)


# ─── 2. The checkout probe ──────────────────────────────────────────────────

async def judge_probe(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    from core import checkout_probe

    try:
        async with checkout_probe.client() as http:
            seen = await checkout_probe.probe(st, http, now=now)
    except checkout_probe.ProbeBlind as exc:
        return Verdict(UNKNOWN, f"{exc.step} {exc.what}")
    except checkout_probe.ProbeFailed as exc:
        fails = int(st.get("fails") or 0) + 1
        cart = st.get("cart")
        item = cart.get("title") if isinstance(cart, dict) else None
        details = [f"{fails} probe{'s' if fails > 1 else ''} in a row"]
        if item:
            details.append(f"item: {item}")
        return Verdict(FAIL, f"the checkout does not open: {exc.step} {exc.what}",
                       tuple(details), {"step": exc.step})
    return Verdict(OK, "a cart opens the checkout and Chekly answers it", evidence=seen)


# ─── 3. Site orders ─────────────────────────────────────────────────────────

ORDER_FACTS_SQL = """
SELECT
    (SELECT max(ordered_at) FROM bronze.orders
      WHERE source_id = $1 AND ordered_at <= now() + interval '10 minutes') AS last_order,
    (SELECT updated_at FROM meta.chain_watermarks
      WHERE key = 'last_sync_orders') AS sync_stamp
"""


def _order_step_ok_at() -> Optional[datetime]:
    """When this process's order step last succeeded, if it runs here.

    Read off the module already loaded, never by loading it: the sync
    service is web's, and a reader must not start one."""
    module = sys.modules.get("core.sync_service")
    service = getattr(module, "_sync_service", None) if module is not None else None
    step = getattr(service, "orders_step", None)
    ok_at = getattr(step, "last_ok_at", None)
    return ok_at if isinstance(ok_at, datetime) else None


async def read_order_facts() -> Dict[str, Optional[float]]:
    """The last site order, and when the order sync last landed: the newer
    of this process's step and `last_sync_orders`' stamp, which moves with
    every batch the step writes."""
    from core.models import SourceId
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(ORDER_FACTS_SQL, int(SourceId.SHOPIFY))
    stamps = [t for t in (row["sync_stamp"], _order_step_ok_at()) if t is not None]
    last = row["last_order"]
    return {
        "last_order_at": last.timestamp() if last is not None else None,
        "sync_at": max(t.timestamp() for t in stamps) if stamps else None,
    }


def active_minutes(start: float, end: float, hours: Tuple[int, int]) -> int:
    """Minutes between two instants that fall inside `hours` in Kyiv.

    Instants, not wall times: each day's opening and closing are made in Kyiv
    and read as epoch seconds, so a night the clocks move counts what it
    lasted."""
    if end <= start:
        return 0
    day = datetime.fromtimestamp(start, KYIV).date()
    last = datetime.fromtimestamp(end, KYIV).date()
    total = 0.0
    while day <= last:
        midnight = datetime(day.year, day.month, day.day, tzinfo=KYIV)
        opens = midnight.replace(hour=hours[0]).timestamp()
        if hours[1] < 24:
            closes = midnight.replace(hour=hours[1]).timestamp()
        else:
            following = day + timedelta(days=1)
            closes = datetime(following.year, following.month, following.day,
                              tzinfo=KYIV).timestamp()
        total += max(0.0, min(closes, end) - max(opens, start))
        day += timedelta(days=1)
    return int(total // 60)


def orders_verdict(facts: Dict[str, Optional[float]], st: Dict[str, Any], *,
                   now: float, gap_minutes: int, hours: Tuple[int, int],
                   sync_fresh_minutes: int = SYNC_FRESH_MINUTES) -> Verdict:
    last = facts.get("last_order_at")
    synced = facts.get("sync_at")
    st["last_order_at"] = last
    if synced is None:
        return Verdict(UNKNOWN, "the order sync has not landed since web started")
    if now - synced > sync_fresh_minutes * 60:
        return Verdict(UNKNOWN, f"the order sync has not landed for {_span(now - synced)}")
    if last is None:
        return Verdict(UNKNOWN, "no site order in bronze.orders at all")
    active = active_minutes(last, now, hours)
    evidence = {"minutes_since_order": int((now - last) // 60), "active_minutes": active}
    if active >= gap_minutes:
        details = [f"last at {_hhmm(last)}",
                   f"{active} min of it in {hours[0]:02d}-{hours[1]:02d}",
                   _others_line()]
        return Verdict(FAIL, f"no site order for {_span(now - last)}",
                       tuple(d for d in details if d), evidence)
    return Verdict(OK, f"a site order at {_hhmm(last)}", evidence=evidence)


def _others_line() -> str:
    """What the other checks say, for the person deciding where to look."""
    parts = []
    for check in (CART, PROBE, SCRIPT):
        if not enabled(check):
            continue
        incident = _section(check.name).get("incident")
        failing = isinstance(incident, dict) and incident.get("kind") == FAIL
        parts.append(f"{check.title.lower()}: {'failing' if failing else 'ok'}")
    return ", ".join(parts)


async def judge_orders(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    try:
        facts = await read_order_facts()
    except Exception as exc:  # noqa: BLE001 — Postgres refused: no verdict
        return Verdict(UNKNOWN, f"Postgres could not be read ({type(exc).__name__})")
    return orders_verdict(facts, st, now=now, gap_minutes=conf.orders_gap_minutes,
                          hours=conf.orders_hours)


# ─── 4. Chekly's script on the cart page ────────────────────────────────────

STOREFRONT_PAGE = "https://koreanstory.com.ua/cart"
STOREFRONT_AGENT = "KoreanStory-CheckoutWatch/1.0 (uptime check; reads one page, no cart)"
STOREFRONT_TIMEOUT_S = 20.0
#: The transport the page is asked through; None is the network. For tests.
_storefront_transport: Optional[httpx.AsyncBaseTransport] = None

_SCRIPT_TAG = re.compile(r"<script\b[^>]*>", re.IGNORECASE)
_CHEKLY_SRC = re.compile(r"""\bsrc\s*=\s*["']?[^"'\s>]*chekly-script""", re.IGNORECASE)
_THEME = re.compile(r"Shopify\.theme\s*=\s*(\{[^;]*?\})\s*;")


def chekly_loaders(page: str) -> int:
    """How many `<script>` tags on `page` load Chekly's script: those whose
    `src` names chekly-script, or that carry Chekly's `data-chekly-script`.
    A mention in the page's text is not a tag, and the theme's Liquid
    comments never reach the page."""
    count = 0
    for tag in _SCRIPT_TAG.finditer(page):
        text = tag.group(0)
        if "data-chekly-script" in text.lower() or _CHEKLY_SRC.search(text):
            count += 1
    return count


def _theme_of(page: str) -> Optional[str]:
    """The published theme's name, from the page's `Shopify.theme`."""
    match = _THEME.search(page)
    if match is None:
        return None
    try:
        theme = json.loads(match.group(1))
    except ValueError:
        return None
    name = theme.get("name") if isinstance(theme, dict) else None
    return str(name) if name else None


def script_verdict(status: int, page: str, path: str = "/cart") -> Verdict:
    """What the cart page says about Chekly's script.

    Anything but the storefront's page answered 200 is no verdict: a 429 or a
    challenge refuses this server, not the customers. A redirect to another
    page of the shop (`/password`, when the shop is closed) is judged, and
    named."""
    if status != 200:
        refused = ", rate limited" if status == 429 else ""
        return Verdict(UNKNOWN, f"the cart page answered {status}{refused}")
    if "Shopify.theme" not in page:
        return Verdict(UNKNOWN, "the cart page is not the shop's storefront")
    loaders = chekly_loaders(page)
    theme = _theme_of(page)
    details = []
    if path.rstrip("/") != "/cart":
        details.append(f"redirected to {path}")
    if theme:
        details.append(f"theme {theme}")
    evidence = {"loaders": loaders, "theme": theme}
    if loaders == 1:
        return Verdict(OK, "loads once on the cart page", evidence=evidence)
    summary = ("not on the cart page" if loaders == 0
               else f"loads {loaders} times on the cart page")
    return Verdict(FAIL, summary, tuple(details), evidence)


async def read_storefront() -> Tuple[int, str, str]:
    """The cart page: its status, its HTML and the path it ended on. Nothing
    kept between runs and no JavaScript run: no cart, no analytics visit."""
    async with httpx.AsyncClient(timeout=STOREFRONT_TIMEOUT_S,
                                 headers={"User-Agent": STOREFRONT_AGENT},
                                 follow_redirects=True,
                                 transport=_storefront_transport) as http:
        response = await http.get(STOREFRONT_PAGE)
        return response.status_code, response.text, response.url.path


async def judge_script(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    try:
        status, page, path = await read_storefront()
    except httpx.TimeoutException:
        return Verdict(UNKNOWN,
                       f"the cart page did not answer in {int(STOREFRONT_TIMEOUT_S)} s")
    except httpx.HTTPError as exc:
        return Verdict(UNKNOWN, f"the cart page is unreachable ({type(exc).__name__})")
    return script_verdict(status, page, path)


# ─── The jobs ───────────────────────────────────────────────────────────────

Judge = Callable[[Dict[str, Any], float, Settings], Awaitable[Verdict]]

JUDGES: Dict[str, Judge] = {
    CART.name: judge_cart,
    PROBE.name: judge_probe,
    ORDERS.name: judge_orders,
    SCRIPT.name: judge_script,
}


async def run(check: Check, *, now: Optional[float] = None) -> Dict[str, Any]:
    """One run of `check`: its verdict, applied to its incident. Never raises."""
    if not enabled(check):
        return {"skipped": True, "reason": "switched_off", "switch": check.switch_env}
    now = time.time() if now is None else now
    conf = settings()
    st = _section(check.name)
    try:
        verdict = await JUDGES[check.name](st, now, conf)
    except Exception as exc:  # noqa: BLE001 — a bug in a check is a check that cannot look
        logger.exception("checkout watch %s raised", check.name)
        verdict = Verdict(UNKNOWN, f"the check raised {type(exc).__name__}")
    try:
        return await settle(
            check, verdict, now=now,
            confirm_after={PROBE.name: conf.probe_failures,
                           SCRIPT.name: conf.script_failures}.get(check.name, 1),
            blind_minutes=conf.blind_minutes)
    except Exception as exc:  # noqa: BLE001 — never the scheduler's failure
        logger.exception("checkout watch %s could not settle", check.name)
        return {"verdict": verdict.status, "error": type(exc).__name__}
