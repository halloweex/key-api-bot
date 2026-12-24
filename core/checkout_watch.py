"""Is buying on the site broken? Eight checks, and one person told.

The owner asked on 2026-12-10 to hear at once when buying on
koreanstory.com.ua breaks. Eight jobs of `core/scheduler.py`, every ten
minutes (the seventh once a day), each with its own switch:

1. **Add to cart** (`checkout_cart_watch`, GA4 realtime). Product views keep
   coming and nobody adds to the cart. Counted as product views (`view_item`)
   since the last `add_to_cart`, from Ukraine and the visitors GA4 could not
   place: abroad is mostly bots, which reached 6 813 views with no add in an
   evening. Calibrated on 2026-10-10..12-09, minute by minute: in those 61
   days the most product views between two adds was 305, so `CART_VIEWS` was
   350 with at least `CART_MINUTES` (45) since the last add. On 2026-12-21 the
   agency's GTM left the shop's pages, and on 2026-12-23 its custom pixel was
   disconnected too: only the Google & YouTube app sends `view_item` now. The
   same days replayed with one copy of each view (2026-10-10..12-22, 349 gaps
   of 45 minutes or more) give a longest gap of 121 views, 130 if the app
   catches more of them, so `CART_VIEWS` is 140 (230 between the two dates).
   A zero over one
   30-minute window is no evidence: in the daytime it happened in 2-8 % of
   windows, because the adds come from 3-4 people a half hour, in bursts.
   Daytime detection takes 80-125 minutes, faster when traffic is heavier.
2. **Checkout** (`checkout_probe`, `core/checkout_probe.py`). An item in a
   cart, the storefront's cart, Chekly's checkout page and Chekly's cart API;
   an incident after `PROBE_FAILURES` (2) failed probes in a row. It leaves
   one cart and one Chekly checkout a day behind (that module's docstring has
   what was measured), so it runs only where somebody is told, and
   `KS_CHECKOUT_WATCH_PROBE=off` stops it there. Off by default until
   2026-12-24.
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
5. **Going to checkout** (`checkout_begin_watch`, GA4 realtime). Adds to
   cart keep coming and nobody reaches a checkout. On 2026-12-12, from 01:59
   to 12:05, «Оформити замовлення» in the cart drawer did nothing: the
   expired fortune wheel's guard took the click. Views and adds went on, so
   the first check stayed quiet, and the third would have spoken at about
   13:00. What fell was `begin_checkout`: from Ukraine there was none after
   00:57. In 90 days every one from Ukraine came from a checkout: Chekly's
   page, Chekly's server, or Shopify's own checkout pages, never the
   storefront. Counted as minutes with an add to cart, not as adds: each add
   arrives as three events, and one person adding a dozen products is a
   burst. Counted since the last `begin_checkout` from Ukraine and the
   visitors GA4 could not place. Abroad, bots open Shopify's checkout all
   night, which would reset the count.
   Calibrated on 2026-09-13..12-15, minute by minute, as the job runs. An
   incident needs `BEGIN_ADD_MINUTES` (30) minutes with an add and
   `BEGIN_MINUTES` (90) minutes inside `BEGIN_HOURS` (09-24 Kyiv) since the
   last checkout, and is raised only inside those hours. Five incidents in
   those 94 days besides 12.12, and in none of them did an order arrive
   without a checkout before it: GA4 missed no checkout there. On 12.12 it
   fires at 11:00. A checkout broken at 10, 13, 16 or 19 o'clock on any of
   those days is told after a median 130-180 minutes; the third check needs
   about 240. At 25 minutes it is told half an hour sooner and fires 9
   times besides, three of them in the three days after 12.12. A single
   checkout ends an incident: on 12.12 somebody reached the checkout another
   way at 11:21, with the drawer still broken.
6. **Sent away by Chekly** (`checkout_chekly_watch`, GA4 realtime). When
   Chekly's server refuses a cart, its page opens Shopify's own checkout
   instead, and that one takes PayPal only. The other buyers still order, so
   the checks above stay quiet. Counted as people, from Ukraine and the
   visitors GA4 could not place, on Shopify's checkout and on Chekly's over
   `CHEKLY_MINUTES` (120), told apart by the page's title. An incident needs
   `CHEKLY_PEOPLE` (3) on Shopify's who are at least `CHEKLY_SHARE` % (25) of
   those on Chekly's.
   Calibrated on 2026-06-01..12-23, as the job runs: 45 incidents. Without
   the carts with a sold-out product, which the theme clears itself since 24
   December (the eighth check), 10 in the 184 days to 1 December: five on the
   days when carts of every kind were refused, four in the days before Black
   Friday, and one more. Two people and half the buyers give 25, four people
   give two. Simulated from 10 October on, a checkout that sends everybody
   away in the daytime is told after a median 70-90 minutes; the probe needs
   10-20.
   Until 24 December GA4 saw only visitors who had accepted cookies, about
   four buyers of five; now nearly all in Ukraine. With the missing ones added
   at random near the others, the same bound gives 13-21 incidents instead of
   10 and tells after an hour; four people would give 6 and take 90 minutes.
   Kept at three: the probe tells a full outage, this check the partial ones.
7. **The same over seven days** (`checkout_week_watch`, GA4's daily report,
   once a day). What the sixth misses: a few buyers a day, one at a time. An
   incident needs `WEEK_PEOPLE` (10) on Shopify's checkout who are at least
   `WEEK_SHARE` % (4) of those on Chekly's, and lasts until either is under
   `WEEK_CALM` (0.7) of its bound. Calibrated on the seven days before each
   of 200 days to 23 December: from 10 October on the bound was passed on 73
   days of 75. Without the visitors who saw Shopify's page about sold-out
   products, three incidents in six months. Days before `WEEK_SINCE`, when
   the theme did not clear those carts yet, are not counted.
8. **Our fix for sold-out lines** (`checkout_zero_lines_watch`, the page the
   fourth check has read). A product that sells out in a cart stays there as
   a line with quantity 0, and Chekly's server answers such a cart 400. Since
   24 December 2026 the theme's `snippets/ks-zero-lines.liquid` takes these
   lines out. A theme update, an old editor tab or an unticked box can take
   the snippet away without a sign, and the seventh check would need about
   three days to notice. An incident after `SCRIPT_FAILURES` (2) pages in a
   row without it. Not needed any more once Chekly skips such lines itself.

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
eight entries, whatever happens.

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
from datetime import date, datetime, timedelta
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

CART_VIEWS = 140
CART_MINUTES = 45
PROBE_FAILURES = 2
SCRIPT_FAILURES = 2
ORDERS_GAP_MINUTES = 240
ORDERS_HOURS: Tuple[int, int] = (9, 24)
SYNC_FRESH_MINUTES = 20
BEGIN_ADD_MINUTES = 30
BEGIN_MINUTES = 90
BEGIN_HOURS: Tuple[int, int] = (9, 24)
CHEKLY_PEOPLE = 3
CHEKLY_SHARE = 25
CHEKLY_MINUTES = 120
WEEK_PEOPLE = 10
WEEK_SHARE = 4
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
    begin_add_minutes: int
    begin_minutes: int
    begin_hours: Tuple[int, int]
    chekly_people: int
    chekly_share: int
    week_people: int
    week_share: int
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
        begin_add_minutes=_number("KS_CHECKOUT_BEGIN_ADD_MINUTES", BEGIN_ADD_MINUTES,
                                  5, 24 * 60),
        begin_minutes=_number("KS_CHECKOUT_BEGIN_MINUTES", BEGIN_MINUTES, 10, 24 * 60),
        begin_hours=_hours("KS_CHECKOUT_BEGIN_HOURS", BEGIN_HOURS),
        chekly_people=_number("KS_CHECKOUT_CHEKLY_PEOPLE", CHEKLY_PEOPLE, 1, 1000),
        chekly_share=_number("KS_CHECKOUT_CHEKLY_SHARE", CHEKLY_SHARE, 0, 100),
        week_people=_number("KS_CHECKOUT_WEEK_PEOPLE", WEEK_PEOPLE, 1, 100_000),
        week_share=_number("KS_CHECKOUT_WEEK_SHARE", WEEK_SHARE, 0, 100),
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
    "probe", "checkout_probe", "Checkout", "KS_CHECKOUT_WATCH_PROBE", True,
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
BEGIN = Check(
    "begin", "checkout_begin_watch", "Going to checkout", "KS_CHECKOUT_WATCH_BEGIN", True,
    "add a product on the site yourself and press «Оформити замовлення» in the "
    "cart drawer and on /cart; if nothing opens, look at the theme's last "
    "changes (koreanstory-shopify)",
    "check the GA4 key (KS_GA4_KEY_FILE) and /api/traffic/funnel",
)
CHEKLY = Check(
    "chekly", "checkout_chekly_watch", "Chekly's page", "KS_CHECKOUT_WATCH_CHEKLY", True,
    "put a product in the cart on the site and press «Оформити замовлення»: if "
    "Shopify's page opens, write to Chekly's support; if Chekly's opens, it "
    "refuses only some carts, ask Claude which (notes chekly-sboi)",
    "check the GA4 key (KS_GA4_KEY_FILE) and /api/traffic/funnel",
)
WEEK = Check(
    "week", "checkout_week_watch", "Chekly's page, 7 days", "KS_CHECKOUT_WATCH_WEEK", True,
    "Chekly refuses some carts while the others open: ask Claude what the "
    "refused ones have in common (notes chekly-sboi)",
    "check the GA4 key (KS_GA4_KEY_FILE) and /api/traffic/funnel",
)
ZERO_LINES = Check(
    "zero_lines", "checkout_zero_lines_watch", "Sold-out lines fix",
    "KS_CHECKOUT_WATCH_ZERO_LINES", True,
    "in the theme settings, «Korean Story: оплата», tick «Прибирати з кошика "
    "невидимі рядки розпроданих товарів», or look at the theme's last changes; "
    "if it was switched off on purpose, switch this check off too",
    "switch the Chekly script check on again: it reads the cart page for this one",
)
CHECKS: Tuple[Check, ...] = (CART, PROBE, ORDERS, SCRIPT, BEGIN, CHEKLY, WEEK, ZERO_LINES)


def enabled(check: Check) -> bool:
    """The check's switch, or its default. The probe puts an item in a cart on
    the live shop, so by default it runs only where somebody reads the alerts:
    a web without readers is a laptop or a test."""
    default = check.default_on and (check is not PROBE or bool(recipients()))
    return _switch(check.switch_env, default)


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
    if minutes < 48 * 60:
        return f"{minutes // 60}h {minutes % 60:02d}m"
    return f"{minutes // (24 * 60)} days"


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
BEGIN_CHECKOUT = "begin_checkout"


async def read_realtime(
        events: Tuple[str, ...] = (VIEW_ITEM, ADD_TO_CART)) -> Dict[int, Dict[str, int]]:
    """The last 30 minutes of `events` (product views and adds, unless
    asked otherwise), from Ukraine and the visitors GA4 could not place
    (`core.ga4.SCOPES["ua"]`, the funnel's)."""
    from core import ga4

    if not ga4.configured():
        raise ga4.GA4Unavailable("GA4 is not configured")
    async with httpx.AsyncClient() as client:
        token = await ga4.access_token(client)
        return await ga4.run_realtime(client, token, events, ga4.SCOPES["ua"])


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
    every batch the step writes, unless KeyCRM failed half of its window."""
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


def inside_hours(now: float, hours: Tuple[int, int]) -> bool:
    """Whether an instant falls inside `hours` in Kyiv."""
    return hours[0] <= datetime.fromtimestamp(now, KYIV).hour < hours[1]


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
    return ", ".join(f"{check.title.lower()}: {'failing' if _failing(check) else 'ok'}"
                     for check in (CART, BEGIN, CHEKLY, PROBE, SCRIPT) if enabled(check))


def _failing(check: Check) -> bool:
    """Whether the check runs and has an incident open now."""
    incident = _section(check.name).get("incident")
    return enabled(check) and isinstance(incident, dict) and incident.get("kind") == FAIL


def _fix_line() -> Optional[str]:
    """The likeliest reason why Chekly refuses carts, when it is ours."""
    return "our sold-out lines fix is off the site" if _failing(ZERO_LINES) else None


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
    verdict = script_verdict(status, page, path)
    if verdict.status != UNKNOWN and path.rstrip("/") == "/cart":
        # Check 8 judges this page too, without asking the shop again.
        st["page"] = {"read_at": now, "zero_lines": ZERO_LINES_MARK in page}
    return verdict


# ─── 5. Going to checkout, from GA4 realtime ────────────────────────────────

def begin_verdict(minutes: Dict[int, Dict[str, int]], st: Dict[str, Any], *,
                  now: float, min_add_minutes: int, min_minutes: int,
                  hours: Tuple[int, int], window: int = 30) -> Verdict:
    """The minutes with an add to cart since the last `begin_checkout`, kept
    across runs, beside the minutes since it inside `hours`.

    `minutes` is `{minutes ago: {event: count}}` for the last `window`
    minutes. Minute 0 is still being collected, so its adds wait for the
    next run; a checkout in it counts at once. A minute counts once, however
    many adds it held. A run that misses more than the window starts the
    count again from the window, as the first check does: what happened in
    the gap is not known.

    An incident is raised only inside `hours`. At night a count that is
    enough says so in its summary and waits for the first run of the
    morning; an incident raised before midnight stays open, since only a
    checkout ends it."""
    now_min = int(now // 60)

    def added(ago: int) -> int:
        return 1 if int((minutes.get(ago) or {}).get(ADD_TO_CART, 0) or 0) > 0 else 0

    complete = range(1, window)
    checkouts = sorted(ago for ago, events in minutes.items()
                       if int(events.get(BEGIN_CHECKOUT, 0) or 0) > 0)
    if checkouts:
        last = now_min - checkouts[0]
        st.update(last_checkout=last, stretch_start=last + 1,
                  counted_through=now_min - 1,
                  add_minutes=sum(added(ago) for ago in complete if now_min - ago > last))
        return Verdict(OK, f"a checkout at {_hhmm(last * 60)}",
                       evidence={"add_minutes_since_checkout": st["add_minutes"]})

    window_start = now_min - (window - 1)
    counted = st.get("counted_through")
    if (not isinstance(counted, int) or counted < window_start - 1
            or not isinstance(st.get("stretch_start"), int)):
        st.update(stretch_start=window_start, last_checkout=None,
                  add_minutes=sum(added(ago) for ago in complete))
    else:
        st["add_minutes"] = int(st.get("add_minutes") or 0) + sum(
            added(ago) for ago in complete if now_min - ago > counted)
    st["counted_through"] = now_min - 1
    start = int(st["stretch_start"]) * 60
    adds = int(st["add_minutes"])
    daytime = active_minutes(start, now, hours)
    evidence = {"add_minutes_since_checkout": adds,
                "daytime_minutes_since_checkout": daytime}
    due = adds >= min_add_minutes and daytime >= min_minutes
    if due and inside_hours(now, hours):
        last = st.get("last_checkout")
        details = [f"last begin_checkout {_hhmm(last * 60)}" if isinstance(last, int)
                   else f"none since {_hhmm(start)}"]
        last_order = _section(ORDERS.name).get("last_order_at")
        if isinstance(last_order, (int, float)):
            details.append(f"last site order {_hhmm(last_order)}")
        details.append("GA4 realtime, Ukraine")
        return Verdict(FAIL, f"no checkout for {_span(now - start)}, while {adds} minutes "
                             f"had adds to cart", tuple(details), evidence)
    pending = f"{adds} minutes with adds to cart in {_span(now - start)} since the last checkout"
    if due:
        pending += f", told from {hours[0]:02d}:00"
    return Verdict(PENDING, pending, evidence=evidence)


async def judge_begin(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    from core.ga4 import GA4Unavailable

    try:
        minutes = await read_realtime((ADD_TO_CART, BEGIN_CHECKOUT))
    except GA4Unavailable as exc:
        return Verdict(UNKNOWN, f"GA4 realtime: {exc}")
    return begin_verdict(minutes, st, now=now, min_add_minutes=conf.begin_add_minutes,
                         min_minutes=conf.begin_minutes, hours=conf.begin_hours)


# ─── 6. Sent away by Chekly, from GA4 realtime ──────────────────────────────

#: The two checkouts as GA4 realtime can tell them apart, by the page's title.
#: Shopify's own: the checkout, its page about sold-out products, and what a
#: browser's translation makes of the title. Chekly's title is one bare word.
SHOPIFY_TITLES = "(Checkout|Оформлення замовлення|Оформление заказа) - .+"
CHEKLY_TITLES = "Checkout"
#: The same two by address, for the reports over whole days.
SHOPIFY_PLACE = ("koreanstory.com.ua", "/checkouts/")
CHEKLY_PLACE = ("pay.koreanstory.com.ua", "/checkout")


async def read_people() -> Tuple[int, int]:
    """The people of the last 30 minutes on Shopify's checkout and on Chekly's,
    from Ukraine and the visitors GA4 could not place."""
    from core import ga4

    if not ga4.configured():
        raise ga4.GA4Unavailable("GA4 is not configured")
    async with httpx.AsyncClient() as client:
        token = await ga4.access_token(client)
        return (await ga4.run_live_people(client, token, SHOPIFY_TITLES, ga4.SCOPES["ua"]),
                await ga4.run_live_people(client, token, CHEKLY_TITLES, ga4.SCOPES["ua"]))


def chekly_verdict(away: int, there: int, st: Dict[str, Any], *, now: float,
                   min_people: int, min_share: int, minutes: int = CHEKLY_MINUTES,
                   window: int = 30) -> Verdict:
    """The people on Shopify's checkout and on Chekly's over the last
    `minutes`, kept across runs. `away` and `there` are the two counts of the
    last `window` minutes.

    GA4 says how many people a window held, not who they were, so windows that
    overlap would count one person twice. The sum takes this reading, then the
    newest one that is `window` minutes older, and so on; a reading that is
    missing counts as nobody. A person who stays into the next window still
    counts in both, as in the replay the thresholds come from.

    Works again when `min_people` were on Chekly's page and nobody on
    Shopify's: an empty night is no recovery."""
    now_min = int(now // 60)
    readings = [r for r in st.get("readings") or []
                if now_min - (minutes - window) <= r[0] < now_min]
    readings.append([now_min, away, there])
    st["readings"] = readings
    away = there = 0
    before = now_min
    for minute, gone, stayed in reversed(readings):
        if minute <= before:
            away, there, before = away + gone, there + stayed, minute - window
    evidence = {"on_shopify": away, "on_chekly": there}
    span = _span(minutes * 60)
    if away >= min_people and away * 100 >= min_share * there:
        last_order = _section(ORDERS.name).get("last_order_at")
        details = [_fix_line(),
                   f"last site order {_hhmm(last_order)}"
                   if isinstance(last_order, (int, float)) else None,
                   "GA4 realtime, Ukraine"]
        return Verdict(FAIL, f"{away} people on Shopify's checkout (PayPal only) in {span}, "
                             f"{there} on Chekly's", tuple(d for d in details if d), evidence)
    if away == 0 and there >= min_people:
        return Verdict(OK, f"{there} people on it in {span}, nobody on Shopify's checkout",
                       evidence=evidence)
    return Verdict(PENDING, f"{away} people on Shopify's checkout in {span}, "
                            f"{there} on Chekly's", evidence=evidence)


async def judge_chekly(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    from core.ga4 import GA4Unavailable

    try:
        away, there = await read_people()
    except GA4Unavailable as exc:
        return Verdict(UNKNOWN, f"GA4 realtime: {exc}")
    return chekly_verdict(away, there, st, now=now, min_people=conf.chekly_people,
                          min_share=conf.chekly_share)


# ─── 7. The same over seven days, from GA4's daily report ───────────────────

#: The first whole day with our fix for sold-out lines on the site. The days
#: before it held a leak that is known and closed.
WEEK_SINCE = date(2026, 12, 25)
#: Under this part of either bound the week is calm again. In between, an open
#: incident stays open: a week near the bound must not be told every morning.
WEEK_CALM = 0.7


async def read_week(first: date, last: date) -> Tuple[int, int]:
    """The people of `first..last` on Shopify's checkout and on Chekly's, each
    once, from Ukraine and the visitors GA4 could not place."""
    from core import ga4

    if not ga4.configured():
        raise ga4.GA4Unavailable("GA4 is not configured")
    async with httpx.AsyncClient() as client:
        token = await ga4.access_token(client)
        return (await ga4.run_people(client, token, *SHOPIFY_PLACE, first, last,
                                     ga4.SCOPES["ua"]),
                await ga4.run_people(client, token, *CHEKLY_PLACE, first, last,
                                     ga4.SCOPES["ua"]))


def week_verdict(away: int, there: int, *, first: date, last: date,
                 min_people: int, min_share: int) -> Verdict:
    share = 100 * away / max(away, there, 1)
    summary = f"{away} people on Shopify's checkout, {there} on Chekly's ({share:.1f}%)"
    evidence = {"on_shopify": away, "on_chekly": there}
    if away >= min_people and share >= min_share:
        details = [f"{first:%d.%m}-{last:%d.%m}", _fix_line(), "GA4, Ukraine"]
        return Verdict(FAIL, summary, tuple(d for d in details if d), evidence)
    calm = away < WEEK_CALM * min_people or share < WEEK_CALM * min_share
    return Verdict(OK if calm else PENDING, summary, evidence=evidence)


async def judge_week(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    from core.ga4 import GA4Unavailable

    last = datetime.fromtimestamp(now, KYIV).date() - timedelta(days=1)
    first = max(last - timedelta(days=6), WEEK_SINCE)
    if first > last:
        return Verdict(PENDING, f"counts from {WEEK_SINCE:%d.%m.%Y}")
    try:
        away, there = await read_week(first, last)
    except GA4Unavailable as exc:
        return Verdict(UNKNOWN, f"GA4: {exc}")
    return week_verdict(away, there, first=first, last=last,
                        min_people=conf.week_people, min_share=conf.week_share)


# ─── 8. Our fix for sold-out lines on the cart page ─────────────────────────

#: The event the theme's `snippets/ks-zero-lines.liquid` reports a clean-up
#: with: in the page while the snippet is.
ZERO_LINES_MARK = "ks_zero_line_fix"
#: Check 4 reads the page every ten minutes and this one looks two minutes
#: later. An older reading was judged already: two failures must be two pages.
PAGE_FRESH_MINUTES = 5


async def judge_zero_lines(st: Dict[str, Any], now: float, conf: Settings) -> Verdict:
    """The page check 4 read a moment ago. Without one there is no verdict yet:
    that check says itself when it cannot read the page."""
    if not enabled(SCRIPT):
        return Verdict(UNKNOWN, "the Chekly script check is switched off")
    page = _section(SCRIPT.name).get("page")
    if not isinstance(page, dict) or now - page["read_at"] > PAGE_FRESH_MINUTES * 60:
        return Verdict(PENDING, "waits for the Chekly script check to read the cart page")
    if page["zero_lines"]:
        return Verdict(OK, "on the cart page")
    return Verdict(FAIL, "not on the cart page, so Chekly refuses carts with a sold-out product")


# ─── The jobs ───────────────────────────────────────────────────────────────

Judge = Callable[[Dict[str, Any], float, Settings], Awaitable[Verdict]]

JUDGES: Dict[str, Judge] = {
    CART.name: judge_cart,
    PROBE.name: judge_probe,
    ORDERS.name: judge_orders,
    SCRIPT.name: judge_script,
    BEGIN.name: judge_begin,
    CHEKLY.name: judge_chekly,
    WEEK.name: judge_week,
    ZERO_LINES.name: judge_zero_lines,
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
                           SCRIPT.name: conf.script_failures,
                           ZERO_LINES.name: conf.script_failures}.get(check.name, 1),
            blind_minutes=conf.blind_minutes)
    except Exception as exc:  # noqa: BLE001 — never the scheduler's failure
        logger.exception("checkout watch %s could not settle", check.name)
        return {"verdict": verdict.status, "error": type(exc).__name__}
