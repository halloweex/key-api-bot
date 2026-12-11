"""The checkout probe (`core/checkout_probe.py`) against a fake shop and a fake
Chekly (`httpx.MockTransport`). Every value is invented."""
from __future__ import annotations

from typing import Callable, Dict, List, Optional
from urllib.parse import quote

import httpx
import pytest

from core import checkout_probe as cp
from core import checkout_watch as cw

TOKEN = "tok123?key=abc"
COOKIE = quote(TOKEN, safe="")
NOW = 1_800_000_000.0


def _wire_path(request: httpx.Request) -> str:
    """The path as it went on the wire: `url.path` is decoded, and the cart's
    token travels percent-encoded."""
    return request.url.raw_path.decode().split("?", 1)[0]


class FakeShop:
    """The storefront, Chekly's page and Chekly's API, as the probe meets them."""

    def __init__(self) -> None:
        self.requests: List[httpx.Request] = []
        self.in_stock = True
        self.cart_items: List[int] = []
        self.override: Dict[str, Callable[[httpx.Request], Optional[httpx.Response]]] = {}

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        key = f"{request.method} {request.url.host}{_wire_path(request)}"
        for prefix, respond in self.override.items():
            if key.startswith(prefix):
                answer = respond(request)
                if answer is not None:
                    return answer
        host, path = request.url.host, _wire_path(request)
        if host == "koreanstory.com.ua":
            if path == "/search/suggest.json":
                return httpx.Response(200, json={"resources": {"results": {"products": [
                    {"handle": "a-cream", "available": True}]}}})
            if path == "/products/a-cream.js":
                return httpx.Response(200, json={"title": "A cream", "variants": [
                    {"id": 111, "available": self.in_stock}]})
            if path == "/cart/add.js":
                self.cart_items = [111]
                return httpx.Response(200, json={"items": [{"id": 111}]},
                                      headers={"Set-Cookie": f"cart={COOKIE}; path=/"})
            if path == "/cart.js":
                holds = f"cart={COOKIE}" in request.headers.get("cookie", "")
                items = [{"id": v, "variant_id": v} for v in self.cart_items] if holds else []
                return httpx.Response(200, json={"token": TOKEN if holds else "other",
                                                 "items": items, "item_count": len(items)})
        if host == "pay.koreanstory.com.ua" and path == "/checkout":
            return httpx.Response(200, text="<!DOCTYPE html><html><title>Checkout</title></html>",
                                  headers={"content-type": "text/html"})
        if host == "api.chekly-app.com" and path == (
                f"/checkout/v2/get/qy2jmd-ui.myshopify.com/{quote(TOKEN, safe='')}"):
            return httpx.Response(200, json={"id": "c1", "cart": {"items": [
                {"variant_id": "111", "availableForSale": self.in_stock}]}})
        return httpx.Response(404, json={"error": key})

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handler),
                                 headers={"User-Agent": cp.USER_AGENT})

    def paths(self) -> List[str]:
        return [f"{r.method} {r.url.host}{_wire_path(r)}" for r in self.requests]


@pytest.fixture
def shop() -> FakeShop:
    return FakeShop()


async def _probe(shop: FakeShop, state: dict, now: float = NOW) -> dict:
    async with shop.client() as http:
        return await cp.probe(state, http, now=now)


class TestTheHappyPath:
    @pytest.mark.asyncio
    async def test_a_first_run_makes_a_cart_and_reaches_chekly(self, shop):
        state: dict = {}
        result = await _probe(shop, state)
        assert result["new_cart"] is True and result["item"] == "A cream"
        assert state["cart"]["variant_id"] == 111 and state["cart"]["cookie"] == COOKIE
        assert shop.paths() == [
            "GET koreanstory.com.ua/search/suggest.json",
            "GET koreanstory.com.ua/products/a-cream.js",
            "POST koreanstory.com.ua/cart/add.js",
            "GET koreanstory.com.ua/cart.js",
            "GET koreanstory.com.ua/cart.js",
            "GET pay.koreanstory.com.ua/checkout",
            f"GET api.chekly-app.com/checkout/v2/get/qy2jmd-ui.myshopify.com/{quote(TOKEN, safe='')}",
        ]

    @pytest.mark.asyncio
    async def test_the_checkout_url_is_the_one_the_theme_s_button_builds(self, shop):
        await _probe(shop, {})
        (page,) = [r for r in shop.requests if r.url.host == "pay.koreanstory.com.ua"]
        assert dict(page.url.params) == {
            "storeName": "koreanstory.com.ua", "cartToken": TOKEN, "curRate": "1.0",
            "theme": "chekly", "shopifyDomain": "qy2jmd-ui.myshopify.com"}

    @pytest.mark.asyncio
    async def test_the_next_run_keeps_the_cart_and_asks_three_things(self, shop):
        state: dict = {}
        await _probe(shop, state)
        shop.requests.clear()
        result = await _probe(shop, state, now=NOW + 600)
        assert result["new_cart"] is False
        assert [r.url.host for r in shop.requests] == [
            "koreanstory.com.ua", "pay.koreanstory.com.ua", "api.chekly-app.com"]

    @pytest.mark.asyncio
    async def test_a_day_old_cart_is_made_again(self, shop):
        state: dict = {}
        await _probe(shop, state)
        shop.requests.clear()
        await _probe(shop, state, now=NOW + cp.CART_TTL_S + 60)
        assert "POST koreanstory.com.ua/cart/add.js" in shop.paths()
        assert state["cart"]["created_at"] == NOW + cp.CART_TTL_S + 60

    @pytest.mark.asyncio
    async def test_an_emptied_cart_is_made_again_once(self, shop):
        state: dict = {}
        await _probe(shop, state)
        shop.cart_items = []  # the shop dropped the cart
        result = await _probe(shop, state, now=NOW + 600)
        assert result["new_cart"] is True


class TestWhatItNeverDoes:
    @pytest.mark.asyncio
    async def test_the_shop_s_cookie_never_reaches_chekly(self, shop):
        state: dict = {}
        await _probe(shop, state)
        await _probe(shop, state, now=NOW + 600)
        for request in shop.requests:
            if request.url.host != "koreanstory.com.ua":
                assert "cookie" not in request.headers, request.url

    @pytest.mark.asyncio
    async def test_no_begin_checkout_no_contact_details_no_write_to_chekly(self, shop):
        await _probe(shop, {})
        for request in shop.requests:
            assert "begin-checkout" not in request.url.path
            if request.url.host != "koreanstory.com.ua":
                assert request.method == "GET"
            body = request.content.decode()
            for field in ("email", "phone", "user_name", "LastName"):
                assert field not in body and field not in str(request.url)

    @pytest.mark.asyncio
    async def test_it_says_who_it_is(self, shop):
        await _probe(shop, {})
        assert {r.headers["user-agent"] for r in shop.requests} == {cp.USER_AGENT}


class TestFailures:
    @pytest.mark.asyncio
    async def test_chekly_s_api_failing_is_a_failed_checkout(self, shop):
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(
            500, json={"statusCode": 500, "message": "Internal server error"})
        with pytest.raises(cp.ProbeFailed) as raised:
            await _probe(shop, {})
        assert raised.value.step == cp.API and raised.value.what == "answered 500"

    @pytest.mark.asyncio
    async def test_a_redirect_to_shopify_s_checkout_is_a_failure(self, shop):
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(
            200, json={"message": "redirect", "url": "koreanstory.com.ua/checkout"})
        with pytest.raises(cp.ProbeFailed, match="Shopify's checkout"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_a_checkout_without_the_item_is_a_failure(self, shop):
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(
            200, json={"id": "c1", "cart": {"items": []}})
        with pytest.raises(cp.ProbeFailed, match="without the cart's item"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_the_page_sent_elsewhere_is_a_failure(self, shop):
        shop.override["GET pay.koreanstory.com.ua"] = lambda _r: httpx.Response(
            302, headers={"location": "https://koreanstory.com.ua/checkout"})
        shop.override["GET koreanstory.com.ua/checkout"] = lambda _r: httpx.Response(
            200, text="<html></html>")
        with pytest.raises(cp.ProbeFailed) as raised:
            await _probe(shop, {})
        assert raised.value.step == cp.PAGE and "koreanstory.com.ua" in raised.value.what

    @pytest.mark.asyncio
    async def test_a_page_that_is_not_a_page_is_a_failure(self, shop):
        shop.override["GET pay.koreanstory.com.ua"] = lambda _r: httpx.Response(
            200, text="Application error")
        with pytest.raises(cp.ProbeFailed, match="without a page"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_no_answer_is_a_failure(self, shop):
        def timeout(request):
            raise httpx.ReadTimeout("slow", request=request)

        shop.override["GET pay.koreanstory.com.ua"] = timeout
        with pytest.raises(cp.ProbeFailed, match="no answer in 20 s"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_a_sold_out_item_is_tried_no_more_and_the_next_run_makes_a_new_cart(self, shop):
        state: dict = {}
        await _probe(shop, state)
        shop.in_stock = False  # sold out since: Chekly says so
        await _probe(shop, state, now=NOW + 600)
        assert state["cart"]["renew"] is True
        shop.in_stock = True
        shop.requests.clear()
        result = await _probe(shop, state, now=NOW + 1200)
        assert result["new_cart"] is True


class TestTheProbeRefused:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", [
        httpx.Response(429, text="local_rate_limited"),
        httpx.Response(403, headers={"cf-mitigated": "challenge"}, text="Just a moment"),
    ])
    async def test_a_rate_limit_or_a_challenge_is_blindness_not_a_broken_checkout(
            self, shop, answer):
        shop.override["GET koreanstory.com.ua/cart.js"] = lambda _r: answer
        state: dict = {"cart": {"cookie": COOKIE, "variant_id": 111, "title": "A cream",
                                "created_at": NOW}}
        with pytest.raises(cp.ProbeBlind):
            await _probe(shop, state, now=NOW + 60)

    @pytest.mark.asyncio
    async def test_no_product_in_stock_found_is_blindness(self, shop):
        shop.override["GET koreanstory.com.ua/search"] = lambda _r: httpx.Response(
            200, json={"resources": {"results": {"products": []}}})
        with pytest.raises(cp.ProbeBlind, match="no product in stock"):
            await _probe(shop, {})


class TestTheCheckOverTheProbe:
    @pytest.fixture(autouse=True)
    def _clean(self, monkeypatch):
        monkeypatch.setenv("KS_CHECKOUT_WATCH_PROBE", "on")
        monkeypatch.delenv("KS_CHECKOUT_ALERT_RECIPIENTS", raising=False)
        cw.reset_state()
        yield
        cw.reset_state()

    @pytest.mark.asyncio
    async def test_two_failed_probes_make_one_alert_and_a_working_one_the_recovery(
            self, shop, monkeypatch):
        sent: List[str] = []

        async def transport(text, parse_mode="HTML", *, chat_ids=None, **_):
            sent.append(text)
            return 1

        monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", transport)
        monkeypatch.setenv("KS_CHECKOUT_ALERT_RECIPIENTS", "333")
        monkeypatch.setattr(cp, "client", shop.client)
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(503)
        first = await cw.run(cw.PROBE, now=NOW)
        second = await cw.run(cw.PROBE, now=NOW + 600)
        assert (first["verdict"], second["verdict"]) == ("fail", "fail")
        assert len(sent) == 1
        assert sent[0].splitlines()[0] == (
            "🛒 Checkout: the checkout does not open: Chekly cart API answered 503")
        assert sent[0].splitlines()[1] == "2 probes in a row · item: A cream"
        shop.override.clear()
        assert (await cw.run(cw.PROBE, now=NOW + 1200))["verdict"] == "ok"
        assert len(sent) == 2 and sent[1].startswith("✅ Checkout works again")

    @pytest.mark.asyncio
    async def test_a_refused_probe_is_no_verdict(self, shop, monkeypatch):
        monkeypatch.setattr(cp, "client", shop.client)
        shop.override["GET koreanstory.com.ua/search"] = lambda _r: httpx.Response(429)
        result = await cw.run(cw.PROBE, now=NOW)
        assert result["verdict"] == "unknown" and "429" in result["summary"]
