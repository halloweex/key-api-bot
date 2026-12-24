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
        assert raised.value.step == cp.API and raised.value.what == "ответ с кодом 500"

    @pytest.mark.asyncio
    async def test_a_redirect_to_shopify_s_checkout_is_a_failure(self, shop):
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(
            200, json={"message": "redirect", "url": "koreanstory.com.ua/checkout"})
        with pytest.raises(cp.ProbeFailed, match="отправляет покупателей на Shopify"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_a_checkout_without_the_item_is_a_failure(self, shop):
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(
            200, json={"id": "c1", "cart": {"items": []}})
        with pytest.raises(cp.ProbeFailed, match="нет товара из корзины"):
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
        with pytest.raises(cp.ProbeFailed, match="пустой ответ"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_no_answer_is_a_failure(self, shop):
        def timeout(request):
            raise httpx.ReadTimeout("slow", request=request)

        shop.override["GET pay.koreanstory.com.ua"] = timeout
        with pytest.raises(cp.ProbeFailed, match="нет ответа за 20 секунд"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_an_item_that_sold_out_is_no_failure_and_the_next_run_makes_a_new_cart(
            self, shop):
        state: dict = {}
        await _probe(shop, state)
        shop.in_stock = False  # sold out since: Chekly says so
        await _probe(shop, state, now=NOW + 600)
        assert state["cart"]["renew"] is True
        shop.in_stock = True
        shop.requests.clear()
        result = await _probe(shop, state, now=NOW + 1200)
        assert result["new_cart"] is True


def _own_cart() -> dict:
    """What the state keeps of a cart the shop knows."""
    return {"cart": {"cookie": COOKIE, "variant_id": 111, "title": "A cream",
                     "created_at": NOW}}


CHECKS_THE_BROWSER = "<html><title>Verifying your connection...</title></html>"


class TestTheProbeRefused:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("path", ["cart.js", "cart/add.js", "search"])
    @pytest.mark.parametrize("answer", [
        httpx.Response(401), httpx.Response(403), httpx.Response(429, text="local_rate_limited"),
        httpx.Response(430), httpx.Response(200, text=CHECKS_THE_BROWSER),
        httpx.Response(429, text=CHECKS_THE_BROWSER),
        httpx.Response(403, headers={"cf-mitigated": "challenge"}, text="Just a moment"),
    ], ids=["401", "403", "429", "430", "a check of the browser", "the same with 429",
            "a challenge"])
    async def test_a_shop_that_turns_the_probe_away_is_not_a_broken_checkout(
            self, shop, answer, path):
        shop.override[f"POST koreanstory.com.ua/{path}"] = lambda _r: answer
        shop.override[f"GET koreanstory.com.ua/{path}"] = lambda _r: answer
        with pytest.raises(cp.ProbeBlind):
            await _probe(shop, _own_cart() if path == "cart.js" else {}, now=NOW + 60)

    @pytest.mark.asyncio
    async def test_a_shop_that_is_down_is_a_failure(self, shop):
        shop.override["GET koreanstory.com.ua/cart.js"] = lambda _r: httpx.Response(503)
        with pytest.raises(cp.ProbeFailed, match="ответ с кодом 503"):
            await _probe(shop, _own_cart(), now=NOW + 60)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("host", ["pay.koreanstory.com.ua", "api.chekly-app.com"])
    async def test_chekly_answering_429_answers_customers_so_too(self, shop, host):
        # One request in ten minutes is no flood of ours.
        shop.override[f"GET {host}"] = lambda _r: httpx.Response(429)
        with pytest.raises(cp.ProbeFailed, match="ответ с кодом 429"):
            await _probe(shop, {})
        shop.override[f"GET {host}"] = lambda _r: httpx.Response(
            403, headers={"cf-mitigated": "challenge"})
        with pytest.raises(cp.ProbeBlind):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_a_search_that_fails_leaves_yesterday_s_cart_to_look_with(self, shop):
        shop.cart_items = [111]
        shop.override["GET koreanstory.com.ua/search"] = lambda _r: httpx.Response(500)
        state = _own_cart()
        result = await _probe(shop, state, now=NOW + cp.CART_TTL_S + 600)
        assert result["new_cart"] is False and result["cart_age_h"] == 24.2
        shop.override.clear()
        result = await _probe(shop, state, now=NOW + cp.CART_TTL_S + 1200)
        assert result["new_cart"] is True
        # With no cart at all there is nothing to look with.
        shop.override["GET koreanstory.com.ua/search"] = lambda _r: httpx.Response(500)
        with pytest.raises(cp.ProbeBlind, match="поиск ответил кодом 500"):
            await _probe(shop, {})

    @pytest.mark.asyncio
    async def test_no_product_in_stock_found_is_blindness(self, shop):
        shop.override["GET koreanstory.com.ua/search"] = lambda _r: httpx.Response(
            200, json={"resources": {"results": {"products": []}}})
        with pytest.raises(cp.ProbeBlind, match="не нашлось товара в наличии"):
            await _probe(shop, {})


class TestHowManyCartsItLeaves:
    async def _a_day(self, shop: FakeShop, state: dict) -> int:
        """The adds of 144 runs, whatever they say."""
        shop.requests.clear()
        for step in range(144):
            try:
                await _probe(shop, state, now=NOW + 600 * step)
            except (cp.ProbeFailed, cp.ProbeBlind):
                pass
        return shop.paths().count("POST koreanstory.com.ua/cart/add.js")

    @pytest.mark.asyncio
    async def test_one_a_day_however_the_shop_answers_after_the_add(self, shop):
        assert await self._a_day(shop, {}) == 1
        for status in (429, 503):
            shop.override["GET koreanstory.com.ua/cart.js"] = lambda _r, s=status: httpx.Response(s)
            assert await self._a_day(shop, {}) == 1

    @pytest.mark.asyncio
    async def test_a_few_when_each_cart_turns_out_useless(self, shop):
        # Chekly calls the item sold out while the shop sells it.
        shop.override["GET api.chekly-app.com"] = lambda _r: httpx.Response(200, json={
            "id": "c1", "cart": {"items": [{"variant_id": "111", "availableForSale": False}]}})
        state: dict = {}
        assert await self._a_day(shop, state) == cp.MAX_NEW_CARTS
        assert (await _probe(shop, state, now=NOW + 86_300))["new_cart"] is False
        assert (await _probe(shop, state, now=NOW + 86_400))["new_cart"] is True
        # The cart loses its item, or never comes back from the add.
        shop.override = {"GET koreanstory.com.ua/cart.js": lambda _r: httpx.Response(
            200, json={"token": TOKEN, "items": []})}
        assert await self._a_day(shop, {}) == cp.MAX_NEW_CARTS
        shop.override = {"POST koreanstory.com.ua/cart/add.js": lambda _r: httpx.Response(
            200, json={"items": [{"id": 111}]})}
        state = {}
        assert await self._a_day(shop, state) == cp.MAX_NEW_CARTS
        with pytest.raises(cp.ProbeFailed, match="сайт не создал корзину"):
            await _probe(shop, state, now=NOW + 86_300)


class TestTheCheckOverTheProbe:
    @pytest.fixture(autouse=True)
    def _clean(self, monkeypatch):
        monkeypatch.setenv("KS_CHECKOUT_WATCH_PROBE", "on")
        monkeypatch.delenv("KS_CHECKOUT_ALERT_RECIPIENTS", raising=False)
        cw.reset_state()
        yield
        cw.reset_state()

    @pytest.mark.asyncio
    async def test_two_failed_probes_make_one_alert_and_three_working_ones_the_recovery(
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
            "🛒 Пробная корзина: не открывается (сервер Chekly: ответ с кодом 503)")
        assert sent[0].splitlines()[1] == "2 проверки подряд · товар: A cream"
        shop.override.clear()
        for step in range(2, 5):
            assert len(sent) == 1
            assert (await cw.run(cw.PROBE, now=NOW + 600 * step))["verdict"] == "ok"
        assert sent[1:] == ["✅ Пробная корзина: снова в порядке, корзина открывается в Chekly. "
                            "Не работало 20 мин"]

    @pytest.mark.asyncio
    async def test_a_refused_probe_is_no_verdict(self, shop, monkeypatch):
        monkeypatch.setattr(cp, "client", shop.client)
        shop.override["GET koreanstory.com.ua/search"] = lambda _r: httpx.Response(429)
        result = await cw.run(cw.PROBE, now=NOW)
        assert result["verdict"] == "unknown" and "429" in result["summary"]
