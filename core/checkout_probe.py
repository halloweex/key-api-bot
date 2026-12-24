"""The checkout probe: does a cart still open the checkout?

What a customer does, without a browser and without ordering. The checkout is
not Shopify's: the theme's «Оформити замовлення» button
(`snippets/ks-checkout-buttons.liquid` in the theme repository) opens
Chekly's, a Next.js page on pay.koreanstory.com.ua, with the cart's token in
the URL, and the page's script then asks Chekly's API for that cart. When the
API fails, the script sends the customer to Shopify's own checkout instead
("Cart data request failed" in Chekly's bundle). So the probe asks, in a
customer's order:

1. **the cart** — one item, kept between runs and made again once a day
   (`CART_TTL_S`), or sooner when the item sells out;
2. **the storefront** — `GET /cart.js` with that cart: the shop answers and
   the cart still holds the item;
3. **the checkout page** — the URL the button builds, answered with a page;
4. **Chekly's cart API** — `checkout/v2/get/<shop>/<token>` answers the cart,
   with the item in it and a checkout id.

A refusal of the probe itself — the shop's 401, 403, 429 or 430, Shopify's
page that checks the browser, a Cloudflare challenge — is not a broken
checkout: customers' browsers pass them. Nor is a search that finds no item.
Both raise `ProbeBlind`, which neither starts nor ends an incident
(`core/checkout_watch.py`). A 429 from Chekly is one: its server answers the
same to customers.

**What it never does.** It enters no name, phone or e-mail, submits nothing,
and never calls Chekly's `begin-checkout` — the request through which the
page has Chekly's server report a started checkout to Meta and Google. No
order, no abandoned-checkout message and no analytics event can come of it,
and no JavaScript runs, so GA4, Meta's pixel and Shopify's own analytics see
no visit.

**What it leaves behind**, measured on 2026-12-10 from this server's address:

- one Shopify cart a day, holding one item, never checked out (at most
  `MAX_NEW_CARTS`, 6, whatever the shop and Chekly answer);
- one Chekly checkout a day, without contacts: Chekly keeps one per cart token
  (the same token answered the same checkout id twice);
- the shop's `products.json` answered this server 429 `local_rate_limited`,
  so the probe never asks it. An item is found once a day through Shopify's
  predictive search, which can leave sold-out products out, and
  `/products/<handle>.js`.

Whether Chekly's own statistics count the daily checkout as an opened one is
not known: its admin is not readable from here.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import httpx

logger = logging.getLogger(__name__)

STORE = "https://koreanstory.com.ua"
#: The storefront's host, as Chekly's `storeName` and the cart cookie's domain.
STORE_HOST = "koreanstory.com.ua"
#: The shop's permanent domain, as the theme passes it (`shop.permanent_domain`).
SHOPIFY_DOMAIN = "qy2jmd-ui.myshopify.com"
CHECKOUT_PAGE = "https://pay.koreanstory.com.ua/checkout"
CHEKLY_CART_API = "https://api.chekly-app.com/checkout/v2/get"

USER_AGENT = "KoreanStory-CheckoutProbe/1.0 (uptime check; one item in a cart, never an order)"
TIMEOUT_S = 20.0
#: How long one cart is used before a new one is made.
CART_TTL_S = 24 * 3600
#: Words the predictive search is asked, in turn, for products in stock.
SEARCH_TERMS: Tuple[str, ...] = ("cream", "serum", "toner")
#: Products tried per word before the next one.
TRIES_PER_TERM = 3

#: New carts in any 24 hours, whatever the shop and Chekly answer.
MAX_NEW_CARTS = 6
#: How the shop turns a robot away: 430 is Shopify's own code for it.
REFUSALS = (401, 403, 429, 430)
#: The title of Shopify's page that checks the browser.
CHALLENGE_TITLE = "Verifying your connection"
NO_CART = "сайт не создал корзину"

# The steps, as an alert names them.
FIND = "поиск товара"
ADD = "добавление в корзину"
CART = "корзина на сайте"
PAGE = "страница Chekly"
API = "сервер Chekly"


class ProbeFailed(Exception):
    """A step a customer takes failed."""

    def __init__(self, step: str, what: str) -> None:
        super().__init__(f"{step}: {what}")
        self.step = step
        self.what = what


class ProbeBlind(Exception):
    """The shop or Chekly refused the probe itself, not the customers."""

    def __init__(self, step: str, what: str) -> None:
        super().__init__(f"{step}: {what}")
        self.step = step
        self.what = what


def client() -> httpx.AsyncClient:
    """The probe's own client: its User-Agent, its cookie jar, its timeout."""
    return httpx.AsyncClient(
        timeout=TIMEOUT_S,
        headers={"User-Agent": USER_AGENT},
        follow_redirects=False,
    )


def _refused_as_a_bot(step: str, response: httpx.Response) -> Optional[str]:
    """Why the answer says nothing of what customers get, or None."""
    code = response.status_code
    if code == 403 and response.headers.get("cf-mitigated", "").lower() == "challenge":
        return "сайт просит бота пройти проверку"
    if step in (PAGE, API):
        # One request in ten minutes is no flood. A Chekly that answers 429 to
        # it answers customers so too, and sends them to Shopify's checkout.
        return None
    if CHALLENGE_TITLE in response.text[:4000]:
        return "сайт просит бота пройти проверку"
    if code in REFUSALS:
        return f"ответ с кодом {code}, сайт не пускает бота"
    return None


async def _ask(http: httpx.AsyncClient, step: str, method: str, url: str,
               **kwargs: Any) -> httpx.Response:
    try:
        response = await http.request(method, url, **kwargs)
    except httpx.TimeoutException:
        raise ProbeFailed(step, f"нет ответа за {int(TIMEOUT_S)} секунд") from None
    except httpx.HTTPError as exc:
        raise ProbeFailed(step, f"нет связи ({type(exc).__name__})") from None
    refused = _refused_as_a_bot(step, response)
    if refused:
        raise ProbeBlind(step, refused)
    return response


def _json(step: str, response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        raise ProbeFailed(step, f"непонятный ответ с кодом {response.status_code}") from None


async def _cart(http: httpx.AsyncClient) -> Dict[str, Any]:
    response = await _ask(http, CART, "GET", f"{STORE}/cart.js",
                          headers={"Accept": "application/json"})
    if response.status_code != 200:
        raise ProbeFailed(CART, f"ответ с кодом {response.status_code}")
    body = _json(CART, response)
    if not isinstance(body, dict):
        raise ProbeFailed(CART, "пришла не корзина")
    return body


def _holds(cart: Dict[str, Any], variant_id: int) -> bool:
    return any(str(item.get("variant_id") or item.get("id")) == str(variant_id)
               for item in cart.get("items") or [] if isinstance(item, dict))


async def _handles(http: httpx.AsyncClient, term: str) -> List[str]:
    """Products in stock whose title matches `term`, by Shopify's predictive
    search: one small request, where `products.json` answers this server 429."""
    response = await _ask(http, FIND, "GET", f"{STORE}/search/suggest.json", params={
        "q": term,
        "resources[type]": "product",
        "resources[limit]": "10",
        "resources[options][unavailable_products]": "hide",
    })
    if response.status_code != 200:
        # The search is not the checkout: without an item there is no look.
        raise ProbeBlind(FIND, f"поиск ответил кодом {response.status_code}")
    body = _json(FIND, response)
    products = (((body or {}).get("resources") or {}).get("results") or {}).get("products") or []
    return [p["handle"] for p in products
            if isinstance(p, dict) and p.get("handle") and p.get("available", True)]


async def _variant(http: httpx.AsyncClient, handle: str) -> Optional[Tuple[int, str]]:
    response = await _ask(http, FIND, "GET", f"{STORE}/products/{quote(handle)}.js")
    if response.status_code != 200:
        return None
    product = _json(FIND, response)
    for variant in (product or {}).get("variants") or []:
        if isinstance(variant, dict) and variant.get("available") and variant.get("id"):
            return int(variant["id"]), str(product.get("title") or handle)
    return None


async def new_cart(state: Dict[str, Any], http: httpx.AsyncClient, *,
                   now: float) -> Dict[str, Any]:
    """A fresh cart holding one item in stock. Kept in `state["cart"]` from the
    add on: a reading that fails after it must not leave a cart behind on
    every run."""
    http.cookies.clear()
    tried = 0
    for term in SEARCH_TERMS:
        for handle in (await _handles(http, term))[:TRIES_PER_TERM]:
            found = await _variant(http, handle)
            if found is None:
                continue
            variant_id, title = found
            tried += 1
            response = await _ask(
                http, ADD, "POST", f"{STORE}/cart/add.js",
                json={"items": [{"id": variant_id, "quantity": 1}]},
                headers={"Accept": "application/json"},
            )
            if response.status_code == 422:
                # Sold out between the search and the add: the next product.
                continue
            if response.status_code != 200:
                raise ProbeFailed(ADD, f"ответ с кодом {response.status_code}")
            state["made"] = [*_made(state, now), now]
            cookie = http.cookies.get("cart", domain=STORE_HOST) or http.cookies.get("cart")
            if not cookie:
                raise ProbeFailed(ADD, NO_CART)
            state["cart"] = {"cookie": cookie, "variant_id": variant_id,
                             "title": title[:80], "created_at": now}
            return state["cart"]
    if tried:
        raise ProbeFailed(ADD, f"не добавился ни один из {tried} товаров, которые есть в наличии")
    raise ProbeBlind(FIND, "не нашлось товара в наличии")


def _made(state: Dict[str, Any], now: float) -> List[float]:
    """When the carts of the last 24 hours were made."""
    return [t for t in state.get("made") or [] if now - t < 24 * 3600]


async def probe(state: Dict[str, Any], http: httpx.AsyncClient, *,
                now: Optional[float] = None) -> Dict[str, Any]:
    """One pass over the four steps. Returns what an alert or the job's
    history says; raises `ProbeFailed` or `ProbeBlind`. Keeps the cart in
    `state["cart"]` for the next run."""
    now = time.time() if now is None else now
    started = time.perf_counter()
    kept = state.get("cart") if isinstance(state.get("cart"), dict) else None
    may_make = len(_made(state, now)) < MAX_NEW_CARTS
    if kept is None and not may_make:
        # Every add of today was answered, and no answer brought a cart.
        raise ProbeFailed(ADD, NO_CART)
    fresh = False
    if kept is None or may_make and (
            kept.get("renew") or now - float(kept.get("created_at") or 0) > CART_TTL_S):
        try:
            kept, fresh = await new_cart(state, http, now=now), True
        except ProbeBlind:
            # No item to be found now. The old cart still shows whether the
            # checkout opens; the next run looks for an item again.
            if kept is None:
                raise
    if not fresh:
        http.cookies.clear()
        http.cookies.set("cart", kept["cookie"], domain=STORE_HOST)
    cart = await _cart(http)
    if not _holds(cart, kept["variant_id"]) and not fresh and may_make:
        # Expired or emptied since yesterday: a cart of today's, once.
        kept, fresh = await new_cart(state, http, now=now), True
        cart = await _cart(http)
    if not _holds(cart, kept["variant_id"]):
        raise ProbeFailed(CART, "корзина пуста, хотя товар в неё добавлен")
    token = cart.get("token")
    if not isinstance(token, str) or not token:
        raise ProbeFailed(CART, "у корзины нет номера")
    # The shop's cookies stay the shop's. A browser keeps a cookie set
    # without a Domain to its own host; Python's jar would also send it to
    # pay.koreanstory.com.ua. Chekly reads the cart from the URL alone.
    http.cookies.clear()

    # The URL the theme's button builds, without its tracking parameters.
    page = await _ask(http, PAGE, "GET", CHECKOUT_PAGE, params={
        "storeName": STORE_HOST, "cartToken": token, "curRate": "1.0",
        "theme": "chekly", "shopifyDomain": SHOPIFY_DOMAIN,
    }, headers={"Accept": "text/html"}, follow_redirects=True)
    if page.url.host != httpx.URL(CHECKOUT_PAGE).host:
        raise ProbeFailed(PAGE, f"покупателя уводит на {page.url.host}")
    if page.status_code != 200:
        raise ProbeFailed(PAGE, f"ответ с кодом {page.status_code}")
    if "<html" not in page.text[:4000].lower():
        raise ProbeFailed(PAGE, "вместо страницы пришёл пустой ответ")

    api = await _ask(http, API, "GET",
                     f"{CHEKLY_CART_API}/{SHOPIFY_DOMAIN}/{quote(token, safe='')}",
                     headers={"Accept": "application/json"})
    if api.status_code != 200:
        raise ProbeFailed(API, f"ответ с кодом {api.status_code}")
    checkout = _json(API, api)
    if not isinstance(checkout, dict):
        raise ProbeFailed(API, "пришло не оформление заказа")
    if checkout.get("message") == "redirect":
        raise ProbeFailed(API, "отправляет покупателей на Shopify, где только PayPal")
    items = [item for item in ((checkout.get("cart") or {}).get("items") or [])
             if isinstance(item, dict)
             and str(item.get("variant_id")) == str(kept["variant_id"])]
    if not items:
        raise ProbeFailed(API, "в оформлении нет товара из корзины")
    if not checkout.get("id"):
        raise ProbeFailed(API, "у оформления нет номера")
    if items[0].get("availableForSale") is False:
        # The item sold out: not the checkout's fault. A new cart next run.
        kept["renew"] = True

    return {
        "item": kept["title"],
        "new_cart": fresh,
        "cart_age_h": round((now - float(kept["created_at"])) / 3600, 1),
        "seconds": round(time.perf_counter() - started, 1),
    }
