"""
Unified async HTTP client for KeyCRM API.

Provides a single async-first client for both bot and web services.
Supports connection pooling, parallel pagination, and proper error handling.

Features:
- Connection pooling with httpx
- Exponential backoff retry (3 attempts)
- Circuit breaker (opens after 5 failures in 60s)
- Request correlation IDs for tracing
"""
import asyncio
import threading
import os
from typing import Dict, List, Any, Optional, AsyncGenerator

import httpx

from core import keycrm_meter
from core.exceptions import (
    KeyCRMAPIError, KeyCRMConnectionError, KeyCRMDataError, KeyCRMTruncated,
)
from core.models import Buyer
from core.observability import get_logger, get_correlation_id, Timer
from core.resilience import (
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitOpenError,
    RetryConfig,
    retry_with_backoff,
)

logger = get_logger(__name__)

# Configuration
KEYCRM_BASE_URL = os.getenv("KEYCRM_BASE_URL", "https://openapi.keycrm.app/v1")
KEYCRM_API_KEY = os.getenv("KEYCRM_API_KEY", "")
REQUEST_TIMEOUT = 30.0
MAX_CONCURRENT_REQUESTS = 5

# The most this process sends in any 60 seconds. KeyCRM's pages say 20 and 60 a
# minute, its answers 120 (`X-RateLimit-Limit`), for the key: the bot and
# `ks-tg-bot` ask on it too and took up to 22. Unheld, the 05:30 reconciliation
# asks some 110 a minute, and in the night of 2026-12-25 KeyCRM refused one.
MAX_REQUESTS_60S = 90

# Resilience configuration
RETRY_CONFIG = RetryConfig(
    max_attempts=3,
    base_delay=1.0,
    max_delay=30.0,
    exponential_base=2.0
)

# Upper bound on how long we will honour a server's Retry-After. Long enough to
# ride out a rate-limit window, short enough that a hostile value cannot park a
# scheduler job for an hour.
MAX_RETRY_AFTER_SECONDS = 60.0


def _retry_after_seconds(response) -> float:
    """Parse a Retry-After header into seconds, clamped and defaulted.

    Only the delta-seconds form is handled; the HTTP-date form is rare in
    practice and not worth the parsing surface. Anything unusable falls back to
    a small delay so the caller still backs off.
    """
    raw = None
    try:
        raw = response.headers.get("Retry-After")
    except Exception:
        pass
    try:
        if raw is not None:
            return max(0.0, min(float(raw), MAX_RETRY_AFTER_SECONDS))
    except (TypeError, ValueError):
        pass
    return 5.0


CIRCUIT_BREAKER_CONFIG = CircuitBreakerConfig(
    failure_threshold=5,
    recovery_timeout=60.0,
    half_open_requests=1
)

# Global circuit breaker instance
_circuit_breaker = CircuitBreaker(config=CIRCUIT_BREAKER_CONFIG)


class KeyCRMClient:
    """
    Unified async HTTP client for KeyCRM API.

    Usage:
        async with KeyCRMClient() as client:
            orders = await client.get_orders(params)

        # Or with manual lifecycle:
        client = KeyCRMClient()
        await client.connect()
        try:
            orders = await client.get_orders(params)
        finally:
            await client.close()
    """

    def __init__(
        self,
        api_key: str = None,
        base_url: str = None,
        timeout: float = REQUEST_TIMEOUT
    ):
        """
        Initialize KeyCRM client.

        Args:
            api_key: KeyCRM API key (defaults to KEYCRM_API_KEY env var)
            base_url: API base URL (defaults to KEYCRM_BASE_URL env var)
            timeout: Request timeout in seconds
        """
        self.api_key = api_key or KEYCRM_API_KEY
        self.base_url = base_url or KEYCRM_BASE_URL
        self.timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

        if not self.api_key:
            raise ValueError("KEYCRM_API_KEY is required")

    @property
    def headers(self) -> Dict[str, str]:
        """Request headers with auth."""
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    async def connect(self) -> None:
        """Create HTTP client with connection pooling."""
        if self._client is None:
            self._client = httpx.AsyncClient(
                headers=self.headers,
                timeout=self.timeout,
                limits=httpx.Limits(
                    max_keepalive_connections=10,
                    max_connections=20,
                )
            )

    async def close(self) -> None:
        """Close HTTP client."""
        if self._client:
            await self._client.aclose()
            self._client = None

    async def __aenter__(self) -> "KeyCRMClient":
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    async def _request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Make HTTP request to KeyCRM API with retry and circuit breaker.

        Args:
            method: HTTP method (GET, POST, PUT, DELETE)
            endpoint: API endpoint (without base URL)
            params: Query parameters
            json: JSON body for POST/PUT

        Returns:
            API response as dict

        Raises:
            KeyCRMConnectionError: Network/timeout errors
            KeyCRMAPIError: API returned error response
            CircuitOpenError: Circuit breaker is open
        """
        # Check circuit breaker
        if not await _circuit_breaker.can_execute():
            raise CircuitOpenError(
                f"Circuit breaker is open, request to {endpoint} rejected"
            )

        try:
            # Use retry with exponential backoff
            result = await retry_with_backoff(
                self._do_request,
                method, endpoint, params, json,
                config=RETRY_CONFIG,
                retryable_exceptions=(KeyCRMConnectionError, httpx.RequestError),
            )
            await _circuit_breaker.record_success()
            return result

        except KeyCRMAPIError as e:
            # A 4xx is the server answering clearly, not the server being down.
            # Counting it as a breaker failure meant a handful of 404s — a gap
            # backfill walking ids KeyCRM no longer has — could open the circuit
            # and reject everything else for a minute, the incremental sync
            # included. Transient statuses (429, 5xx) are raised as
            # KeyCRMConnectionError and still count.
            if e.status_code is None or e.status_code >= 500:
                await _circuit_breaker.record_failure()
            raise

        except KeyCRMConnectionError:
            await _circuit_breaker.record_failure()
            raise

    async def _wait_for_room(self) -> None:
        """Hold a request back while `MAX_REQUESTS_60S` have left in the last
        60 seconds. A limit and not a lock: after a minute it goes anyway.

        The caller counts its request before it awaits anything, so requests
        that wait together pass one by one.
        """
        for _ in range(60):
            if keycrm_meter.METER.sent_60s() < MAX_REQUESTS_60S:
                return
            await asyncio.sleep(1)

    async def _do_request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Execute a single HTTP request (called by retry wrapper)."""
        if not self._client:
            await self.connect()

        url = f"{self.base_url}/{endpoint}"

        # Add correlation ID to request headers
        request_headers = {}
        correlation_id = get_correlation_id()
        if correlation_id:
            request_headers["X-Request-ID"] = correlation_id

        try:
            await self._wait_for_room()
            keycrm_meter.METER.sent()
            with Timer(f"keycrm_{endpoint}", logger):
                response = await self._client.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json,
                    headers=request_headers if request_headers else None,
                )
            keycrm_meter.METER.answered(response.status_code, response.headers)

            # Handle HTTP errors
            if response.status_code >= 400:
                error_text = response.text[:500]
                logger.error(
                    f"API error {response.status_code}: {error_text}",
                    extra={"endpoint": endpoint, "status_code": response.status_code}
                )
                # 429 and 5xx are transient. Raised as KeyCRMAPIError they were
                # not in retryable_exceptions, so a single rate-limit reply
                # anywhere in a long pagination aborted the whole job — this is
                # what killed most reconciliation runs. Raise the retryable type
                # instead and let the caller's backoff handle it.
                if response.status_code == 429 or response.status_code >= 500:
                    raise KeyCRMConnectionError(
                        f"API returned {response.status_code}",
                        retry_after=_retry_after_seconds(response),
                    )
                raise KeyCRMAPIError(
                    f"API returned {response.status_code}",
                    status_code=response.status_code,
                    details=error_text
                )

            if response.content:
                try:
                    return response.json()
                except ValueError as e:
                    # A 200 carrying a proxy's or a maintenance page's HTML is
                    # KeyCRM not answering, not this process failing: as a bare
                    # JSONDecodeError the order step filed it as chain 3's
                    # (L1-02). Not retried and not a breaker failure, as before.
                    raise KeyCRMDataError(
                        f"API returned {response.status_code} with a body that "
                        f"is not JSON",
                        details=(response.headers.get("content-type") or "")[:100],
                        expected="JSON",
                        got=type(e).__name__,
                    ) from e
            return {"status": "success"}

        except httpx.TimeoutException as e:
            logger.error(
                f"Request timeout: {method} {endpoint}",
                extra={"endpoint": endpoint, "timeout": self.timeout}
            )
            raise KeyCRMConnectionError(
                f"Request timeout after {self.timeout}s",
                retry_after=5
            ) from e

        except httpx.RequestError as e:
            logger.error(
                f"Request failed: {method} {endpoint} - {e}",
                extra={"endpoint": endpoint, "error": str(e)}
            )
            raise KeyCRMConnectionError(str(e)) from e

    # ═══════════════════════════════════════════════════════════════════════════
    # ORDER METHODS
    # ═══════════════════════════════════════════════════════════════════════════

    async def get_orders(
        self,
        params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Get orders with optional filtering.

        Args:
            params: Query params (page, limit, filter, include, etc.)

        Returns:
            API response with 'data' list
        """
        return await self._request("GET", "order", params=params)

    async def get_order(
        self,
        order_id: int,
        include: str = "products,buyer"
    ) -> Dict[str, Any]:
        """Get single order by ID."""
        params = {"include": include} if include else None
        return await self._request("GET", f"order/{order_id}", params=params)

    async def get_customers(
        self,
        params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Get customers with optional filtering."""
        return await self._request("GET", "buyer", params=params)

    async def get_customer(self, customer_id: int) -> Dict[str, Any]:
        """Get single customer by ID."""
        return await self._request("GET", f"buyer/{customer_id}")

    async def get_products(
        self,
        params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Get products with optional filtering."""
        return await self._request("GET", "products", params=params)

    async def get_categories(
        self,
        params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Get product categories."""
        return await self._request("GET", "products/categories", params=params)

    # ═══════════════════════════════════════════════════════════════════════════
    # STATUS METHODS
    # ═══════════════════════════════════════════════════════════════════════════

    # `get_statuses` used to live here, calling `order-status`. That route
    # returns 404 — KeyCRM has no order-status listing on v1, and nothing
    # called the method. The status group travels on the order itself
    # (`status_group_id`), which is where we read it from now.

    # ═══════════════════════════════════════════════════════════════════════════
    # USER/MANAGER METHODS
    # ═══════════════════════════════════════════════════════════════════════════

    async def get_external_transactions(
        self,
        params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """One page of the bank statement KeyCRM holds, as served: `data`,
        `total`, `last_page`. `filter[created_between]` (UTC) is the one date
        filter KeyCRM takes here; an unknown filter is a 400. Read by
        `core/bank_statement.py` alone."""
        return await self._request("GET", "payments/external-transactions", params=params)

    async def search_orders(
        self,
        query: str,
        search_type: str = "auto",
        limit: int = 10
    ) -> Dict[str, Any]:
        """
        Search orders by ID, phone, or email.

        Args:
            query: Search query
            search_type: 'id', 'phone', 'email', or 'auto' (detect from query)
            limit: Max results

        Returns:
            API response with matching orders
        """
        params = {
            "include": "products,buyer,status",
            "limit": limit
        }

        # Auto-detect search type
        if search_type == "auto":
            if query.isdigit():
                search_type = "id"
            elif "@" in query:
                search_type = "email"
            else:
                search_type = "phone"

        # Search by ID first
        if search_type == "id":
            try:
                order = await self.get_order(int(query))
                if order and "id" in order:
                    return {"data": [order], "total": 1}
            except (KeyCRMAPIError, ValueError):
                pass
            return {"data": [], "total": 0}

        # Search by buyer info
        if search_type == "phone":
            params["filter[buyer_phone]"] = query
        elif search_type == "email":
            params["filter[buyer_email]"] = query

        return await self._request("GET", "order", params=params)

    async def paginate(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        page_size: int = 50,
        max_pages: int = 100,
    ) -> AsyncGenerator[List[Dict[str, Any]], None]:
        """
        Paginate through API results.

        Yields batches of items from paginated endpoint.

        Args:
            endpoint: API endpoint
            params: Base query params
            page_size: Items per page
            max_pages: Maximum pages to fetch

        Yields:
            List of items per page

        Raises:
            KeyCRMTruncated: the last page allowed came back full — there may
                be more, and it was not asked for (L1-08).
        """
        params = dict(params or {})
        params["limit"] = page_size
        listing = keycrm_meter.METER.listing(endpoint)

        for page in range(1, max_pages + 1):
            params["page"] = page

            response = await self._request("GET", endpoint, params=params)
            listing.page(response)
            batch = response.get("data", [])

            if not batch:
                break

            yield batch

            if len(batch) < page_size:
                break
        else:
            raise KeyCRMTruncated(endpoint, max_pages, page_size)
        listing.ended()

    async def fetch_all(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        page_size: int = 50,
        max_pages: int = 100,
        parallel_batches: int = MAX_CONCURRENT_REQUESTS,
    ) -> List[Dict[str, Any]]:
        """
        Fetch all items from paginated endpoint using parallel requests.

        Args:
            endpoint: API endpoint
            params: Base query params
            page_size: Items per page
            max_pages: Maximum pages to fetch
            parallel_batches: Number of parallel requests

        Returns:
            List of all items
        """
        params = dict(params or {})
        params["limit"] = page_size

        all_items = []
        listing = keycrm_meter.METER.listing(endpoint)

        # Fetch first page to check if there's more
        params["page"] = 1
        first_response = await self._request("GET", endpoint, params=params)
        listing.page(first_response)
        first_batch = first_response.get("data", [])

        if not first_batch:
            listing.ended()
            return []

        all_items.extend(first_batch)

        if len(first_batch) < page_size:
            listing.ended()
            return all_items

        # Fetch remaining pages in parallel batches
        page = 2
        done = False
        while page <= max_pages:
            tasks = []
            for p in range(page, min(page + parallel_batches, max_pages + 1)):
                page_params = {**params, "page": p}
                tasks.append(self._request("GET", endpoint, params=page_params))

            if not tasks:
                break

            results = await asyncio.gather(*tasks, return_exceptions=True)

            # A page that failed before the last one is a list with a hole in
            # it, and the callers cannot tell a hole from a shorter list: the
            # stocks step wrote 850 of 900 stocks and called it a sync (L1-09).
            # So the fetch fails whole. A failure after the last page (the
            # first short or empty one) cost nothing and is ignored.
            done = False
            failed: Optional[BaseException] = None
            for result in results:
                if isinstance(result, BaseException):
                    if isinstance(result, asyncio.CancelledError):
                        raise result
                    logger.warning(f"Page fetch failed: {result}")
                    failed = failed or result
                    continue

                listing.page(result)
                batch = result.get("data", [])
                if not batch:
                    done = True
                    break

                all_items.extend(batch)

                if len(batch) < page_size:
                    done = True
                    break

            if failed is not None:
                raise KeyCRMConnectionError(
                    f"{endpoint}: a page of the listing failed, so the listing "
                    f"is incomplete", details=f"{type(failed).__name__}: {failed}",
                ) from failed

            if done:
                break

            page += parallel_batches

        if not done:
            # Every page up to the cap came back full: the listing may go on.
            raise KeyCRMTruncated(endpoint, max_pages, page_size)
        listing.ended()
        return all_items

    async def fetch_all_offers(
        self,
        params: Optional[Dict[str, Any]] = None,
        max_pages: int = 50,
    ) -> List[Dict[str, Any]]:
        """
        Fetch all offers (product variations).

        Offers link offer_id to product_id, enabling proper joins
        between offer_stocks and products tables.

        Args:
            params: Query params for filtering
            max_pages: Maximum pages to fetch

        Returns:
            List of offer dicts with id, product_id, sku
        """
        return await self.fetch_all("offers", params, max_pages=max_pages)

    async def fetch_all_stocks(
        self,
        params: Optional[Dict[str, Any]] = None,
        max_pages: int = 50,
    ) -> List[Dict[str, Any]]:
        """
        Fetch all offer stocks.

        Args:
            params: Query params for filtering
            max_pages: Maximum pages to fetch

        Returns:
            List of stock dicts with id, sku, price, purchased_price, quantity, reserve
        """
        return await self.fetch_all("offers/stocks", params, max_pages=max_pages)

    async def fetch_all_buyers(
        self,
        limit: int = 50,
        include: str = "loyalty,shipping",
        raw_out: Optional[List[Any]] = None,
    ) -> List[Buyer]:
        """
        Fetch ALL buyers from KeyCRM (paginated).

        Args:
            limit: Items per page (max 50)
            include: Related data to include
            raw_out: Collects the payload each returned Buyer was read from,
                as it came: index for index with the list returned, so a
                slice of one is the same buyers as that slice of the other
                (`fetch_buyers_by_ids`' argument, for `land_buyers`)

        Returns:
            List of all Buyer objects
        """
        buyers = []
        page = 1

        while True:
            params = {
                "limit": limit,
                "page": page,
                "include": include,
            }

            data = await self.get_customers(params)
            items = data.get("data", [])

            if not items:
                break

            for item in items:
                buyer = Buyer.from_api(item)
                if buyer:
                    buyers.append(buyer)
                    if raw_out is not None:
                        raw_out.append(item)

            if page % 50 == 0:
                logger.info(f"Fetched {len(buyers)} buyers (page {page})...")

            if not data.get("next_page_url"):
                break

            page += 1

        logger.info(f"Total buyers fetched: {len(buyers)}")
        return buyers

    async def fetch_buyers_by_ids(
        self,
        buyer_ids: List[int],
        batch_size: int = 10,
        errors_out: Optional[List[BaseException]] = None,
        raw_out: Optional[List[Any]] = None,
    ) -> List[Buyer]:
        """
        Fetch multiple buyers by their IDs.

        A buyer that fails is skipped, so one bad id cannot cost the others. But
        a skip is not silence any more: every failure other than a 404 is
        appended to `errors_out` when the caller passes a list. Until chain 4's
        preparation it was swallowed outright, so a KeyCRM outage, an open
        circuit breaker, a lost API scope or a 429 run that outlasted the
        retries all returned [] — which the buyer sync read as "nothing to
        fetch", stamping its watermark and reporting success while fetching
        nothing, every hour. A 404 is a buyer KeyCRM no longer has, merged or
        deleted, and is not a failure of the fetch.

        Args:
            buyer_ids: List of buyer IDs to fetch, fetched in the order given
            batch_size: Number of concurrent requests
            errors_out: Collects the failures that were skipped
            raw_out: Collects every answer KeyCRM gave, as it came and in
                the order given, before `Buyer.from_api` reads it — what the
                К2 journal hands the Rust worker (`core/k2_journal.py`)

        Returns:
            List of Buyer objects (skips failed/not found)
        """
        if not buyer_ids:
            return []

        buyers = []
        # Deduplicated in the caller's order — `set` used to shuffle it, which
        # undid the sync's sorting of the ids before the request.
        unique_ids = list(dict.fromkeys(buyer_ids))

        # Fetch in batches to avoid overwhelming the API
        for i in range(0, len(unique_ids), batch_size):
            batch = unique_ids[i:i + batch_size]
            tasks = [self.get_customer(bid) for bid in batch]

            results = await asyncio.gather(*tasks, return_exceptions=True)

            for result in results:
                if isinstance(result, Exception):
                    not_found = (isinstance(result, KeyCRMAPIError)
                                 and result.status_code == 404)
                    if errors_out is not None and not not_found:
                        errors_out.append(result)
                    continue
                if raw_out is not None:
                    raw_out.append(result)
                if result and isinstance(result, dict):
                    buyer = Buyer.from_api(result)
                    if buyer:
                        buyers.append(buyer)

        return buyers


# ═══════════════════════════════════════════════════════════════════════════════
# SYNC WRAPPER (for backwards compatibility)
# ═══════════════════════════════════════════════════════════════════════════════

class SyncKeyCRMClient:
    """
    Synchronous wrapper around async KeyCRMClient.

    For use in synchronous contexts (like some bot handlers).
    Creates a new event loop for each operation if needed.
    """

    def __init__(
        self,
        api_key: str = None,
        base_url: str = None,
        timeout: float = REQUEST_TIMEOUT
    ):
        self._async_client = KeyCRMClient(api_key, base_url, timeout)
        # One caller at a time. The bot shares a single instance between
        # worker threads (a report handler and the nightly milestone job),
        # each running its own event loop through asyncio.run(): the inner
        # client's httpx pool and `__aexit__` are per loop, and the process
        # circuit breaker's asyncio.Lock binds itself to the first loop that
        # contends it — a loop asyncio.run() closes seconds later, after which
        # every contended acquire raises until the bot restarts.
        self._lock = threading.Lock()

    def _run(self, coro):
        """Run coroutine in event loop."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop and loop.is_running():
            # We're in an async context, use nest_asyncio or create task
            import nest_asyncio
            nest_asyncio.apply()
            return asyncio.get_event_loop().run_until_complete(coro)
        with self._lock:
            return asyncio.run(coro)

    def get_orders(self, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Get orders synchronously."""
        async def _get():
            async with self._async_client as client:
                return await client.get_orders(params)
        return self._run(_get())

    def get_order(self, order_id: int, include: str = "products,buyer") -> Dict[str, Any]:
        """Get single order synchronously."""
        async def _get():
            async with self._async_client as client:
                return await client.get_order(order_id, include)
        return self._run(_get())

    def search_orders(
        self,
        query: str,
        search_type: str = "auto",
        limit: int = 10
    ) -> Dict[str, Any]:
        """Search orders synchronously."""
        async def _search():
            async with self._async_client as client:
                return await client.search_orders(query, search_type, limit)
        return self._run(_search())

    def get_products(self, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Get products synchronously."""
        async def _get():
            async with self._async_client as client:
                return await client.get_products(params)
        return self._run(_get())

    def get_categories(self, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Get categories synchronously."""
        async def _get():
            async with self._async_client as client:
                return await client.get_categories(params)
        return self._run(_get())


# ═══════════════════════════════════════════════════════════════════════════════
# SINGLETON INSTANCE
# ═══════════════════════════════════════════════════════════════════════════════

_client_instance: Optional[KeyCRMClient] = None


def get_client() -> KeyCRMClient:
    """Get singleton KeyCRM client instance."""
    global _client_instance
    if _client_instance is None:
        _client_instance = KeyCRMClient()
    return _client_instance


async def get_async_client() -> KeyCRMClient:
    """Get connected singleton client for async contexts."""
    client = get_client()
    await client.connect()
    return client


async def close_client() -> None:
    """Close the singleton KeyCRM client.

    Call this during application shutdown to properly release HTTP connections.
    """
    global _client_instance
    if _client_instance is not None:
        await _client_instance.close()
        _client_instance = None
        logger.info("KeyCRM client closed")
