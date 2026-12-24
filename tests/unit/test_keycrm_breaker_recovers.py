"""After an outage the breaker lets KeyCRM back in, whatever it answers first.

Five failures open the breaker, and a minute later it lets a trial through. A
trial answered by a 404 or by a maintenance page with a 200, or cancelled in
flight, records neither success nor failure. The breaker then stood half-open
with no trials left and refused every request until the process restarted,
however well KeyCRM was by then: the whole load, and only a restart as a cure.
"""
import asyncio
from types import SimpleNamespace

import httpx
import pytest

from core import keycrm, resilience
from core.exceptions import KeyCRMAPIError, KeyCRMConnectionError, KeyCRMDataError
from core.resilience import CircuitBreaker, CircuitOpenError, CircuitState, RetryConfig


class FakeKeyCRM:
    """Answers as told, counts what reached it, and holds the breaker's clock."""

    def __init__(self):
        self.now = 1_000_000.0
        self.mode = "well"
        self.reached = 0

    async def answer(self, request: httpx.Request) -> httpx.Response:
        self.reached += 1
        if self.mode == "down":
            return httpx.Response(503, text="down")
        if self.mode == "404":
            return httpx.Response(404, text="no such order")
        if self.mode == "html":
            return httpx.Response(200, text="<html>maintenance</html>")
        if self.mode == "cancelled":
            raise asyncio.CancelledError
        return httpx.Response(200, json={"data": [], "total": 0})


@pytest.fixture
def crm(monkeypatch):
    fake = FakeKeyCRM()
    monkeypatch.setattr(resilience, "time", SimpleNamespace(time=lambda: fake.now))
    monkeypatch.setattr(keycrm, "RETRY_CONFIG", RetryConfig(max_attempts=1))
    monkeypatch.setattr(keycrm, "_circuit_breaker",
                        CircuitBreaker(config=keycrm.CIRCUIT_BREAKER_CONFIG))
    return fake


@pytest.fixture
def client(crm):
    made = keycrm.KeyCRMClient(api_key="not-a-key", base_url="http://keycrm.test")
    made._client = httpx.AsyncClient(transport=httpx.MockTransport(crm.answer))
    return made


async def outage(crm, client):
    """KeyCRM fails until the breaker opens, and a minute passes."""
    crm.mode = "down"
    for _ in range(keycrm.CIRCUIT_BREAKER_CONFIG.failure_threshold):
        with pytest.raises(KeyCRMConnectionError):
            await client._request("GET", "order")
    assert keycrm._circuit_breaker.state is CircuitState.OPEN
    with pytest.raises(CircuitOpenError):
        await client._request("GET", "order")
    crm.now += keycrm.CIRCUIT_BREAKER_CONFIG.recovery_timeout


@pytest.mark.asyncio
@pytest.mark.parametrize("mode, raised", [
    ("404", KeyCRMAPIError),
    ("html", KeyCRMDataError),
    ("cancelled", asyncio.CancelledError),
])
async def test_trials_without_a_verdict_do_not_shut_the_load_for_good(
        crm, client, mode, raised):
    await outage(crm, client)
    crm.mode = mode
    refused = False
    for _ in range(5):
        try:
            await client._request("GET", "order")
        except CircuitOpenError:
            refused = True
        except raised:
            assert not refused, "a trial after the last one allowed"
    assert refused, "half-open is a trial, not an open door"

    crm.mode = "well"
    crm.now += keycrm.CIRCUIT_BREAKER_CONFIG.recovery_timeout
    assert await client._request("GET", "order") == {"data": [], "total": 0}
    assert keycrm._circuit_breaker.state is CircuitState.CLOSED


@pytest.mark.asyncio
async def test_while_no_trial_gets_a_verdict_one_goes_out_a_minute(crm, client):
    """KeyCRM's maintenance page for ten minutes, a request every second."""
    await outage(crm, client)
    crm.mode, crm.reached = "html", 0
    for _ in range(600):
        with pytest.raises((KeyCRMDataError, CircuitOpenError)):
            await client._request("GET", "order")
        crm.now += 1
    # Two in the first minute (the one that half-opens it is not counted), as
    # before, then one a minute.
    assert crm.reached == 2 + 9
