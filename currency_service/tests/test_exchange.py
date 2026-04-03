"""ExchangeRateProvider lookup key and HTTP shape (mocked aiohttp)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock

import aiohttp
import pytest

from app.exchange import ExchangeRateError, ExchangeRateProvider

_TEST_ACCESS_KEY = "test-key"


class _FakeResponse:
    def __init__(
        self,
        body: str,
        status: int = 200,
        *,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status = status
        self._body = body
        self.headers = headers or {}

    async def text(self) -> str:
        return self._body

    async def __aenter__(self) -> _FakeResponse:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None


def _convert_success_body(quote: str | float) -> str:
    return f'{{"success": true, "info": {{"quote": {quote}}}}}'


def _expected_convert_params(*, currency: str, date: str) -> dict[str, str | int]:
    return {
        "access_key": _TEST_ACCESS_KEY,
        "from": currency,
        "to": "EUR",
        "amount": 1,
        "date": date,
    }


@pytest.mark.asyncio
async def test_convert_url_and_params_match_exchangerate_host() -> None:
    session = MagicMock()
    session.get = MagicMock(
        return_value=_FakeResponse(_convert_success_body(0.81987)),
    )
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt = datetime(2021, 5, 18, 21, 32, 42, 324000, tzinfo=timezone.utc)

    rate = await prov.get_historical_rate_to_eur("usd", dt)

    session.get.assert_called_once()
    assert session.get.call_args[0][0] == "https://api.exchangerate.host/convert"
    assert session.get.call_args[1]["params"] == _expected_convert_params(
        currency="USD",
        date="2021-05-18",
    )
    assert rate == Decimal("0.81987")


@pytest.mark.asyncio
async def test_convert_date_uses_utc_calendar_day_not_local_wall_clock() -> None:
    """Same instant expressed in a negative offset: UTC date may be the next calendar day."""
    eastern = timezone(timedelta(hours=-4))
    # Local 2021-05-18 22:00 → UTC 2021-05-19 02:00 → historical date 2021-05-19
    dt = datetime(2021, 5, 18, 22, 0, 0, tzinfo=eastern)
    session = MagicMock()
    session.get = MagicMock(
        return_value=_FakeResponse(_convert_success_body(1)),
    )
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)

    await prov.get_historical_rate_to_eur("USD", dt)

    assert session.get.call_args[1]["params"]["date"] == "2021-05-19"


@pytest.mark.asyncio
async def test_same_utc_second_different_microseconds_triggers_single_http() -> None:
    session = MagicMock()
    session.get = MagicMock(return_value=_FakeResponse(_convert_success_body(0.5)))
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt_a = datetime(2021, 5, 18, 12, 0, 0, 1, tzinfo=timezone.utc)
    dt_b = datetime(2021, 5, 18, 12, 0, 0, 999_000, tzinfo=timezone.utc)

    r1 = await prov.get_historical_rate_to_eur("USD", dt_a)
    r2 = await prov.get_historical_rate_to_eur("USD", dt_b)

    assert r1 == r2 == Decimal("0.5")
    session.get.assert_called_once()


@pytest.mark.asyncio
async def test_different_utc_second_same_calendar_day_two_http_calls() -> None:
    session = MagicMock()
    session.get = MagicMock(return_value=_FakeResponse(_convert_success_body(0.5)))
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt_a = datetime(2021, 5, 18, 12, 0, 0, tzinfo=timezone.utc)
    dt_b = datetime(2021, 5, 18, 12, 0, 1, tzinfo=timezone.utc)

    await prov.get_historical_rate_to_eur("USD", dt_a)
    await prov.get_historical_rate_to_eur("USD", dt_b)

    assert session.get.call_count == 2


@pytest.mark.asyncio
async def test_rejects_naive_datetime() -> None:
    session = MagicMock()
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    naive = datetime(2021, 5, 18, 12, 0, 0)
    with pytest.raises(ExchangeRateError, match="timezone-aware"):
        await prov.get_historical_rate_to_eur("USD", naive)
    session.get.assert_not_called()


@pytest.mark.asyncio
async def test_eur_short_circuit_no_http() -> None:
    session = MagicMock()
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt = datetime(2021, 5, 18, 21, 32, 42, tzinfo=timezone.utc)
    rate = await prov.get_historical_rate_to_eur("EUR", dt)
    assert rate == Decimal("1")
    session.get.assert_not_called()


@pytest.mark.asyncio
async def test_retry_transient_503_then_success(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []

    async def instant_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", instant_sleep)

    ok = _convert_success_body(0.81)
    session = MagicMock()
    session.get = MagicMock(
        side_effect=[
            _FakeResponse("unavailable", status=503),
            _FakeResponse(ok, status=200),
        ],
    )
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt = datetime(2021, 5, 18, 12, 0, 0, tzinfo=timezone.utc)

    rate = await prov.get_historical_rate_to_eur("USD", dt)

    assert rate == Decimal("0.81")
    assert session.get.call_count == 2
    assert len(sleeps) == 1


@pytest.mark.asyncio
async def test_retry_network_error_then_success(monkeypatch: pytest.MonkeyPatch) -> None:
    async def instant_sleep(delay: float) -> None:
        pass

    monkeypatch.setattr(asyncio, "sleep", instant_sleep)

    ok = _FakeResponse(_convert_success_body(0.9), status=200)
    session = MagicMock()
    session.get = MagicMock(
        side_effect=[
            aiohttp.ClientConnectionError("refused"),
            ok,
        ],
    )
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt = datetime(2021, 5, 18, 12, 0, 0, tzinfo=timezone.utc)

    rate = await prov.get_historical_rate_to_eur("GBP", dt)

    assert rate == Decimal("0.9")
    assert session.get.call_count == 2


@pytest.mark.asyncio
async def test_retries_exhausted_on_repeated_503(monkeypatch: pytest.MonkeyPatch) -> None:
    async def instant_sleep(delay: float) -> None:
        pass

    monkeypatch.setattr(asyncio, "sleep", instant_sleep)

    session = MagicMock()
    session.get = MagicMock(
        return_value=_FakeResponse("no", status=503),
    )
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt = datetime(2021, 5, 18, 12, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(ExchangeRateError, match="failed after 4 attempts"):
        await prov.get_historical_rate_to_eur("USD", dt)

    assert session.get.call_count == 4


@pytest.mark.asyncio
async def test_client_error_404_no_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    called_sleep = False

    async def fail_if_sleep(delay: float) -> None:
        nonlocal called_sleep
        called_sleep = True

    monkeypatch.setattr(asyncio, "sleep", fail_if_sleep)

    session = MagicMock()
    session.get = MagicMock(
        return_value=_FakeResponse("not found", status=404),
    )
    prov = ExchangeRateProvider(session, _TEST_ACCESS_KEY)
    dt = datetime(2021, 5, 18, 12, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(ExchangeRateError, match="HTTP 404"):
        await prov.get_historical_rate_to_eur("USD", dt)

    assert session.get.call_count == 1
    assert called_sleep is False
