"""Unit tests for conversion processing (mocked ExchangeRateProvider)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.exchange import ExchangeRateError
from app.models import (
    ConversionRequestMessage,
    ConversionRequestPayload,
    ConversionSuccessMessage,
    quantize_stake_eur,
)
from app.processor import conversion_worker, process_conversion_request


def _utc(dt_args: tuple[int, ...]) -> datetime:
    return datetime(*dt_args, tzinfo=timezone.utc)  # type: ignore[arg-type]


def sample_usd_request() -> ConversionRequestMessage:
    return ConversionRequestMessage(
        id=456,
        payload=ConversionRequestPayload(
            marketId=123456,
            selectionId=987654,
            odds=2.2,
            stake=Decimal("253.67"),
            currency="USD",
            date=_utc((2021, 5, 18, 21, 32, 42, 324000)),
        ),
    )


@pytest.mark.asyncio
async def test_process_conversion_passes_validated_datetime_to_provider() -> None:
    """Provider must receive the same timezone-aware instant as in the request payload."""
    provider = MagicMock()
    provider.get_historical_rate_to_eur = AsyncMock(return_value=Decimal("0.81814"))
    req = sample_usd_request()

    out = await process_conversion_request(req, provider)

    provider.get_historical_rate_to_eur.assert_awaited_once_with("USD", req.payload.date)
    assert isinstance(out, ConversionSuccessMessage)
    assert out.payload.currency == "EUR"
    expected = quantize_stake_eur(Decimal("253.67") * Decimal("0.81814"))
    assert out.payload.stake == expected


@pytest.mark.asyncio
async def test_process_conversion_error_returns_error_envelope() -> None:
    provider = MagicMock()
    provider.get_historical_rate_to_eur = AsyncMock(
        side_effect=ExchangeRateError("unsupported")
    )
    req = sample_usd_request()
    out = await process_conversion_request(req, provider)
    assert out.type == "error"
    assert out.id == 456
    assert "unsupported" in out.message


@pytest.mark.asyncio
async def test_conversion_worker_dequeues_and_enqueues() -> None:
    provider = MagicMock()
    provider.get_historical_rate_to_eur = AsyncMock(return_value=Decimal("1"))
    rq: asyncio.Queue[ConversionRequestMessage] = asyncio.Queue()
    sq: asyncio.Queue = asyncio.Queue()
    req = sample_usd_request()

    worker = asyncio.create_task(conversion_worker(rq, sq, provider))
    await rq.put(req)
    await rq.join()
    out = await asyncio.wait_for(sq.get(), timeout=5.0)

    assert isinstance(out, ConversionSuccessMessage)
    provider.get_historical_rate_to_eur.assert_awaited_once_with("USD", req.payload.date)

    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker
