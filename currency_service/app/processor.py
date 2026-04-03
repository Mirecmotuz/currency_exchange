"""
Producer-consumer queues and conversion workers.

Workers dequeue ``ConversionRequestMessage`` items, fetch rates via
:class:`~app.exchange.ExchangeRateProvider`, compute EUR stakes with ``Decimal`` math,
and enqueue success or error responses for the WebSocket sender.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from app.exchange import ExchangeRateError, ExchangeRateProvider
from app.models import (
    ConversionErrorMessage,
    ConversionRequestMessage,
    ConversionSuccessMessage,
    ConversionSuccessPayload,
    conversion_error_message,
    quantize_stake_eur,
)

logger = logging.getLogger(__name__)

DEFAULT_WORKER_COUNT = 10

ConversionResponseMessage = ConversionSuccessMessage | ConversionErrorMessage


def _request_utc_instant_key_iso(when: datetime) -> str:
    """
    UTC instant with microseconds cleared, ``YYYY-MM-DDTHH:MM:SS``.

    Matches the cache / single-flight key used by :class:`~app.exchange.ExchangeRateProvider`
    (``payload.date`` is validated as timezone-aware in models).
    """
    utc = when.astimezone(timezone.utc).replace(microsecond=0)
    return utc.strftime("%Y-%m-%dT%H:%M:%S")


def _request_utc_api_day_iso(when: datetime) -> str:
    """UTC calendar day ``YYYY-MM-DD`` passed as the historical ``date`` query to the FX API (for logs)."""
    return when.astimezone(timezone.utc).date().isoformat()


async def process_conversion_request(
    request: ConversionRequestMessage,
    provider: ExchangeRateProvider,
) -> ConversionSuccessMessage | ConversionErrorMessage:
    """
    Fetch the historical rate and build a success or error outbound message.

    The rate is chosen from ``payload.currency`` and ``payload.date`` (the request’s
    timezone-aware timestamp). :class:`~app.exchange.ExchangeRateProvider` maps that
    instant to a **UTC-second** cache / lock key and to the **UTC calendar day**
    used as the historical ``date`` parameter on the external API.

    Success responses use ``datetime.now(timezone.utc)`` for ``payload.date`` (response
    timestamp, as in TASK.md examples). Stake is ``quantize_stake_eur(stake * rate)``.
    """
    payload = request.payload
    try:
        rate = await provider.get_historical_rate_to_eur(payload.currency, payload.date)
        stake_eur = quantize_stake_eur(payload.stake * rate)
        success = ConversionSuccessMessage(
            id=request.id,
            payload=ConversionSuccessPayload(
                marketId=payload.marketId,
                selectionId=payload.selectionId,
                odds=payload.odds,
                stake=stake_eur,
                date=datetime.now(timezone.utc),
            ),
        )
        logger.info(
            "Converted id=%s %s->EUR stake_eur=%s rate=%s lookup_utc_instant=%s "
            "lookup_utc_day=%s marketId=%s",
            request.id,
            payload.currency,
            success.payload.stake,
            rate,
            _request_utc_instant_key_iso(payload.date),
            _request_utc_api_day_iso(payload.date),
            payload.marketId,
        )
        return success
    except ExchangeRateError as exc:
        logger.info(
            "Conversion failed id=%s currency=%s lookup_utc_instant=%s lookup_utc_day=%s: %s",
            request.id,
            payload.currency,
            _request_utc_instant_key_iso(payload.date),
            _request_utc_api_day_iso(payload.date),
            exc.message,
        )
        return conversion_error_message(request.id, exc.message)


async def conversion_worker(
    request_queue: asyncio.Queue[ConversionRequestMessage],
    response_queue: asyncio.Queue[ConversionResponseMessage],
    provider: ExchangeRateProvider,
) -> None:
    """
    Consumer loop: ``await`` items from ``request_queue``, process them, put results on
    ``response_queue``, and always call ``request_queue.task_done()`` after each item.
    """
    while True:
        request = await request_queue.get()
        try:
            try:
                response = await process_conversion_request(request, provider)
                await response_queue.put(response)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Unexpected error processing request id=%s", request.id)
                await response_queue.put(conversion_error_message(request.id, str(exc)))
        finally:
            request_queue.task_done()


def spawn_conversion_workers(
    worker_count: int,
    request_queue: asyncio.Queue[ConversionRequestMessage],
    response_queue: asyncio.Queue[ConversionResponseMessage],
    provider: ExchangeRateProvider,
) -> list[asyncio.Task[None]]:
    """
    Start ``worker_count`` parallel :func:`conversion_worker` tasks.

    Returns:
        The created tasks (caller may cancel them during shutdown).
    """
    return [
        asyncio.create_task(
            conversion_worker(request_queue, response_queue, provider),
            name=f"conversion-worker-{i}",
        )
        for i in range(worker_count)
    ]


__all__ = [
    "DEFAULT_WORKER_COUNT",
    "ConversionResponseMessage",
    "conversion_worker",
    "process_conversion_request",
    "spawn_conversion_workers",
]
