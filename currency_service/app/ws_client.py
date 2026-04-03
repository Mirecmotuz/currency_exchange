"""
WebSocket client: reconnect s exponenciálnym backoffom, príjem/odosielanie a watchdog.

Spĺňa EXECUTION_PLAN Phase 4: ``websockets`` klient na upstream, tri súbežné úlohy
(receiver, sender vrátane heartbeatu 1 Hz, watchdog 0,5 s / limit 2 s bez peer heartbeatu).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from typing import Final

import websockets
from pydantic import ValidationError
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from app.models import (
    ConversionRequestMessage,
    ConversionSuccessMessage,
    ConversionErrorMessage,
    HeartbeatIncoming,
    HeartbeatOutgoing,
    conversion_error_from_validation,
    conversion_error_message,
    outgoing_message_to_json_str,
    parse_incoming_dict,
    try_extract_request_id,
)
from app.processor import ConversionResponseMessage

logger = logging.getLogger(__name__)

DEFAULT_UPSTREAM_WS_URI: Final[str] = "wss://currency-assignment.ematiq.com"

_INITIAL_BACKOFF_SECONDS: Final[float] = 1.0
_MAX_BACKOFF_SECONDS: Final[float] = 30.0

_HEARTBEAT_SEND_INTERVAL_SEC: Final[float] = 1.0
_WATCHDOG_INTERVAL_SEC: Final[float] = 0.5
_PEER_HEARTBEAT_STALE_AFTER_SEC: Final[float] = 2.0

_HEARTBEAT_CLOSE_CODE: Final[int] = 4000


class PeerHeartbeatState:
    """Zdieľaný stav: čas posledného prijatého peer ``heartbeat`` (``time.time()``)."""

    __slots__ = ("last_peer_heartbeat",)

    def __init__(self) -> None:
        self.last_peer_heartbeat: float = time.time()


def _decode_ws_message(raw: str | bytes) -> str:
    if isinstance(raw, bytes):
        return raw.decode("utf-8")
    return raw


async def _receiver_loop(
    websocket: ClientConnection,
    state: PeerHeartbeatState,
    request_queue: asyncio.Queue[ConversionRequestMessage],
    response_queue: asyncio.Queue[ConversionResponseMessage],
) -> None:
    """
    Číta správy zo socketu: heartbeat aktualizuje ``state``, konverzie idú do ``request_queue``.

    Neznámy / poškodený JSON: chybová odpoveď do ``response_queue``.
    """
    while True:
        try:
            raw = await websocket.recv()
        except ConnectionClosed:
            logger.info("WebSocket receiver: connection closed")
            return

        text = _decode_ws_message(raw)

        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            logger.warning("Invalid JSON from upstream: %s", exc)
            await response_queue.put(conversion_error_message(0, f"Invalid JSON: {exc}"))
            continue

        if not isinstance(data, dict):
            await response_queue.put(conversion_error_message(0, "Root JSON value must be an object"))
            continue

        try:
            incoming = parse_incoming_dict(data)
        except ValidationError as exc:
            rid = try_extract_request_id(data)
            fallback_id = rid if rid is not None else 0
            await response_queue.put(conversion_error_from_validation(exc, fallback_request_id=fallback_id))
            continue

        if isinstance(incoming, HeartbeatIncoming):
            state.last_peer_heartbeat = time.time()
            logger.debug("Peer heartbeat received")
            continue

        logger.debug(
            "Queued conversion request id=%s currency=%s marketId=%s",
            incoming.id,
            incoming.payload.currency,
            incoming.payload.marketId,
        )
        await request_queue.put(incoming)


async def _sender_loop(
    websocket: ClientConnection,
    response_queue: asyncio.Queue[ConversionResponseMessage],
) -> None:
    """
    Odosiela odpovede z ``response_queue`` a každú sekundu JSON heartbeat (TASK.md).

    Odosielanie je serializované jedným ``asyncio.Lock`` (dve korutíny nemajú volať ``send`` naraz).
    """
    send_lock = asyncio.Lock()
    heartbeat_payload: str = HeartbeatOutgoing().model_dump_json()

    async def send_text(payload: str) -> None:
        async with send_lock:
            await websocket.send(payload)

    async def heartbeat_worker() -> None:
        while True:
            await asyncio.sleep(_HEARTBEAT_SEND_INTERVAL_SEC)
            try:
                await send_text(heartbeat_payload)
            except ConnectionClosed:
                return
            except Exception:
                logger.exception("Failed to send outbound heartbeat")
                return

    hb_task = asyncio.create_task(heartbeat_worker(), name="ws-outbound-heartbeat")
    try:
        while True:
            response = await response_queue.get()
            try:
                if isinstance(response, ConversionSuccessMessage):
                    logger.debug(
                        "WS send conversion OK id=%s stake_eur=%s",
                        response.id,
                        response.payload.stake,
                    )
                elif isinstance(response, ConversionErrorMessage):
                    logger.debug("WS send conversion error id=%s", response.id)
                await send_text(outgoing_message_to_json_str(response))
            except ConnectionClosed:
                return
    finally:
        hb_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await hb_task


async def _watchdog_loop(websocket: ClientConnection, state: PeerHeartbeatState) -> None:
    """
    Každých 0,5 s skontroluje, či neprešli > 2 s od posledného peer heartbeatu; ak áno, zatvorí socket.
    """
    while True:
        await asyncio.sleep(_WATCHDOG_INTERVAL_SEC)
        if time.time() - state.last_peer_heartbeat > _PEER_HEARTBEAT_STALE_AFTER_SEC:
            logger.warning(
                "Peer heartbeat stale (>%s s); forcing reconnect",
                _PEER_HEARTBEAT_STALE_AFTER_SEC,
            )
            with contextlib.suppress(Exception):
                await websocket.close(code=_HEARTBEAT_CLOSE_CODE, reason="heartbeat timeout")
            return


async def _run_connected_session(
    websocket: ClientConnection,
    request_queue: asyncio.Queue[ConversionRequestMessage],
    response_queue: asyncio.Queue[ConversionResponseMessage],
) -> None:
    """Spustí receiver, sender a watchdog; po skončení ktorejkoľvek úlohy zruší ostatné."""
    state = PeerHeartbeatState()

    receiver = asyncio.create_task(
        _receiver_loop(websocket, state, request_queue, response_queue),
        name="ws-receiver",
    )
    sender = asyncio.create_task(
        _sender_loop(websocket, response_queue),
        name="ws-sender",
    )
    watcher = asyncio.create_task(
        _watchdog_loop(websocket, state),
        name="ws-watchdog",
    )
    tasks = {receiver, sender, watcher}
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)

    for task in done:
        if task.cancelled():
            continue
        exc = task.exception()
        if exc is None:
            continue
        if isinstance(exc, (ConnectionClosed, asyncio.CancelledError)):
            continue
        logger.error("WebSocket task ended with error: %s", exc, exc_info=exc)


async def run_websocket_client_forever(
    request_queue: asyncio.Queue[ConversionRequestMessage],
    response_queue: asyncio.Queue[ConversionResponseMessage],
    *,
    uri: str = DEFAULT_UPSTREAM_WS_URI,
) -> None:
    """
    Nekonečná slučka: pripojenie na ``uri``, obsluha session, pri páde exponenciálny backoff (1→2→…→30 s).

    Po úspešnom nadviazaní spojenia sa backoff resetuje na 1 s. Pri ``asyncio.CancelledError`` sa propaguje hore
    (napr. graceful shutdown v ``main``).
    """
    backoff_seconds = _INITIAL_BACKOFF_SECONDS

    while True:
        try:
            async with websockets.connect(
                uri,
                ping_interval=None,
                ping_timeout=None,
            ) as websocket:
                backoff_seconds = _INITIAL_BACKOFF_SECONDS
                logger.info("WebSocket connected to %s", uri)
                await _run_connected_session(websocket, request_queue, response_queue)
                logger.info("WebSocket session ended; reconnecting after short delay")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("WebSocket connect/session error: %s", exc)
            try:
                await asyncio.sleep(backoff_seconds)
            except asyncio.CancelledError:
                raise
            backoff_seconds = min(backoff_seconds * 2, _MAX_BACKOFF_SECONDS)
            continue

        try:
            await asyncio.sleep(backoff_seconds)
        except asyncio.CancelledError:
            raise


__all__ = [
    "DEFAULT_UPSTREAM_WS_URI",
    "PeerHeartbeatState",
    "run_websocket_client_forever",
]
