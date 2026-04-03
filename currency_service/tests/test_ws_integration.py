"""
Integračný test: WS receiver → request_queue → conversion_worker → response_queue → WS sender.

Overí, že každá platná konverzia z „socketu“ vyprodukuje jednu odoslanú odpoveď (success).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest
from websockets.exceptions import ConnectionClosed

from app.processor import conversion_worker
from app.ws_client import PeerHeartbeatState, _receiver_loop, _sender_loop


def _conversion_request_json(
    req_id: int,
    *,
    currency: str = "USD",
    stake: float = 100.0,
    date_iso: str = "2021-05-18T21:32:42.324Z",
) -> str:
    return json.dumps(
        {
            "type": "message",
            "id": req_id,
            "payload": {
                "marketId": 10 + req_id,
                "selectionId": 20 + req_id,
                "odds": 2.0,
                "stake": stake,
                "currency": currency,
                "date": date_iso,
            },
        }
    )


def _eur_success_ids(sent_lines: list[str]) -> list[int]:
    """Extract request ids from outbound conversion *success* envelopes (EUR payload)."""
    ids: list[int] = []
    for line in sent_lines:
        data = json.loads(line)
        if data.get("type") != "message":
            continue
        payload = data.get("payload") or {}
        if payload.get("currency") == "EUR":
            ids.append(int(data["id"]))
    return ids


class FakeWebSocket:
    """Minimal stand-in for ``ClientConnection``: ``recv`` / ``send`` only."""

    def __init__(self) -> None:
        self._incoming: asyncio.Queue[str | None] = asyncio.Queue()
        self.sent: list[str] = []

    async def recv(self) -> str:
        item = await self._incoming.get()
        if item is None:
            raise ConnectionClosed(None, None)
        return item

    async def send(self, message: str | bytes) -> None:
        text = message.decode("utf-8") if isinstance(message, bytes) else message
        self.sent.append(text)


@pytest.mark.asyncio
async def test_each_conversion_request_produces_one_outbound_success() -> None:
    """
    Two valid conversion JSON messages → two EUR success payloads on the wire
    (plus optional outbound heartbeats). Provider is mocked — no real FX API.
    """
    ws = FakeWebSocket()
    request_queue: asyncio.Queue = asyncio.Queue()
    response_queue: asyncio.Queue = asyncio.Queue()
    state = PeerHeartbeatState()

    provider = MagicMock()
    provider.get_historical_rate_to_eur = AsyncMock(return_value=Decimal("0.85"))

    recv_task = asyncio.create_task(
        _receiver_loop(ws, state, request_queue, response_queue),
        name="test-receiver",
    )
    send_task = asyncio.create_task(
        _sender_loop(ws, response_queue),
        name="test-sender",
    )
    worker_task = asyncio.create_task(
        conversion_worker(request_queue, response_queue, provider),
        name="test-worker",
    )

    await ws._incoming.put(_conversion_request_json(901))
    await ws._incoming.put(_conversion_request_json(902, stake=200.0))

    async def wait_two_eur_replies() -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 8.0
        while len(_eur_success_ids(ws.sent)) < 2:
            if loop.time() > deadline:
                raise TimeoutError(
                    f"Expected 2 EUR replies, got { _eur_success_ids(ws.sent)!r} "
                    f"from {len(ws.sent)} sent frames"
                )
            await asyncio.sleep(0.02)

    await wait_two_eur_replies()

    eur_ids = sorted(_eur_success_ids(ws.sent))
    assert eur_ids == [901, 902]

    assert provider.get_historical_rate_to_eur.await_count == 2
    first_call = provider.get_historical_rate_to_eur.await_args_list[0][0]
    second_call = provider.get_historical_rate_to_eur.await_args_list[1][0]
    assert first_call[0] == "USD"
    assert second_call[0] == "USD"

    await ws._incoming.put(None)
    await asyncio.wait_for(recv_task, timeout=5.0)

    for t in (send_task, worker_task):
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t


@pytest.mark.asyncio
async def test_invalid_json_still_emits_error_envelope_on_wire() -> None:
    """Receiver pushes an error response for garbage input; sender must transmit it."""
    ws = FakeWebSocket()
    request_queue: asyncio.Queue = asyncio.Queue()
    response_queue: asyncio.Queue = asyncio.Queue()
    state = PeerHeartbeatState()

    recv_task = asyncio.create_task(
        _receiver_loop(ws, state, request_queue, response_queue),
    )
    send_task = asyncio.create_task(_sender_loop(ws, response_queue))

    await ws._incoming.put("not-json{{{")
    await asyncio.sleep(0.2)

    error_lines = [
        line for line in ws.sent if json.loads(line).get("type") == "error"
    ]
    assert len(error_lines) == 1
    err = json.loads(error_lines[0])
    assert err["id"] == 0
    assert "Invalid JSON" in err["message"]

    await ws._incoming.put(None)
    await asyncio.wait_for(recv_task, timeout=5.0)
    send_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await send_task
