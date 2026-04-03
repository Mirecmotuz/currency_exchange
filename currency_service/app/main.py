"""
Application entrypoint: aiohttp session, queues, FX provider, workers, WebSocket client.

Graceful shutdown on SIGINT/SIGTERM where supported: cancel the WebSocket task, drain
``request_queue``, cancel workers, and close the ``ClientSession``. On Windows, SIGINT
is handled via ``signal`` / ``KeyboardInterrupt`` when ``add_signal_handler`` is unavailable.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import sys
from pathlib import Path
from typing import NoReturn

import aiohttp
from dotenv import load_dotenv

# ``currency_service/.env`` (sibling of ``app/``) — loaded before any ``os.environ`` reads.
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

from app.exchange import ExchangeRateProvider
from app.models import ConversionRequestMessage
from app.processor import (
    DEFAULT_WORKER_COUNT,
    ConversionResponseMessage,
    spawn_conversion_workers,
)
from app.ws_client import DEFAULT_UPSTREAM_WS_URI, run_websocket_client_forever

logger = logging.getLogger(__name__)


def _resolve_log_level() -> int:
    """``LOG_LEVEL`` env: DEBUG, INFO, WARNING, ERROR (default INFO)."""
    name = os.environ.get("LOG_LEVEL", "INFO").strip().upper()
    return getattr(logging, name, logging.INFO)


def _configure_logging() -> None:
    level = _resolve_log_level()
    if logging.getLogger().handlers:
        logging.getLogger().setLevel(level)
        logging.getLogger("app").setLevel(level)
        return
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stderr,
    )


def _install_shutdown_handlers(shutdown: asyncio.Event) -> None:
    """Register signal handlers that set ``shutdown`` (Unix: event loop; Windows: SIGINT fallback)."""
    loop = asyncio.get_running_loop()

    def _trigger() -> None:
        shutdown.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _trigger)
        except (NotImplementedError, RuntimeError):
            if sig == signal.SIGINT:

                def _win_handler(signum: int, frame: object | None) -> None:
                    loop.call_soon_threadsafe(shutdown.set)

                signal.signal(signal.SIGINT, _win_handler)


def _exchange_provider_kwargs() -> dict[str, str]:
    """Optional ``api_base_url`` when ``EXCHANGE_API_BASE_URL`` is set (no trailing slash)."""
    raw = os.environ.get("EXCHANGE_API_BASE_URL", "").strip()
    if raw:
        return {"api_base_url": raw}
    return {}


def _require_exchange_api_access_key() -> str:
    """
    exchangerate.host requires a non-empty access key before the provider may run.

    Returns stripped ``EXCHANGE_API_ACCESS_KEY`` or logs and terminates the process.
    """
    key = os.environ.get("EXCHANGE_API_ACCESS_KEY", "").strip()
    if not key:
        logger.error(
            "Chýba API kľúč pre exchangerate.host; nastavte premennú prostredia "
            "EXCHANGE_API_ACCESS_KEY."
        )
        sys.exit(1)
    return key


def _websocket_uri() -> str:
    return os.environ.get("CURRENCY_ASSIGNMENT_WS_URI", "").strip() or DEFAULT_UPSTREAM_WS_URI


async def _run_until_shutdown(
    shutdown: asyncio.Event,
    ws_task: asyncio.Task[None],
) -> None:
    wait_shutdown = asyncio.create_task(shutdown.wait(), name="shutdown-wait")
    try:
        done, pending = await asyncio.wait(
            {ws_task, wait_shutdown},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        for task in done:
            if task is not wait_shutdown and not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    logger.error("WebSocket task failed: %s", exc, exc_info=exc)
    finally:
        wait_shutdown.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await wait_shutdown


async def async_main() -> None:
    """Run the full stack until shutdown: stop WS, drain the request queue, cancel workers."""
    _configure_logging()
    access_key = _require_exchange_api_access_key()
    shutdown = asyncio.Event()
    _install_shutdown_handlers(shutdown)

    request_queue: asyncio.Queue[ConversionRequestMessage] = asyncio.Queue()
    response_queue: asyncio.Queue[ConversionResponseMessage] = asyncio.Queue()
    ws_uri = _websocket_uri()

    base_override = os.environ.get("EXCHANGE_API_BASE_URL", "").strip()
    if base_override:
        fx_label = f"exchangerate.host (EXCHANGE_API_BASE_URL={base_override})"
    else:
        fx_label = "exchangerate.host (default base https://api.exchangerate.host)"

    async with aiohttp.ClientSession() as session:
        provider = ExchangeRateProvider(
            session,
            access_key,
            **_exchange_provider_kwargs(),
        )
        logger.info(
            "Starting conversion service: workers=%s ws_uri=%s fx_api=%s log_level=%s",
            DEFAULT_WORKER_COUNT,
            ws_uri,
            fx_label,
            (os.environ.get("LOG_LEVEL", "INFO").strip() or "INFO").upper(),
        )
        worker_tasks = spawn_conversion_workers(
            DEFAULT_WORKER_COUNT,
            request_queue,
            response_queue,
            provider,
        )
        ws_task = asyncio.create_task(
            run_websocket_client_forever(
                request_queue,
                response_queue,
                uri=ws_uri,
            ),
            name="ws-client",
        )

        try:
            await _run_until_shutdown(shutdown, ws_task)
        finally:
            #thorough ending
            if not ws_task.done():
                ws_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ws_task

            logger.info("Draining request queue...")
            await request_queue.join()

            for t in worker_tasks:
                t.cancel()
            await asyncio.gather(*worker_tasks, return_exceptions=True)

    logger.info("Shutdown complete.")


def main() -> NoReturn:
    """Synchronous entrypoint for ``python -m app.main``."""
    _configure_logging()
    _require_exchange_api_access_key()
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        logger.info("Interrupted.")
    except Exception:
        logger.exception("Fatal error")
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
