"""
HTTP client for historical FX rates via exchangerate.host, in-memory TTL cache,
and single-flight locking.

``get_historical_rate_to_eur`` accepts a timezone-aware instant; the HTTP ``date``
parameter is the **UTC calendar day** (YYYY-MM-DD) containing that instant.
Cache and asyncio lock keys use **UTC time truncated to whole seconds**
(YYYY-MM-DDTHH:MM:SS), so two requests in the same UTC second share one entry.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import aiohttp
from cachetools import TTLCache

logger = logging.getLogger(__name__)

_DEFAULT_EXCHANGERATE_BASE = "https://api.exchangerate.host"

_CACHE_MAXSIZE = 1000
_CACHE_TTL_SECONDS = 7200

_HTTP_MAX_ATTEMPTS = 4
_HTTP_BACKOFF_BASE_SEC = 0.25
_HTTP_BACKOFF_CAP_SEC = 8.0
_HTTP_RETRY_AFTER_CAP_SEC = 60.0


class ExchangeRateError(Exception):
    """Raised when a rate cannot be fetched or is not available for the given inputs."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message: str = message


def _ensure_utc(dt: datetime) -> datetime:
    """Return ``dt`` in UTC; raise if ``dt`` is naive."""
    if dt.tzinfo is None:
        raise ExchangeRateError(
            "rate_date must be timezone-aware (naive datetimes are not accepted)"
        )
    return dt.astimezone(timezone.utc)


def _utc_instant_iso_seconds(dt: datetime) -> str:
    """UTC instant as ``YYYY-MM-DDTHH:MM:SS`` (microseconds stripped)."""
    utc = _ensure_utc(dt).replace(microsecond=0)
    return utc.strftime("%Y-%m-%dT%H:%M:%S")


def _utc_calendar_date_iso(dt: datetime) -> str:
    """Calendar date in UTC containing ``dt``, as ``YYYY-MM-DD``."""
    return _ensure_utc(dt).date().isoformat()


def _parse_retry_after_seconds(headers: Mapping[str, Any]) -> float | None:
    """If ``Retry-After`` is a positive integer delay in seconds, return it (else None)."""
    raw = headers.get("Retry-After") or headers.get("retry-after")
    if raw is None:
        return None
    try:
        sec = int(str(raw).strip())
    except ValueError:
        return None
    if sec < 0:
        return None
    return float(min(sec, _HTTP_RETRY_AFTER_CAP_SEC))


def _backoff_seconds(attempt_index: int) -> float:
    """Exponential backoff starting at ``_HTTP_BACKOFF_BASE_SEC``, capped."""
    return min(
        _HTTP_BACKOFF_BASE_SEC * (2**attempt_index),
        _HTTP_BACKOFF_CAP_SEC,
    )


def _failure_message_from_api_json(parsed: Mapping[str, Any]) -> str | None:
    """Short user-facing text from exchangerate.host error payloads, if any."""
    err = parsed.get("error")
    if isinstance(err, dict):
        info = err.get("info")
        if isinstance(info, str) and info.strip():
            return info.strip()
    info = parsed.get("info")
    if isinstance(info, str) and info.strip():
        return info.strip()
    return None


def _parse_exchangerate_convert_json(body_text: str) -> Decimal:
    """Parse ``/convert`` JSON; on ``success: true`` return ``info['quote']`` as Decimal."""
    try:
        parsed: Any = json.loads(body_text)
    except json.JSONDecodeError as exc:
        raise ExchangeRateError(f"Invalid JSON from rate API: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ExchangeRateError("Rate API root JSON must be an object")

    if not parsed.get("success"):
        msg = _failure_message_from_api_json(parsed)
        raise ExchangeRateError(msg or "Rate API request failed (success: false)")

    info = parsed.get("info")
    if not isinstance(info, dict):
        raise ExchangeRateError("Rate API response missing 'info' object")

    raw_quote = info.get("quote")
    if raw_quote is None:
        msg = _failure_message_from_api_json(parsed)
        raise ExchangeRateError(
            msg or "Rate API response missing conversion quote (info.quote)"
        )

    try:
        return Decimal(str(raw_quote))
    except Exception as exc:
        raise ExchangeRateError(f"Invalid quote value in API response: {raw_quote!r}") from exc


class ExchangeRateProvider:
    """
    Fetches historical daily rates into EUR with TTL caching and per-key single-flight.

    Cache and lock keys are ``(currency.upper(), utc_instant_iso_seconds)``.
    The HTTP ``date`` query uses the UTC calendar day for that instant.
    """

    def __init__(
        self,
        session: aiohttp.ClientSession,
        access_key: str,
        *,
        api_base_url: str = _DEFAULT_EXCHANGERATE_BASE,
        cache_maxsize: int = _CACHE_MAXSIZE,
        cache_ttl_seconds: int = _CACHE_TTL_SECONDS,
    ) -> None:
        self._session = session
        self._access_key = access_key
        self._base_url = api_base_url.rstrip("/")
        self._cache: TTLCache[tuple[str, str], Decimal] = TTLCache(
            maxsize=cache_maxsize,
            ttl=cache_ttl_seconds,
        )
        self._lock_map_guard = asyncio.Lock()
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}

    async def _lock_for_key(self, cache_key: tuple[str, str]) -> asyncio.Lock:
        """Return (and lazily create) an asyncio lock for the given cache key."""
        async with self._lock_map_guard:
            lock = self._locks.get(cache_key)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[cache_key] = lock
            return lock

    async def get_historical_rate_to_eur(
        self,
        target_currency: str,
        rate_date: datetime,
    ) -> Decimal:
        """
        Return the multiplier to convert **one unit** of ``target_currency`` to EUR.

        For ``EUR``, returns ``Decimal('1')`` without calling the API.
        """
        code = target_currency.strip().upper()
        if not code:
            raise ExchangeRateError("Empty currency code")

        if code == "EUR":
            logger.debug("FX identity rate EUR->EUR (no HTTP)")
            return Decimal("1")

        instant_iso = _utc_instant_iso_seconds(rate_date)
        calendar_date_iso = _utc_calendar_date_iso(rate_date)
        cache_key: tuple[str, str] = (code, instant_iso)

        cached = self._cache.get(cache_key)
        if cached is not None:
            logger.debug("FX cache hit %s %s -> EUR = %s", code, instant_iso, cached)
            return cached

        lock = await self._lock_for_key(cache_key)
        async with lock:
            cached = self._cache.get(cache_key)
            if cached is not None:
                logger.debug(
                    "FX cache hit %s %s (after lock) -> EUR = %s",
                    code,
                    instant_iso,
                    cached,
                )
                return cached
            logger.info(
                "FX HTTP fetch %s instant=%s UTC day=%s (cache miss)",
                code,
                instant_iso,
                calendar_date_iso,
            )
            rate = await self._fetch_exchangerate_convert(
                code, calendar_date_iso, instant_iso
            )
            self._cache[cache_key] = rate
            logger.debug("FX stored in cache %s/%s -> EUR = %s", code, instant_iso, rate)
            return rate

    async def _fetch_exchangerate_convert(
        self,
        currency: str,
        calendar_date_iso: str,
        instant_iso: str,
    ) -> Decimal:
        """
        GET ``/convert`` on exchangerate.host with retries on transient failures
        (network, timeout, 5xx, 429). No retries on other 4xx or definitive JSON errors.
        """
        if not self._access_key:
            raise ExchangeRateError(
                "exchangerate.host access_key is empty; configure a valid API access key"
            )

        url = f"{self._base_url}/convert"
        params = {
            "access_key": self._access_key,
            "from": currency,
            "to": "EUR",
            "amount": 1,
            "date": calendar_date_iso,
        }
        last_detail = "unknown"

        for attempt in range(_HTTP_MAX_ATTEMPTS):
            try:
                async with self._session.get(url, params=params) as response:
                    body_text = await response.text()
                    status = response.status

                    if status == 200:
                        return _parse_exchangerate_convert_json(body_text)

                    if status == 429 or 500 <= status <= 599:
                        last_detail = (
                            f"HTTP {status} for {currency} instant {instant_iso} "
                            f"(UTC day {calendar_date_iso}): {body_text[:200]}"
                        )
                        if attempt >= _HTTP_MAX_ATTEMPTS - 1:
                            break
                        if status == 429:
                            ra = _parse_retry_after_seconds(response.headers)
                            delay = ra if ra is not None else _backoff_seconds(attempt)
                        else:
                            delay = _backoff_seconds(attempt)
                        logger.warning(
                            "Rate API transient error (attempt %s/%s): %s; sleeping %.2fs",
                            attempt + 1,
                            _HTTP_MAX_ATTEMPTS,
                            last_detail,
                            delay,
                        )
                        await asyncio.sleep(delay)
                        continue

                    raise ExchangeRateError(
                        f"Rate API HTTP {status} for {currency} instant {instant_iso} "
                        f"(UTC day {calendar_date_iso}): {body_text[:500]}"
                    )

            except asyncio.TimeoutError as exc:
                last_detail = f"timeout: {exc}"
                if attempt >= _HTTP_MAX_ATTEMPTS - 1:
                    raise ExchangeRateError(
                        f"Rate API failed after {_HTTP_MAX_ATTEMPTS} attempts for "
                        f"{currency} instant {instant_iso} (UTC day {calendar_date_iso}). "
                        f"Last error: {last_detail}"
                    ) from exc
                delay = _backoff_seconds(attempt)
                logger.warning(
                    "Rate API timeout (attempt %s/%s); sleeping %.2fs",
                    attempt + 1,
                    _HTTP_MAX_ATTEMPTS,
                    delay,
                )
                await asyncio.sleep(delay)

            except aiohttp.ClientError as exc:
                last_detail = f"network: {exc}"
                if attempt >= _HTTP_MAX_ATTEMPTS - 1:
                    raise ExchangeRateError(
                        f"Rate API failed after {_HTTP_MAX_ATTEMPTS} attempts for "
                        f"{currency} instant {instant_iso} (UTC day {calendar_date_iso}). "
                        f"Last error: {last_detail}"
                    ) from exc
                delay = _backoff_seconds(attempt)
                logger.warning(
                    "Rate API client error (attempt %s/%s): %s; sleeping %.2fs",
                    attempt + 1,
                    _HTTP_MAX_ATTEMPTS,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)

        raise ExchangeRateError(
            f"Rate API failed after {_HTTP_MAX_ATTEMPTS} attempts for "
            f"{currency} instant {instant_iso} (UTC day {calendar_date_iso}). "
            f"Last error: {last_detail}"
        )


__all__ = ["ExchangeRateError", "ExchangeRateProvider"]
