"""
Pydantic V2 models for WebSocket message validation and serialization.

Covers heartbeat, conversion request/success, and error payloads per TASK.md.
"""

from __future__ import annotations

import json
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Annotated, Any, Literal, Union

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
    field_serializer,
    field_validator,
)

# --- Quantization for EUR stake (5 decimal places, half-up) ---

_STAKE_QUANT = Decimal("0.00001")


def quantize_stake_eur(value: Decimal | str | float | int) -> Decimal:
    """Round a stake to exactly five decimal places (half-up), as required for responses."""
    d = value if isinstance(value, Decimal) else Decimal(str(value))
    return d.quantize(_STAKE_QUANT, rounding=ROUND_HALF_UP)


# --- Incoming messages (from currency-assignment) ---


class HeartbeatIncoming(BaseModel):
    """Peer heartbeat; no additional fields."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["heartbeat"] = "heartbeat"


class ConversionRequestPayload(BaseModel):
    """Payload of a conversion request."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    marketId: int = Field(..., description="Market identifier")
    selectionId: int = Field(..., description="Selection identifier")
    odds: float = Field(..., description="Odds value from the request")
    stake: Decimal = Field(..., description="Stake in the source currency")
    currency: str = Field(..., min_length=1, description="Source currency code, e.g. USD")
    date: datetime = Field(
        ...,
        description=(
            "Request timestamp used with the source currency to select the FX rate "
            "(timezone-aware ISO-8601); the service derives a UTC-second cache key and a "
            "UTC calendar day for the rate API from this instant."
        ),
    )

    @field_validator("date")
    @classmethod
    def _date_must_be_timezone_aware(cls, value: datetime) -> datetime:
        """TASK.md / EXECUTION_PLAN: rate validity is defined at an instant; naive datetimes are rejected."""
        if value.tzinfo is None:
            raise ValueError(
                "payload.date must be timezone-aware (e.g. suffix Z or a numeric offset); "
                "see TASK.md requirement on the rate valid at this instant"
            )
        return value


class ConversionRequestMessage(BaseModel):
    """Currency conversion request envelope."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["message"] = "message"
    id: int = Field(..., description="Request id; must be echoed in the response")
    payload: ConversionRequestPayload


IncomingMessage = Annotated[
    Union[HeartbeatIncoming, ConversionRequestMessage],
    Field(discriminator="type"),
]

_incoming_adapter: TypeAdapter[HeartbeatIncoming | ConversionRequestMessage] = TypeAdapter(
    IncomingMessage
)


# --- Outgoing messages (to currency-assignment) ---


class HeartbeatOutgoing(BaseModel):
    """Heartbeat sent by this client (same JSON shape as incoming)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["heartbeat"] = "heartbeat"


class ConversionSuccessPayload(BaseModel):
    """Successful conversion payload; stake is EUR, rounded to five decimals."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    marketId: int
    selectionId: int
    odds: float
    stake: Decimal
    currency: Literal["EUR"] = "EUR"
    date: datetime

    @field_validator("stake", mode="before")
    @classmethod
    def _round_stake(cls, value: Any) -> Decimal:
        return quantize_stake_eur(value)

    @field_serializer("stake", when_used="json")
    def _serialize_stake_json(self, value: Decimal) -> float:
        q = quantize_stake_eur(value)
        return float(q)


class ConversionSuccessMessage(BaseModel):
    """Successful conversion response envelope."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["message"] = "message"
    id: int
    payload: ConversionSuccessPayload


class ConversionErrorMessage(BaseModel):
    """Error response; mirrors TASK.md format."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["error"] = "error"
    id: int
    message: str


# --- Parsing and error helpers ---


def parse_incoming_dict(data: dict[str, Any]) -> HeartbeatIncoming | ConversionRequestMessage:
    """
    Validate a decoded JSON object into the correct incoming message model.

    Raises:
        ValidationError: If the object is not a valid heartbeat or conversion request.
    """
    return _incoming_adapter.validate_python(data)


def parse_incoming_str(raw: str) -> HeartbeatIncoming | ConversionRequestMessage:
    """
    Parse a JSON string from the WebSocket into a typed incoming message.

    Raises:
        json.JSONDecodeError: If the string is not valid JSON.
        ValidationError: If the JSON does not match a known message shape.
    """
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        raise ValidationError.from_exception_data(
            "IncomingMessage",
            [{"type": "dict_type", "loc": (), "msg": "Root JSON value must be an object"}],
        )
    return parse_incoming_dict(obj)


def try_extract_request_id(data: dict[str, Any]) -> int | None:
    """
    Best-effort extraction of `id` from a partially structured dict (e.g. after parse failure).

    Returns:
        The integer id if present and valid, otherwise None.
    """
    raw = data.get("id")
    if raw is None:
        return None
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def conversion_error_message(
    request_id: int,
    error_detail: str,
    *,
    prefix: str = "Unable to convert stake. Error: ",
) -> ConversionErrorMessage:
    """
    Build a standardized error message for the upstream service.

    Args:
        request_id: Echo of the request id when known; use ``0`` if unknown.
        error_detail: Human-readable explanation (replaces ``@@@`` in TASK.md).
        prefix: Fixed prefix required by the task specification.
    """
    return ConversionErrorMessage(
        type="error",
        id=request_id,
        message=f"{prefix}{error_detail}",
    )


def conversion_error_from_validation(
    err: ValidationError,
    *,
    fallback_request_id: int = 0,
) -> ConversionErrorMessage:
    """
    Produce a ConversionErrorMessage from a Pydantic ValidationError (malformed request).

    Args:
        err: The validation error from parsing an incoming message.
        fallback_request_id: Used when the payload did not contain a usable ``id``.
    """
    # Keep message concise for the wire; full details can be logged by the caller.
    errors = err.errors()
    first = errors[0] if errors else {}
    loc = ".".join(str(x) for x in first.get("loc", ()))
    msg = first.get("msg", "Validation failed")
    detail = f"{msg}" + (f" (at {loc})" if loc else "")
    return conversion_error_message(fallback_request_id, detail)


def outgoing_message_to_json_str(model: BaseModel) -> str:
    """
    Serialize an outgoing Pydantic model to a compact JSON string for the WebSocket.

    Uses JSON-compatible mode so datetimes and quantized stakes encode per field serializers.
    """
    return model.model_dump_json()


__all__ = [
    "ConversionErrorMessage",
    "ConversionRequestMessage",
    "ConversionRequestPayload",
    "ConversionSuccessMessage",
    "ConversionSuccessPayload",
    "HeartbeatIncoming",
    "HeartbeatOutgoing",
    "IncomingMessage",
    "conversion_error_from_validation",
    "conversion_error_message",
    "outgoing_message_to_json_str",
    "parse_incoming_dict",
    "parse_incoming_str",
    "quantize_stake_eur",
    "try_extract_request_id",
]
