"""Validation rules for incoming messages."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.models import ConversionRequestMessage, ConversionRequestPayload


def test_payload_date_rejects_naive_datetime() -> None:
    with pytest.raises(ValidationError) as exc:
        ConversionRequestPayload(
            marketId=1,
            selectionId=2,
            odds=1.0,
            stake=Decimal("10"),
            currency="USD",
            date=datetime(2021, 5, 18, 21, 32, 42),
        )
    assert "timezone-aware" in str(exc.value).lower()


def test_parse_incoming_dict_accepts_z_suffix() -> None:
    msg = ConversionRequestMessage.model_validate(
        {
            "type": "message",
            "id": 1,
            "payload": {
                "marketId": 1,
                "selectionId": 2,
                "odds": 2.0,
                "stake": "100.00",
                "currency": "USD",
                "date": "2021-05-18T21:32:42.324Z",
            },
        }
    )
    assert msg.payload.date.tzinfo is not None
    assert msg.payload.date.utcoffset() is not None
