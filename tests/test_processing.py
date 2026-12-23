from decimal import Decimal
from uuid import uuid4

import pytest

from app.events import validate
from app.processing import process_analytics, process_fraud


@pytest.fixture
def event():
    return {
        "event_id": str(uuid4()),
        "account_id": "account-1",
        "event_type": "deposit",
        "amount": "10000.00",
        "currency": "USD",
        "sequence": 0,
        "timestamp": "2026-01-01T00:00:00Z",
    }


def test_processing(event):
    validated = validate(event)
    amount = Decimal("10000.00")

    assert validated["amount"] == amount
    assert process_analytics(validated) == {"amount": amount, "event_type": "deposit"}
    assert process_fraud(validated)["suspicious"] is True


@pytest.mark.parametrize(("amount", "suspicious"), [("9999.99", False), ("10000.00", True)])
def test_fraud_threshold(event, amount, suspicious):
    validated = validate({**event, "amount": amount})
    assert process_fraud(validated)["suspicious"] is suspicious


@pytest.mark.parametrize("amount", ["-1", "NaN", "Infinity", "1.001", "bad"])
def test_invalid_amount(event, amount):
    with pytest.raises(ValueError):
        validate({**event, "amount": amount})


def test_missing_event_id(event):
    del event["event_id"]
    with pytest.raises(ValueError):
        validate(event)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_id", "invalid"),
        ("account_id", ""),
        ("event_type", "unknown"),
        ("currency", "EUR"),
        ("sequence", -1),
        ("sequence", True),
        ("timestamp", "not-a-date"),
        ("timestamp", "2026-01-01T00:00:00"),
    ],
)
def test_invalid_fields(event, field, value):
    with pytest.raises(ValueError):
        validate({**event, field: value})


@pytest.mark.parametrize("value", [None, [], "invalid"])
def test_invalid_payload(value):
    with pytest.raises(ValueError):
        validate(value)
