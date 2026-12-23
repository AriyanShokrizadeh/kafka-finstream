from datetime import datetime
from decimal import Decimal, InvalidOperation
from uuid import UUID


def validate(event: dict) -> dict:
    if not isinstance(event, dict):
        raise ValueError("Expected an object")

    try:
        UUID(event["event_id"])
        amount = Decimal(str(event["amount"]))
        sequence = event["sequence"]
        timestamp_value = event["timestamp"]
        if not isinstance(timestamp_value, str):
            raise ValueError("Invalid timestamp")
        timestamp = datetime.fromisoformat(timestamp_value.replace("Z", "+00:00"))

        exponent = amount.as_tuple().exponent
        if (
            not amount.is_finite()
            or amount <= 0
            or not isinstance(exponent, int)
            or exponent < -2
            or amount >= 10**16
        ):
            raise ValueError("Invalid amount")

        if not isinstance(event["account_id"], str) or not event["account_id"]:
            raise ValueError("Invalid account")

        if event["event_type"] not in {"deposit", "withdrawal", "transfer"}:
            raise ValueError("Invalid event type")

        if event["currency"] != "USD":
            raise ValueError("Invalid currency")

        if type(sequence) is not int or not 0 <= sequence < 2**63:
            raise ValueError("Invalid sequence")

        if timestamp.tzinfo is None:
            raise ValueError("Timestamp must include timezone")

    except (KeyError, TypeError, InvalidOperation, AttributeError) as exc:
        raise ValueError("Invalid event fields") from exc

    return {**event, "amount": amount}
