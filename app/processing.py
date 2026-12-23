from decimal import Decimal

FRAUD_THRESHOLD = Decimal("10000")


def process_analytics(event: dict) -> dict:
    return {"amount": event["amount"], "event_type": event["event_type"]}


def process_fraud(event: dict) -> dict:
    return {"suspicious": event["amount"] >= FRAUD_THRESHOLD}
