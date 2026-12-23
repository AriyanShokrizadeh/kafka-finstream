import argparse
import json
import logging
import time

import psycopg
from confluent_kafka import Consumer, Producer

from app import database
from app.config import BOOTSTRAP, DLQ, DSN, TOPIC
from app.events import validate
from app.processing import process_analytics, process_fraud

log = logging.getLogger(__name__)


def send_dlq(producer, message, reason, role):
    payload = {
        "value": (message.value() or b"").decode("utf-8", "replace"),
        "reason": str(reason),
        "consumer_group": role,
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
    }

    errors = []

    def delivered(error, _message):
        if error:
            errors.append(error)

    producer.produce(
        DLQ,
        key=f"{message.topic()}:{message.partition()}:{message.offset()}",
        value=json.dumps(payload),
        callback=delivered,
    )

    if producer.flush(30) or errors:
        raise RuntimeError(f"DLQ delivery failed: {errors}")


def parse_event(message):
    value = message.value()
    if value is None:
        raise ValueError("Empty Kafka value")

    event = validate(json.loads(value))

    if message.key() != event["account_id"].encode():
        raise ValueError("Account key mismatch")

    return event


def save_with_retry(role, event, detail, message):
    for attempt in range(5):
        try:
            return database.save(DSN, role, event, detail, message)
        except psycopg.OperationalError:
            if attempt == 4:
                raise
            time.sleep(2**attempt)


def process_message(consumer, producer, message, role, processor):
    try:
        event = parse_event(message)
    except (ValueError, TypeError, UnicodeError) as exc:
        send_dlq(producer, message, exc, role)
        log.warning("DLQ partition=%s offset=%s", message.partition(), message.offset())
    else:
        inserted = save_with_retry(role, event, processor(event), message)
        log.info(
            "%s %s partition=%s offset=%s",
            "Processed" if inserted else "Duplicate",
            event["event_id"],
            message.partition(),
            message.offset(),
        )

    consumer.commit(message=message, asynchronous=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=["analytics", "fraud"])
    role = parser.parse_args().role

    logging.basicConfig(level=logging.INFO)

    while True:
        try:
            database.initialize(DSN)
            break
        except psycopg.OperationalError:
            log.exception("Database unavailable")
            time.sleep(3)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": role,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "range",
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "acks": "all",
            "enable.idempotence": True,
        }
    )
    processor = process_analytics if role == "analytics" else process_fraud

    def assigned(_, partitions):
        log.info("Assigned %s partitions=%s", role, [p.partition for p in partitions])

    def revoked(_, partitions):
        log.info("Revoked %s partitions=%s", role, [p.partition for p in partitions])

    consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked)

    try:
        while True:
            message = consumer.poll(1)

            if message is None:
                continue
            if message.error():
                log.error("Kafka: %s", message.error())
                continue

            process_message(consumer, producer, message, role, processor)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
