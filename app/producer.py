import argparse
import json
import random
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from confluent_kafka import Producer

from app.config import BOOTSTRAP, TOPIC

EVENT_TYPES = ("deposit", "withdrawal", "transfer")
PRODUCER_CONFIG = {
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
}


def generate(count: int, seed: int, run: str) -> Iterator[dict]:
    randomizer = random.Random(seed)

    for index in range(count):
        cents = randomizer.randint(1, 1_500_000)

        yield {
            "event_id": str(uuid5(NAMESPACE_URL, f"{run}/{index}")),
            "account_id": f"account-{index % 10}",
            "event_type": randomizer.choice(EVENT_TYPES),
            "amount": f"{cents // 100}.{cents % 100:02d}",
            "currency": "USD",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "sequence": index // 10,
        }


def publish(
    count: int,
    seed: int,
    run: str,
    delay: float = 0.0,
) -> dict[int, list[int]]:
    errors: list[str] = []
    offsets: dict[int, list[int]] = {}

    def on_delivery(error, message) -> None:
        if error:
            errors.append(str(error))
            return

        partition = message.partition()
        offset = message.offset()
        bounds = offsets.setdefault(partition, [offset, offset + 1])

        bounds[0] = min(bounds[0], offset)
        bounds[1] = max(bounds[1], offset + 1)

    producer = Producer(PRODUCER_CONFIG)

    for event in generate(count, seed, run):
        value = json.dumps(event)

        while True:
            try:
                producer.produce(
                    TOPIC,
                    key=event["account_id"],
                    value=value,
                    callback=on_delivery,
                )
                break
            except BufferError:
                producer.poll(1)

        producer.poll(0)

        if delay:
            time.sleep(delay)

    pending = producer.flush(30)

    if pending or errors:
        raise RuntimeError(f"Delivery failed: {pending} pending message(s), {errors}")

    return offsets


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish financial events to Kafka")
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run")
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Publish batches continuously",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Delay between messages in seconds",
    )

    args = parser.parse_args()

    if args.count <= 0:
        parser.error("--count must be greater than zero")

    if args.delay < 0:
        parser.error("--delay cannot be negative")

    if args.serve and args.run:
        parser.error("--run cannot be used with --serve")

    return args


def main() -> None:
    args = parse_args()

    while True:
        run = args.run or str(time.time_ns())
        offsets = publish(args.count, args.seed, run, args.delay)

        print(f"Published {args.count} events for {run}", flush=True)
        print(json.dumps(offsets), flush=True)

        if not args.serve:
            return

        time.sleep(30)


if __name__ == "__main__":
    main()
