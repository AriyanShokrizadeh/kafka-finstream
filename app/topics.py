import argparse
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from app.config import BOOTSTRAP, DLQ, TOPIC

TOPICS = (TOPIC, DLQ)
PARTITIONS = 3


def check_topics(metadata):
    for name in TOPICS:
        topic = metadata.topics.get(name)
        if not topic or topic.error:
            raise RuntimeError(f"Topic unavailable: {name}")
        if len(topic.partitions) < PARTITIONS:
            raise RuntimeError(f"Topic requires {PARTITIONS} partitions: {name}")


def topics_available(metadata) -> bool:
    return all(name in metadata.topics and not metadata.topics[name].error for name in TOPICS)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", action="store_true")
    args = parser.parse_args()

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})

    for _ in range(60):
        try:
            metadata = admin.list_topics(timeout=3)
            if metadata.brokers and (not args.wait or topics_available(metadata)):
                break
        except KafkaException:
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Kafka or topics unavailable")

    if not args.wait:
        topics = [
            NewTopic(name, PARTITIONS, replication_factor=1)
            for name in TOPICS
            if name not in metadata.topics
        ]

        if topics:
            for future in admin.create_topics(topics).values():
                try:
                    future.result()
                except KafkaException as exc:
                    if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                        raise

        metadata = admin.list_topics(timeout=10)

    check_topics(metadata)


if __name__ == "__main__":
    main()
