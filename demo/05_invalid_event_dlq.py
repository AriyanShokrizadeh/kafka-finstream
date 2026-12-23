import json

from demo.common import complete, execute, kafka, publish, wait


def scenario(run):
    payload = json.dumps({"invalid": run})
    kafka(
        "kafka-console-producer.sh",
        "--topic",
        "financial.transactions",
        stdin=payload + "\n",
    )
    publish(run)
    complete(run)
    groups = set()

    def received_by_both():
        output = kafka(
            "kafka-console-consumer.sh",
            "--topic",
            "financial.dlq",
            "--from-beginning",
            "--timeout-ms",
            "5000",
        )
        for line in output.splitlines():
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if run in record.get("value", ""):
                groups.add(record.get("consumer_group"))
        return {"analytics", "fraud"} <= groups

    wait(received_by_both)
    return {"invalid_id": run, "dlq_groups": sorted(groups)}


if __name__ == "__main__":
    raise SystemExit(0 if execute("05_invalid_event_dlq", scenario) else 1)
