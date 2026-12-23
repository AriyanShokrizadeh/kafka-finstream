from uuid import NAMESPACE_URL, uuid5

from demo.common import (
    caught_up,
    complete,
    count_results,
    duplicate_seen,
    execute,
    kafka,
    publish,
    scale,
    wait,
)


def scenario(run):
    bounds = publish(run)
    complete(run)
    caught_up("analytics", bounds)
    before = kafka("kafka-consumer-groups.sh", "--describe", "--group", "analytics")

    scale("analytics", 0)
    resets = []
    try:
        wait(
            lambda: (
                "Empty"
                in kafka(
                    "kafka-consumer-groups.sh", "--describe", "--group", "analytics", "--state"
                )
            )
        )
        for partition, (start, _) in bounds.items():
            output = kafka(
                "kafka-consumer-groups.sh",
                "--group",
                "analytics",
                "--topic",
                f"financial.transactions:{partition}",
                "--reset-offsets",
                "--to-offset",
                str(start),
                "--execute",
            )
            if "Error:" in output or str(start) not in output:
                raise RuntimeError(f"Offset reset failed: {output}")
            resets.append(output)
    finally:
        scale("analytics", 2)

    caught_up("analytics", bounds)
    event_id = str(uuid5(NAMESPACE_URL, f"{run}/0"))
    duplicate_seen("analytics", event_id)
    count = count_results(run, 100, "analytics")
    if count != 100:
        raise AssertionError(f"Unexpected result count: {count}")

    return {
        "previous_offsets": before,
        "resets": resets,
        "bounds": bounds,
        "replay_event_id": event_id,
        "results": count,
    }


if __name__ == "__main__":
    raise SystemExit(0 if execute("06_offset_restart", scenario) else 1)
