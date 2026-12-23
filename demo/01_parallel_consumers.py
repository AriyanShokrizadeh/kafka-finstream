from demo.common import (
    caught_up,
    complete,
    execute,
    group_rows,
    kafka,
    publish,
    scale,
    wait,
)


def scenario(run):
    scale("analytics", 2)
    target = publish(run)
    complete(run)
    caught_up("analytics", target)

    def assigned_to_two_members():
        rows = group_rows("analytics")
        members = {row[6] for row in rows if len(row) > 6 and row[6] != "-"}
        return len(rows) == 3 and len(members) >= 2

    wait(assigned_to_two_members)
    members = kafka(
        "kafka-consumer-groups.sh",
        "--describe",
        "--group",
        "analytics",
        "--members",
        "--verbose",
    )
    offsets = kafka("kafka-consumer-groups.sh", "--describe", "--group", "analytics")
    return {"members": members, "offsets": offsets}


if __name__ == "__main__":
    raise SystemExit(0 if execute("01_parallel_consumers", scenario) else 1)
