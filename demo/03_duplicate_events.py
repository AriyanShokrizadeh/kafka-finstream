from uuid import NAMESPACE_URL, uuid5

from demo.common import (
    caught_up,
    complete,
    count_results,
    duplicate_seen,
    execute,
    publish,
)


def scenario(run):
    publish(run)
    complete(run)
    before = count_results(run, 100, "analytics")

    target = publish(run)
    event_id = str(uuid5(NAMESPACE_URL, f"{run}/0"))
    for role in ("analytics", "fraud"):
        caught_up(role, target)
        duplicate_seen(role, event_id)

    after = count_results(run, 100, "analytics")
    if before != after or count_results(run, 100, "fraud") != 100:
        raise AssertionError("Duplicate results")

    return {
        "before": before,
        "after": after,
        "expected": 100,
        "replay_bounds": target,
        "duplicate_event": event_id,
    }


if __name__ == "__main__":
    raise SystemExit(0 if execute("03_duplicate_events", scenario) else 1)
