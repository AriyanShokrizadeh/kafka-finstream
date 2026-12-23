from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from time import monotonic

from demo.common import (
    caught_up,
    complete,
    count_results,
    execute,
    kafka,
    kubectl,
    publish,
    scale,
    wait,
)


def scenario(run):
    scale("analytics", 2)
    pods = kubectl("get", "pods", "-l", "app=analytics", "-o", "name").splitlines()
    if not pods:
        raise AssertionError("No analytics pods available")

    with ThreadPoolExecutor(max_workers=1) as executor:
        publishing = executor.submit(publish, run, 100, 0.3)
        wait(lambda: count_results(run, 100, "analytics") > 0)
        before = count_results(run, 100, "analytics")
        if before >= 100 or publishing.done():
            raise AssertionError("Publication finished before failure injection")

        since = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        started = monotonic()
        kubectl("delete", pods[0], "--wait=false")

        def assignment_observed():
            try:
                logs = kubectl(
                    "logs",
                    "-l",
                    "app=analytics",
                    "--tail=-1",
                    f"--since-time={since}",
                )
            except RuntimeError as exc:
                if "PodInitializing" in str(exc):
                    return False
                raise
            return "Assigned analytics" in logs

        wait(assignment_observed)
        rebalance_seconds = round(monotonic() - started, 3)
        target = publishing.result()

    complete(run)
    caught_up("analytics", target)
    if count_results(run, 100, "analytics") <= before:
        raise AssertionError("No progress after failure injection")

    kubectl("rollout", "status", "deployment/analytics", "--timeout=120s")
    offsets = kafka(
        "kafka-consumer-groups.sh",
        "--describe",
        "--group",
        "analytics",
    )
    return {
        "deleted": pods[0],
        "processed_before_delete": before,
        "assignment_observed_seconds": rebalance_seconds,
        "published_bounds": target,
        "offsets": offsets,
    }


if __name__ == "__main__":
    raise SystemExit(0 if execute("02_consumer_failure", scenario) else 1)
