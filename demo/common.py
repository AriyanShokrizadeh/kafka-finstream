import json
import os
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

ROLES = ("analytics", "fraud")
TOPIC = os.getenv("EVENT_TOPIC", "financial.transactions")

KAFKA_POD = "kafka-0"
POSTGRES_POD = "postgres-0"
RESULTS_DIR = Path("results")

Scenario = Callable[[str], dict[str, Any]]


def run_command(
    *args: str,
    stdin: str | None = None,
    allow_output_on_error: bool = False,
) -> str:
    result = subprocess.run(
        args,
        input=stdin,
        text=True,
        capture_output=True,
        timeout=180,
    )

    if result.returncode and not (allow_output_on_error and result.stdout):
        raise RuntimeError(result.stderr or result.stdout)

    return result.stdout.strip()


def kubectl(
    *args: str,
    stdin: str | None = None,
    allow_output_on_error: bool = False,
) -> str:
    return run_command(
        "kubectl",
        "--context",
        os.getenv("KUBE_CONTEXT", "minikube"),
        *args,
        stdin=stdin,
        allow_output_on_error=allow_output_on_error,
    )


def kafka(tool: str, *args: str, stdin: str | None = None) -> str:
    return kubectl(
        "exec",
        "-i",
        KAFKA_POD,
        "--",
        f"/opt/kafka/bin/{tool}",
        "--bootstrap-server",
        "kafka:9092",
        *args,
        stdin=stdin,
        allow_output_on_error=tool == "kafka-console-consumer.sh",
    )


def sql(query: str) -> str:
    return kubectl(
        "exec",
        POSTGRES_POD,
        "--",
        "psql",
        "-U",
        "finance",
        "-d",
        "finance",
        "-At",
        "-c",
        query,
    )


def wait(
    condition: Callable[[], bool],
    timeout: int = 120,
    interval: int = 2,
) -> None:
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        if condition():
            return

        time.sleep(interval)

    raise TimeoutError("Condition was not reached")


# Backward-compatible name
wait_until = wait


def scale(role: str, replicas: int) -> None:
    kubectl(
        "scale",
        "deployment",
        role,
        f"--replicas={replicas}",
    )

    if replicas:
        kubectl(
            "rollout",
            "status",
            f"deployment/{role}",
            "--timeout=120s",
        )
        return

    wait(
        lambda: not kubectl(
            "get",
            "pods",
            "-l",
            f"app={role}",
            "-o",
            "name",
        )
    )


def publish(
    run: str,
    count: int = 100,
    delay: float = 0.0,
) -> dict[int, list[int]]:
    output = kubectl(
        "exec",
        "deployment/producer",
        "--",
        "python",
        "-m",
        "app.producer",
        "--run",
        run,
        "--count",
        str(count),
        "--seed",
        "42",
        "--delay",
        str(delay),
    )

    return json.loads(output.splitlines()[-1])


def event_ids(run: str, count: int) -> str:
    return ",".join(
        f"'{uuid5(NAMESPACE_URL, f'{run}/{index}')}'" for index in range(count)
    )


def count_results(run: str, count: int, role: str) -> int:
    query = f"""
        SELECT count(*)
        FROM results
        WHERE role = '{role}'
          AND event_id IN ({event_ids(run, count)})
    """

    return int(sql(query))


def complete(run: str, count: int = 100) -> None:
    wait(lambda: all(count_results(run, count, role) == count for role in ROLES))


def group_rows(role: str) -> list[list[str]]:
    output = kafka(
        "kafka-consumer-groups.sh",
        "--describe",
        "--group",
        role,
    )

    return [line.split() for line in output.splitlines() if TOPIC in line]


def caught_up(
    role: str,
    target: dict[int, list[int]],
) -> None:
    def is_ready() -> bool:
        offsets = {
            row[2]: int(row[3])
            for row in group_rows(role)
            if len(row) > 3 and row[3].isdigit()
        }

        return all(
            offsets.get(str(partition), -1) >= end
            for partition, (_, end) in target.items()
        )

    wait(is_ready)


def duplicate_seen(role: str, event_id: str) -> None:
    def is_found() -> bool:
        logs = kubectl(
            "logs",
            "-l",
            f"app={role}",
            "--tail=-1",
            "--since=10m",
        )

        return f"Duplicate {event_id} " in logs

    wait(is_found)


def get_metrics(run: str) -> dict[str, dict[str, Any]]:
    query = f"""
        SELECT COALESCE(json_object_agg(role, metrics), '{{}}')
        FROM (
            SELECT
                role,
                json_build_object(
                    'count',
                    count(*),

                    'events_per_second',
                    count(*) / NULLIF(
                        EXTRACT(
                            EPOCH FROM max(processed_at) - min(processed_at)
                        ),
                        0
                    ),

                    'mean_latency_ms',
                    AVG(
                        EXTRACT(
                            EPOCH FROM processed_at - emitted_at
                        ) * 1000
                    ),

                    'p95_latency_ms',
                    percentile_cont(0.95) WITHIN GROUP (
                        ORDER BY EXTRACT(
                            EPOCH FROM processed_at - emitted_at
                        ) * 1000
                    )
                ) AS metrics
            FROM results
            WHERE event_id IN ({event_ids(run, 100)})
            GROUP BY role
        ) AS summary
    """

    return json.loads(sql(query))


def build_summary(
    name: str,
    evidence: dict[str, Any],
) -> str:
    if name == "01_parallel_consumers":
        return "Two analytics consumers shared three partitions; lag is zero."

    if name == "02_consumer_failure":
        return (
            f"Deleted {evidence['deleted']}; partitions were reassigned "
            f"in {evidence['assignment_observed_seconds']} seconds."
        )

    if name == "03_duplicate_events":
        return (
            f"Unique results before and after replay: "
            f"{evidence['before']}/{evidence['after']}."
        )

    if name == "04_partition_ordering":
        return f"Ordered accounts verified: {len(evidence['accounts'])}."

    if name == "05_invalid_event_dlq":
        return f"DLQ received by: {', '.join(evidence['dlq_groups'])}."

    if name == "06_offset_restart":
        return (
            f"Event replayed successfully; " f"unique results: {evidence['results']}."
        )

    return "Scenario completed successfully."


def format_metric(
    metrics: dict[str, Any],
    name: str,
) -> str:
    value = metrics.get(name)
    return "—" if value is None else f"{value:.1f}"


def build_markdown(result: dict[str, Any]) -> str:
    lines = [
        f"# {result['scenario']}",
        "",
        f"**Result:** {result['status']}",
        f"**Duration:** {result['seconds']:.1f} seconds",
        "",
    ]

    if result["status"] == "PASS":
        lines.extend(
            [
                result["summary"],
                "",
                "## Performance",
                "",
                "| Consumer | Events | Throughput (events/s) | "
                "Mean latency (ms) | P95 latency (ms) |",
                "|---|---:|---:|---:|---:|",
            ]
        )

        for role in ROLES:
            metrics = result["metrics"].get(role, {})

            lines.append(
                f"| {role} | "
                f"{metrics.get('count', '—')} | "
                f"{format_metric(metrics, 'events_per_second')} | "
                f"{format_metric(metrics, 'mean_latency_ms')} | "
                f"{format_metric(metrics, 'p95_latency_ms')} |"
            )

        lines.extend(["", "## Evidence", ""])

        for key, value in result["evidence"].items():
            title = key.replace("_", " ").title()

            lines.extend(
                [
                    f"### {title}",
                    "",
                    "```text",
                    str(value),
                    "```",
                    "",
                ]
            )
    else:
        lines.extend(
            [
                "## Error",
                "",
                "```text",
                result["error"].strip(),
                "```",
                "",
            ]
        )

    return "\n".join(lines)


def save_reports(
    result: dict[str, Any],
) -> tuple[Path, Path]:
    RESULTS_DIR.mkdir(exist_ok=True)

    scenario = result["scenario"]
    json_file = RESULTS_DIR / f"{scenario}.json"
    markdown_file = RESULTS_DIR / f"{scenario}.md"

    json_file.write_text(
        json.dumps(
            result,
            indent=2,
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )

    markdown_file.write_text(
        build_markdown(result) + "\n",
        encoding="utf-8",
    )

    return json_file, markdown_file


def print_result(
    result: dict[str, Any],
    markdown_file: Path,
    json_file: Path,
) -> None:
    print(
        f"\n{result['scenario']}  "
        f"{result['status']}  "
        f"({result['seconds']:.1f}s)",
        flush=True,
    )

    if result["status"] == "PASS":
        print(f"  {result['summary']}")
        print("  Role       Events   Throughput/s   Mean latency   P95 latency")

        for role in ROLES:
            metrics = result["metrics"].get(role, {})

            count = metrics.get("count", 0)
            rate = metrics.get("events_per_second") or 0
            mean = metrics.get("mean_latency_ms") or 0
            p95 = metrics.get("p95_latency_ms") or 0

            print(
                f"  {role:<10} "
                f"{count:>6}   "
                f"{rate:>12.1f}   "
                f"{mean:>10.1f} ms   "
                f"{p95:>9.1f} ms"
            )
    else:
        for line in result["error"].strip().splitlines():
            print(f"  {line}")

    print(
        f"  Report: {markdown_file}  " f"Data: {json_file}",
        flush=True,
    )


def execute(
    name: str,
    scenario: Scenario,
) -> bool:
    run = str(uuid4())
    started = time.monotonic()

    result: dict[str, Any] = {
        "scenario": name,
        "run": run,
    }

    try:
        evidence = scenario(run)

        result.update(
            evidence=evidence,
            metrics=get_metrics(run),
            status="PASS",
            summary=build_summary(name, evidence),
        )
    except Exception as error:
        result.update(
            status="FAIL",
            error=str(error),
        )

    result["seconds"] = round(
        time.monotonic() - started,
        3,
    )

    json_file, markdown_file = save_reports(result)
    print_result(result, markdown_file, json_file)

    return result["status"] == "PASS"
