from importlib import import_module

from demo.common import execute

SCENARIOS = (
    "01_parallel_consumers",
    "02_consumer_failure",
    "03_duplicate_events",
    "04_partition_ordering",
    "05_invalid_event_dlq",
    "06_offset_restart",
)


def main():
    outcomes = []
    for name in SCENARIOS:
        print(f"Running {name}...", flush=True)
        module = import_module(f"demo.{name}")
        outcomes.append(execute(name, module.scenario))
    print("\nSummary")
    for name, passed in zip(SCENARIOS, outcomes):
        print(f"  {'PASS' if passed else 'FAIL':<4}  {name}")
    print(f"Passed {sum(outcomes)}/{len(outcomes)}. JSON reports: results/")
    raise SystemExit(0 if all(outcomes) else 1)


if __name__ == "__main__":
    main()
