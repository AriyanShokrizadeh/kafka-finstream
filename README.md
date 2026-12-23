# Kafka Financial Event Processing

A small financial event pipeline built with Python, Apache Kafka, PostgreSQL, and Kubernetes. It demonstrates independent consumer groups, per-account ordering, replay, deduplication, and a dead-letter queue (DLQ).

## Architecture

```mermaid
flowchart LR
    P[Producer] --> T[financial.transactions<br/>3 partitions]
    T --> A[Analytics group<br/>2 consumers]
    T --> F[Fraud group<br/>1 consumer]
    A --> DB[(PostgreSQL<br/>results)]
    F --> DB
    A --> D[financial.dlq]
    F --> D
```

| Component | Responsibility |
|---|---|
| Producer | Generates transactions and publishes them with `account_id` as the key. |
| Kafka | Distributes events across three partitions. Both groups read the full stream. |
| Analytics | Stores the event amount and type for aggregation. |
| Fraud | Flags amounts of at least 10,000 as suspicious. |
| PostgreSQL | Persists one result per `(role, event_id)`. |
| DLQ | Stores invalid messages with their source location and rejection reason. |

## Event and delivery design

| Item | Design |
|---|---|
| Event fields | `event_id`, `account_id`, `event_type`, `amount`, `currency`, `timestamp`, `sequence` |
| Event types | `deposit`, `withdrawal`, `transfer` |
| Message key | `account_id`, keeping one account's events in one partition |
| Consumer groups | `analytics` and `fraud` |
| Offset handling | Auto-commit disabled; synchronous commit after database storage or confirmed DLQ delivery |
| Duplicate handling | PostgreSQL primary key `(role, event_id)` with `ON CONFLICT DO NOTHING` |
| Database retry | Up to five attempts for transient connection errors |
| Producer durability | `acks=all` and idempotent producer |

```mermaid
flowchart TD
    M[Read message] --> V{Valid event and key?}
    V -- Yes --> S[Save result in PostgreSQL]
    S --> C[Commit offset]
    V -- No --> D[Publish to DLQ and confirm delivery]
    D --> C
```

## Run with Minikube

Prerequisites are Docker, Minikube, `kubectl`, and Python with the development dependencies installed. Run commands from the repository root.

| Step | PowerShell command |
|---|---|
| Create configuration | `Copy-Item .env.example .env` (first run only) |
| Install demo dependencies | `python -m pip install -r requirements-dev.txt` |
| Start cluster | `minikube start` |
| Build app image in Minikube | `minikube image build -t finstream:local .` |
| Deploy and verify readiness | `.\scripts\apply-k8s.ps1` |
| Inspect workloads | `kubectl get pods,svc,pvc` |
| Run all experiments | `.\.venv\Scripts\python.exe -m demo.run_all` |

Set `POSTGRES_PASSWORD` in `.env` before deployment. The Kubernetes script derives the database connection URL from `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB`. It waits for Kafka, PostgreSQL, topic creation, application rollouts, and the `results` table. The first run may take several minutes while images download. On macOS/Linux, use `./scripts/apply-k8s.sh`.

## Experiments and reports

| # | Module | What it verifies |
|---|---|---|
| 1 | `demo.01_parallel_consumers` | Partition assignment across two Analytics consumers and zero lag. |
| 2 | `demo.02_consumer_failure` | Reassignment and continued processing after a consumer Pod is deleted. |
| 3 | `demo.03_duplicate_events` | Repeated events do not create extra database results. |
| 4 | `demo.04_partition_ordering` | Per-account events stay in one partition and retain sequence order. |
| 5 | `demo.05_invalid_event_dlq` | Both groups route invalid events to the DLQ. |
| 6 | `demo.06_offset_restart` | Offset reset triggers replay without duplicate results. |

Run one experiment with `python -m demo.03_duplicate_events`, or all six with `python -m demo.run_all`. Each experiment writes a readable `results/<scenario>.md` report and a structured `results/<scenario>.json` file. Re-running a scenario replaces its previous report. The default Kubernetes context for demo tools is `minikube`; set `KUBE_CONTEXT` to use another context. Experiments change deployment replicas, delete a consumer Pod, and reset Analytics offsets, so use a test cluster.

## Local Docker Compose

```powershell
docker compose up -d --build
docker compose run --rm producer python -m app.producer --count 100 --seed 42
docker compose logs analytics fraud
docker compose down
```

Compose and Minikube are separate execution paths. For Compose, ensure the password in `DATABASE_INTERNAL_URL` matches `POSTGRES_PASSWORD` in `.env`. `docker compose down` retains database volumes.

## Checks and report

| Purpose | Command or file |
|---|---|
| Unit tests | `python -m pytest -q` |
| Lint | `python -m ruff check .` |
| Technical report | [`docs/technical-report-annotated.docx`](docs/technical-report-annotated.docx) |
| Experiment evidence | `results/*.md` and `results/*.json` |

The deployment uses one Kafka broker and replication factor 1. Broker failure tolerance and the optional multi-broker experiment are outside this implementation. Kafka distributes events; PostgreSQL holds the consumer outputs and is not an authoritative banking ledger.
