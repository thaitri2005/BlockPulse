# Architecture

What is built, how the pieces connect, and where the code lives. The [README](../README.md) gives the short version and the results; for why, see the [plan](PROJECT_PLAN.md); for how to run each part, see the [guides](guides/). Updated with connection pooling, incremental serving sync, API metrics, relative-fee evaluation, multi-seed gate stability, and Kubernetes policy hardening.

## Data flow

```mermaid
flowchart LR
    ws(["WebSocket feed"]) --> raw[("data/raw")]
    raw --> proc["process,<br/>detect"] --> files[("data/processed,<br/>data/screened")]
    files --> gate{"quality<br/>gate"} --> lake[("data/lake")]
    files --> load["load-results,<br/>load-events"] --> pg[("Postgres")]
    lake -. "serving-rebuild /<br/>serving-sync" .-> pg
    pg --> out["API,<br/>Grafana"]
    lake --> sql["DuckDB, Athena,<br/>dbt marts"]
    files --> ml["dataset, model,<br/>registry"]
```

The streaming path starts from the same raw messages and ends in the same lake tables:

```mermaid
flowchart LR
    src["capture-kafka,<br/>kafka-replay"] --> t1[["raw topic"]] --> enr["kafka-enrich"] --> t2[["enriched topic"]]
    t2 --> sink["kafka-lake"] --> slake[("data/lake-stream")]
    slake -. "serving-rebuild /<br/>serving-sync --lake" .-> pg[("Postgres")]
    sink --> prom["Prometheus,<br/>Grafana"]
```

`kafka-enrich` also writes failures to an errors topic, and `lake-compact` merges the streamed lake's closed hours.

Unattended runs wrap the same steps: `collect-loop` captures hourly sessions, `process-pending` brings every finished session up to date (process, screen, lake, compact, log, optional Postgres load), `sync-pending` uploads to S3. On AWS these run as systemd services on one instance ([08](guides/08-aws.md)). Airflow runs the same commands as a DAG, one run per UTC day (`process-pending --date`), with date-scoped `dbt` and retries ([13](guides/13-airflow.md)):

```mermaid
flowchart LR
    screen --> lake --> load["load<br/>(Postgres)"]
    lake --> dbt["dbt_build<br/>(--date)"]
    prep["prepare_database"] --> load
```

## Where it runs

The pipeline logic is the `blockpulse` package and its CLI. Four runtimes wrap it; none of them contains pipeline logic.

| Runtime | What runs there | Defined in |
| --- | --- | --- |
| A shell on the laptop | Any command by hand; the hourly collection task; `Makefile` shortcuts | `scripts/`, `Makefile` |
| Docker Compose | Kafka (profile `m1`); Postgres, Grafana, Prometheus (`m2`); Airflow (`airflow`). Workers and the API run on the host and connect to these | `compose.yaml` |
| AWS | One EC2 instance running `collect-loop`, `process-pending` and `sync-pending` under systemd, with S3, Glue and Athena. Temporary: it powers off at a deadline | `infra/aws/` |
| Kubernetes (k3d) | Everything downstream of capture as pods in one namespace, from a Helm chart | `infra/k8s/` |

The Kubernetes layout, which mirrors the Compose services:

```mermaid
flowchart LR
    subgraph ns ["namespace blockpulse, Helm release bp"]
        direction LR
        jobs["Jobs (Helm hooks)<br/>db-init, kafka-init"]
        worker["bp-worker<br/>Deployment, 0 or 1"]
        kafka[("bp-kafka<br/>StatefulSet + PVC")]
        sink[("bp-sink<br/>StatefulSet + PVC")]
        maint["bp-maintenance<br/>CronJob, hourly"]
        pg[("bp-postgres<br/>StatefulSet + PVC")]
        api["bp-api<br/>Deployment, 2 pods + PDB"]
        prom["bp-prometheus"]
        graf["bp-grafana"]
        worker <--> kafka --> sink
        maint --> sink
        sink -. "serving-rebuild /<br/>serving-sync --lake" .-> pg
        jobs --> pg
        jobs --> kafka
        api --> pg
        graf --> pg
        graf --> prom --> sink
        prom --> worker
        prom --> api
    end
```

| Object | Runs | Notes |
| --- | --- | --- |
| `bp-postgres`, `bp-kafka`, `bp-sink` | StatefulSets, each with a volume | The only state in the cluster, plus Kafka's committed offsets |
| `bp-db-init`, `bp-kafka-init` | Jobs, after every install and upgrade | Migrations and topics; both apply only what is missing |
| `bp-api` | `blockpulse serve`, 2 pods | Reads the connection string from `Secret/bp-app`; protected by a `PodDisruptionBudget` when `replicas > 1` |
| `bp-worker` | `blockpulse kafka-enrich`, 0 or 1 pod | Off by default; creates the topics in an init container |
| `bp-maintenance` | `lake-compact`, hourly | Optionally `serving-rebuild --lake` (`serveStreamedLake`) or `serving-sync --lake` (`syncStreamedLake`) afterwards |
| `bp-prometheus`, `bp-grafana` | Deployments | Scrape config (sink, worker, API), alert rules and dashboards from ConfigMaps; Prometheus supports an optional PVC (`prometheus.storage`) |
| Policies | `PodDisruptionBudget`, `NetworkPolicy` | `templates/policies.yaml` restricts Postgres (`5432`) and Kafka (`9092`) ingress to pods labeled `app.kubernetes.io/name: blockpulse`; BlockPulse containers drop all Linux capabilities and set `seccompProfile: RuntimeDefault` |

One image, `blockpulse:dev`, runs the API, the worker, the sink and both Jobs with different arguments. State lives only in the three volumes (plus an optional Prometheus PVC) and in Kafka's committed offsets, so any pod can be deleted and its controller recreates it. The streamed lake reaches Postgres through `serving-rebuild --lake` or incremental `serving-sync --lake`, run inside the sink's pod. Airflow is not in the chart; it runs under Compose.

## Design rules

The principles are stated in the [README](../README.md#design-principles). What they mean in the code:

- **Raw is the source of truth.** Finished captures are gzipped (`messages.jsonl.gz`, about 5x smaller); every reader opens either form through `storage.open_capture`.
- **The lake is the analytics store; Postgres is the serving copy.** `serving-rebuild` recreates the Postgres tables from the lake and swaps them in; `serving-sync` tracks imported Parquet files by SHA-256 watermark (`003_serving_watermarks.sql`) for incremental updates.
- **Every stage is idempotent.** Output folders are never overwritten; `process-pending` skips stages whose summary exists; loads rely on unique keys; consumers commit offsets after writing.
- **One implementation per concern.** `features.py`, `detector.py`, the contracts in `lake.py` (which also generate the Glue schema) and `collector.py` are each the only definition of their thing.
- **Runtimes mirror each other.** The Helm chart's defaults copy `compose.yaml`, so results can be compared.
- **Generated data is labelled.** `synth-capture` output carries `source_mode: synthetic`.

## Commands

`python -m blockpulse --help` lists them all, and the root `Makefile` wraps common workflows (`make setup`, `make test`, `make lint`, `make lock-check`, `make up-m1/m2/airflow`, `make k8s-*`).

| Group | Commands | Guide |
| --- | --- | --- |
| Capture and process | `capture`, `process`, `detect`, `lab`, `trace` | [01](guides/01-capture-and-process.md), [02](guides/02-structural-rules.md) |
| Kafka | `kafka-init`, `capture-kafka`, `kafka-replay`, `kafka-archive`, `kafka-enrich`, `kafka-parquet`, `kafka-lake` | [03](guides/03-kafka.md), [12](guides/12-streaming-lake-and-metrics.md) |
| Postgres and API | `db-init`, `load-results`, `load-events`, `serving-sync` (`--resolve-sessions`), `serving-rebuild` (`--resolve-sessions`), `serve` (`/pipeline/status`, `?refresh=true`, `/metrics`) | [04](guides/04-postgres-api-dashboard.md) |
| Lake and SQL | `lake-query`, `lake-schema`, `lake-compact` (the lake itself is built by `process-pending` or `kafka-lake`) | [05](guides/05-lake-and-athena.md) |
| Modelling | `dbt build`, `dbt --date YYYY-MM-DD build`, `dbt docs generate`, any dbt command (`blockpulse dbt ...`) | [11](guides/11-dbt.md) |
| ML evaluation | `build-dataset`, `verify-dataset`, `train-iforest` (`--relative-fee`), `evaluate-iforest`, `sweep`, `gate-stability`, `detectors ...` | [06](guides/06-ml-evaluation.md) |
| Unattended collection | `collect`, `collect-loop`, `process-pending` (`--date` for one day), `sync-pending`, `compact-raw` | [07](guides/07-collection.md), [08](guides/08-aws.md) |
| Orchestration | Airflow DAG `blockpulse_daily` in the `airflow` Compose profile; `airflow backfill create` | [13](guides/13-airflow.md) |
| Kubernetes | `infra/k8s/cluster-up.sh`, `infra/k8s/image-load.sh`, `helm upgrade --install bp infra/k8s/chart/blockpulse` | [14](guides/14-kubernetes.md) |
| Load test and drills | `benchmark batch`, `benchmark streaming`, `drill enrich-crash`, `drill broker-restart`, `drill postgres-crash`; on Kubernetes `drill k8s-enrich-kill`, `drill k8s-broker-kill`, `drill k8s-postgres-kill`; `synth-capture` for generated traffic | [09](guides/09-load-test.md), [10](guides/10-failure-drills.md) |

## Code

Python package `src/blockpulse/` (about 7,100 lines, flat on purpose):

| Module | Lines | Role |
| --- | ---: | --- |
| `capture.py` | 198 | Bounded WebSocket capture, reconnects, gap records |
| `events.py` | 118 | One saved message to normalized lifecycle events |
| `features.py` | 106 | The shared feature function (`transaction-v2`) plus optional rolling-median `relative_fee_rates` |
| `process.py` | 132 | Capture JSONL to events, features and an error report |
| `detector.py`, `detect.py`, `lab.py` | 330 | The three structural rules, offline screening, synthetic rule cases |
| `storage.py` | 115 | Never-overwrite run folders, atomic summaries |
| `kafka_pipeline.py`, `kafka_workers.py` | 606 | Topics, publisher, replay, archive consumer, enrichment consumer (batched checkpoints) |
| `stream_lake.py` | 263 | Enriched topic to lake tables in offset-named micro-batches, through the quality gate, with bounded duplicate memory (`kafka-lake`) |
| `lake_compact.py` | 80 | Merge the streamed lake's small files, one per closed hour (`lake-compact`) |
| `metrics.py` | 142 | Prometheus metrics for the stream sink, enrichment worker and FastAPI service (`ApiMetrics`) |
| `enrichment.py`, `parquet_archive.py` | 373 | Rate-limited REST enrichment; Kafka-to-Parquet archive |
| `db.py`, `results.py`, `lifecycle.py` + `migrations/` | 433 | Postgres `ConnectionPool` and migrations (`003_serving_watermarks.sql`); bulk (`COPY` + set-based merge) loads; lifecycle projection |
| `warehouse.py` | 52 | Runs the dbt project with absolute paths and optional `on` UTC date scoping (`dbt`) |
| `serving.py` | 377 | Atomic `rebuild_serving` and SHA-256 watermark-tracked `serving-sync` with optional `--resolve-sessions` and historical ruleset support |
| `api.py`, `trace.py` | 291 | Read-only FastAPI backed by `ConnectionPool`, TTL-cached `/pipeline/status` (`?refresh=true`), and `/metrics` |
| `lake.py`, `analytics.py` | 358 | Lake contracts, quality gate, partitioned writer, Glue schema export; DuckDB views |
| `dataset.py` | 320 | Checksummed chronological manifests, lake- or JSONL-backed split loading |
| `model.py`, `evaluate.py`, `sweep.py`, `registry.py` | 827 | Isolation Forest (`--relative-fee`), threshold calibration, synthetic sweep, detector registry and multi-seed `evaluate_gate_stability` |
| `collector.py` | 390 | Capture loop, idempotent session processing (all pending, or one start date), lock, S3 upload |
| `benchmark.py` | 206 | Batch and streaming load tests on recorded sessions (`benchmark`) |
| `drills.py` | 201 | Failure drills: worker crash, broker restart, Postgres crash (`drill`) |
| `k8s_drills.py` | 322 | The same drills as pod kills in a k3d cluster (`drill k8s-*`) |
| `synth.py` | 71 | Deterministic synthetic capture sessions for drills (`synth-capture`) |
| `cli.py` | 740 | Command-line entry point dispatching subcommands through group handlers (`_run_*`, `_COMMAND_GROUPS`) |

Elsewhere:

| Path | What it is |
| --- | --- |
| `tests/` | pytest suite (Postgres tests opt in with `BLOCKPULSE_TEST_DSN`; Helm chart tests need `helm`; the Kubernetes drill logic is tested with `kubectl` faked) |
| `analytics/queries/` | Shared SQL, run by DuckDB locally and saved as Athena named queries |
| `analytics/dbt/` | dbt project: staging, intermediate and mart models with tests, over the lake |
| `orchestration/airflow/` | Airflow image (BlockPulse in its own venv) and the `blockpulse_daily` DAG |
| `infra/aws/terraform/` | The AWS collector stack (VPC, instance, S3, IAM, Glue, Athena, budget) and its mocked-provider tests |
| `infra/aws/instance/` | `install.sh`, `deadline-check.sh` and the hardened systemd units that run on the instance |
| `infra/aws/tests/` | Amazon Linux 2023 container rehearsals: bootstrap smoke test and real systemd end to end |
| `infra/aws/build_bundle.py` | Reproducible app zip for the instance |
| `observability/grafana/` | Provisioned datasources (Postgres, Prometheus) and dashboards (data, pipeline health) |
| `observability/prometheus/` | Scrape config (sink, worker, API) and alert rules |
| `compose.yaml` | Profiles `m1` (Kafka), `m2` (Postgres, Grafana, Prometheus) and `airflow` |
| `infra/k8s/` | k3d cluster definition and creation script; the BlockPulse image (`Dockerfile`, `image-load.sh`); Helm chart `chart/blockpulse/` with StatefulSets, Jobs, API + PDB, worker, Grafana, Prometheus (optional PVC), `NetworkPolicy` and seccomp-hardened containers ([14](guides/14-kubernetes.md)) |
| `Makefile` | Developer and cluster shortcuts (`help`, `setup`, `test`, `lint`, `lock-check`, Compose and k3d targets) |
| `scripts/` | Laptop collection task, M2 demo, M3 reproduction |
| `examples/` | Learning exercise 1 and synthetic fixtures |
| `.github/workflows/ci.yml` | CI: lock check, lint (`ruff` rules `E,F,W,I,B,UP`), pytest with Postgres, Terraform checks, shellcheck, container rehearsals, and a k3d cluster with a chart install and one pod-kill drill |

## Technology

| Concern | Choice | Notes |
| --- | --- | --- |
| Language | Python 3.11+ | websockets, confluent-kafka, pyarrow, duckdb, psycopg, FastAPI, scikit-learn |
| Streaming | Apache Kafka 4.3 (KRaft, one broker) | Topics `blockpulse.raw.v1`, `.enriched.v1`, `.errors.v1`; 3 partitions; keyed by capture session |
| Raw and replay | JSONL | Inspectable; byte-identical replay |
| Lake | Parquet + Zstandard, Hive partitions `dt`/`hour` | One file per session per partition |
| SQL | DuckDB locally, Athena in AWS | Same queries; Glue partition projection; 1 GiB scan cap |
| Modelling | dbt-core 1.12 with dbt-duckdb | Marts and data tests over the lake, date-scoped in Airflow via `dts` |
| Serving | PostgreSQL 17, FastAPI, Grafana 12 | Pooled read-only API with TTL-cached status and `/metrics` |
| Orchestration | Apache Airflow 3.3 (standalone, LocalExecutor, SQLite metadata) | Tasks call the `blockpulse` CLI from a separate venv; a one-slot pool guards the data root |
| Kubernetes | k3d (k3s 1.31) and Helm 3 | Kafka, worker, sink, Postgres, API (+ PDB), Prometheus (optional PVC) and Grafana, plus `NetworkPolicy` and container seccomp |
| Metrics | Prometheus 3.5, prometheus-client | Scrapes the stream sink, worker and API (`/metrics`) every 5 s; alert rules for lag, freshness, quarantine, sink down |
| ML | scikit-learn Isolation Forest | Optional `--relative-fee`, multi-seed `gate-stability`, local append-only registry instead of MLflow |
| Infrastructure | Terraform (AWS provider 6.x), systemd on Amazon Linux 2023 | No inbound ports, Session Manager, self-expiring |

## Known limits

- One Kafka broker and one instance: nothing is highly available. The Kubernetes cluster has one node, so it shows self-healing of pods, not survival of a node.
- Scoring is offline (files in, files out); no streaming feature or score worker.
- The streamed lake reaches Postgres in batches via `serving-sync --lake` (or `serving-rebuild --lake`, including optional CronJob syncs), not per-message continuously, and lives in `data/lake-stream`.
- The stream sink makes small files (one per partition per 5-second batch) until `lake-compact` merges each closed hour.
- Postgres is a serving copy on one 512 MB container. Incremental loads slow down as the random-keyed `lifecycle_events` index outgrows memory, so large backfills use `serving-rebuild` ([04](guides/04-postgres-api-dashboard.md#two-ways-data-gets-in)).
- The Kafka-to-Parquet archive writes one file per message (built for restart clarity); the lake is the right-sized store.
- The Helm chart does not include Airflow. Compaction is scheduled in the cluster (a CronJob) but not under Compose, where it is run by hand.
- Kubernetes has run only on generated traffic: in a Linux container environment and in CI, which creates a cluster and runs one pod-kill drill on every push.
- The dataset is final (2.65 million transactions; decision D32). Results on it will not be extended by further collection.
- Historical review context is recorded in ([report](experiments/2026-11-24-design-review.md)).
