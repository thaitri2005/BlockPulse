# BlockPulse: plan and status

Last updated 2026-11-24, when the project was closed. This page says what the project is for, where it stands, what could come next, and which decisions shaped it. How the system works is in [ARCHITECTURE.md](ARCHITECTURE.md); how to run each part is in the [guides](guides/); the dated evidence is in [experiments](experiments/); the step-by-step history is in [archive/milestone-history.md](archive/milestone-history.md).

## 1. Purpose

BlockPulse is a Bitcoin mempool data pipeline built to develop **data engineering** skill on a real live source (decision D18): streaming capture, a partitioned Parquet lake with data-quality checks, SQL analytics locally and in AWS, reproducible evaluation, infrastructure as code, and measured operational behaviour. Anomaly screening is the use case that gives the data a reason to flow.

What the project will not claim:

- A flag means unusual structure, not fraud, illegality or intent.
- A model score is not a probability. There are no independent labels, so no accuracy, precision or recall is claimed.
- One public provider's mempool view is not the whole network, and reconnect gaps are recorded as a lower bound.
- A single-broker, single-node setup is not highly available.
- Public blockchain data can be linked to people: results describe patterns, never address owners.

## 2. Status

**The core roadmap (milestones M0–M3 and steps DE1–DE7) is built on the final 2.65 million transaction dataset (decision D32), followed by reliability and evaluation upgrades.**

| Area | State | Guide |
| --- | --- | --- |
| Capture, processing, structural rules | Done | [01](guides/01-capture-and-process.md), [02](guides/02-structural-rules.md) |
| Kafka ingest, enrichment, replay | Done, including a live `capture-kafka` into the broker ([report](experiments/2026-11-24-live-capture-and-stream-path.md)) | [03](guides/03-kafka.md) |
| Postgres serving, API, Grafana | Done, with connection pooling, TTL caching on `/pipeline/status` (`?refresh=true`), API `/metrics`, and incremental watermark-tracked `serving-sync` | [04](guides/04-postgres-api-dashboard.md) |
| Lake, quality gate, DuckDB and Athena | Done | [05](guides/05-lake-and-athena.md) |
| ML evaluation and detector registry | Done, with optional `--relative-fee` normalization and multi-seed `gate-stability`; rules remain champion | [06](guides/06-ml-evaluation.md) |
| Unattended collection, AWS collector | Done; the AWS stack is torn down | [07](guides/07-collection.md), [08](guides/08-aws.md) |
| Load tests and failure drills | Done | [09](guides/09-load-test.md), [10](guides/10-failure-drills.md) |
| dbt models and tests; the hourly mart refreshable by day | Done (`dbt --date` scopes incremental DAG runs via `dts`) | [11](guides/11-dbt.md) |
| Streaming into the lake, metrics and alerts for the sink and the worker, compaction, serving from the streamed lake | Done; the streamed lake, compaction and stream serving match the batch path row for row on recorded traffic ([report](experiments/2026-11-24-live-capture-and-stream-path.md)) | [12](guides/12-streaming-lake-and-metrics.md) |
| Airflow orchestration | Done | [13](guides/13-airflow.md) |
| Kubernetes: cluster, Helm chart for the whole streaming and serving path, scheduled lake upkeep, pod-kill drills | Done on generated traffic, with `PodDisruptionBudget`, `NetworkPolicy`, `seccompProfile`, and optional Prometheus PVC | [14](guides/14-kubernetes.md) |

## 3. What is left

Historical design review context is recorded in ([review](experiments/2026-11-24-design-review.md)). After completion, several engineering improvements were also implemented in place:
- Multi-seed promotion gate stability runner (`registry.evaluate_gate_stability`, `blockpulse gate-stability`).
- Opt-in rolling-median-normalized fee rate feature (`features.relative_fee_rates`, `train-iforest --relative-fee`, `gate-stability --relative-fee`) while leaving default `FEATURE_SET_VERSION` unchanged.
- Incremental watermark-tracked serving sync (`003_serving_watermarks.sql`, `blockpulse serving-sync`, `--resolve-sessions`, historical ruleset preservation, and Helm `maintenance.syncStreamedLake`).
- Connection pooling (`db.ConnectionPool`), TTL caching on `/pipeline/status` (`?refresh=true`), API `/metrics`, date-scoped `dbt --date`, decomposed `cli.py` dispatch, tighter Ruff lint rules (`B`, `UP`), root `Makefile`, and Helm policy/security hardening.

One platform check has never been run and is not required: the Kubernetes scripts on Windows with Docker Desktop (they run on Linux in CI on every push).

**Remaining optional directions:**

| Item | Why |
| --- | --- |
| Hand-labelled sample (about 200 flagged rows, using the review rubric) | Intentionally excluded; no accuracy claim is made without independent labels |
| True continuous Kafka-to-Postgres stream consumer | `serving-sync` loads new Parquet lake files incrementally in batches; continuous per-message Postgres writes remain unimplemented |
| Airflow in the Helm chart | It is the one service still Compose-only |

Closed, not to be done: a longer AWS collection (D32); managed Kafka (MSK), EKS and RDS, each of which costs more per month than the whole project; entity analysis over address groups, which would need more coverage than this dataset has.

**Where work runs.** Jobs measured in minutes run locally or in a Linux container. Nothing in the remaining list needs AWS.

## 4. Decisions

| ID | Decision | Why / revisit when |
| --- | --- | --- |
| D01 | Transaction-level screening is the core | Well-defined inputs; entity histories need more evidence and state |
| D02 | Kafka is a learning choice | The volume doesn't need it; keep while its lessons justify the overhead |
| D03 | Public source first, replay always available | Cheap; revisit if coverage becomes unusable |
| D04 | One shared feature implementation | No separate training and serving definitions |
| D05 | At-least-once delivery plus idempotent sinks | Exactly-once across Kafka, Postgres and files isn't promised |
| D06 | Rules before ML, both evaluated | A defensible baseline and comparison |
| D07 | No Redis, Flink or custom UI | No proven need |
| D08 | One enrichment worker | Keeps the upstream request budget enforceable |
| D09 | Grafana and a read-only API | Investigation with little frontend work |
| D12 | Cloud runs are temporary | Learn deployment and cost without recurring hosting |
| D13 | Rules stay champion until a model clears the recorded gate | 2026-10-14; revisit with labels or a better model |
| D14 | Local append-only detector registry, not MLflow | Same operations without another service |
| D15 | One collector implementation for every runner | Runners differ only in scheduling, so behaviour and tests are shared |
| D16 | Run a minimal AWS collector before M4 | Days of continuous data; one instance, no NAT, systemd, self-expiring |
| D17 | Infrastructure is tested offline before any deploy; apply and destroy are always manual | Mocked-provider Terraform tests and container rehearsals in CI |
| D18 | The purpose is data engineering skill; work follows the roadmap | 2026-10-16 |
| D19 | One schema and one SQL for local and cloud | The Python lake contract generates the Glue columns; queries are tested in DuckDB first |
| D20 | Manifests declare row order; old manifests keep file order | 2026-10-19: reading from the lake must not silently change recorded results |
| D21 | The laptop runs only minute-scale jobs; hour-scale runs go to a short-lived AWS instance | 2026-10-20: the laptop sleeps and has 16 GB; E3a showed AWS runs are cheap and reliable |
| D22 | Postgres is the serving copy and holds all the data. New sessions merge in bulk (`COPY` into staging, set-based merge); incremental lake syncs use `serving-sync` watermarks and backfills swap tables cleanly with `serving-rebuild` | 2026-10-20: row-by-row loads were 30-52x slower; incremental merges slow down once the random-keyed index outgrows memory; a rebuild loads everything in 10.6 min |
| D24 | dbt models run on DuckDB over the Parquet lake, through a wrapper that sets absolute paths | 2026-10-20: no extra service; views must use absolute paths because DuckDB resolves them when queried |
| D25 | The stream writes the same lake tables as the batch path, with micro-batches named by partition and first offset, deleted and rewritten on replay, and offsets committed after writing | 2026-10-20: exactly-once output on at-least-once delivery without transactions; a separate `data/lake-stream` lets the two paths be compared row for row |
| D26 | Metrics go to Prometheus from a per-process registry; labels are low-cardinality strings (table names or route templates) | 2026-10-20: alert rules use `for` windows so a catching-up replay doesn't fire |
| D27 | Airflow orchestrates the CLI; it doesn't contain pipeline logic. BlockPulse runs from its own venv in the Airflow image, metadata is SQLite, the unit of work is one UTC day of capture starts (`process-pending --date`, `dbt --date`), and a one-slot pool guards the data root | 2026-10-20: one implementation for every runner (D15); Airflow's dependencies never mix with the lock; a pool also covers backfill runs, which `max_active_runs` doesn't |
| D28 | A processing lock is stale when its process is gone (same host) or it is 3 h old, and SIGTERM exits through cleanup | 2026-10-20: a task killed by Airflow after the laptop slept left its lock and blocked every retry |
| D29 | Kafka on Kubernetes is a plain StatefulSet running the same `apache/kafka` image as Compose, not Strimzi or Redpanda | 2026-11-24: the drills must compare like with like (same broker, same version); an operator adds custom resources and about 0.5 GB without changing what the drills prove. Revisit if the goal becomes learning operators |
| D33 | After completion, design weaknesses are fixed only where that can be done in place; anything needing a rebuild is recorded and left | 2026-11-24: a review fixed two (unbounded sink memory, an unmonitored worker) and listed five it left, with reasons ([review](experiments/2026-11-24-design-review.md)) |
| D32 | The dataset is final: no further AWS collection. The project is completed on the 2.65 million transactions already collected | 2026-11-24. The model comparison therefore stays as measured (rules champion, gate failed 2 of 4); its stability is verifiable across seeds via `gate-stability` on the same data |
| D31 | Drills that can't use recorded sessions run on generated captures labelled synthetic (`synth-capture`), and reports say so | 2026-11-24: recorded data is local evidence outside the repository; a deterministic generator also lets drills run anywhere, CI included. Counts from synthetic and recorded runs are never compared |
| D30 | DE7 is developed in an ephemeral Linux container on generated or fixture data; every step is pushed | 2026-11-24: the container has the same memory as the laptop with nothing competing for it; the recorded dataset stays on the laptop, so DE7 numbers are labelled with their data |
| D23 | Finished raw captures are gzipped in place; all readers accept either form | 2026-10-20: raw was 62% of disk; gzip is 5.4x smaller, stdlib only, byte-identical on read |

## 5. Risks and limits

| Risk or limit | Handling |
| --- | --- |
| No labels | Conclusions stay about behaviour, stability and agreement. Independent evaluation accuracy requires a separate labelled sample |
| Gate decisions near a boundary move with the training sample | Check across seeds with `gate-stability` before promoting; no new data will be collected to settle it (D32) |
| The public feed drops every few minutes | Long captures allow 300 reconnects; gaps are recorded as a lower bound |
| Disk: about 4–5 GB a day of collection | Free-space guard (stops below 15 GiB); compaction; raw stays as source of truth |
| Dependency drift (system numpy changed between two runs before the lock) | Hashed lock, isolated venv, CI lock check; models record library versions |
| A cloud run keeps billing | Deadline poweroff, budget alert, bucket expiry, teardown checklist ([08](guides/08-aws.md)) |
| A restricted host breaks nested containers (untrusted proxy CA, `oom_score_adj` writes refused) | `cluster-up.sh` mounts a CA on request and installs a runc shim only when it detects the restriction ([14](guides/14-kubernetes.md)) |
| Too many services slow delivery | Compose profiles; stop what isn't in use |
| The laptop sleeps during long runs (standby froze Docker for 54 min mid-load and Airflow killed the task) | Minute-scale jobs only on the laptop (D21); a killed task no longer blocks its retries (D28) |
| Postgres incremental loads slow as indexes outgrow its 512 MB container | Hourly loads stay small; incremental lake updates use `serving-sync` and full backfills use `serving-rebuild` |

## 6. Resuming work

1. Read the [README](../README.md) and this page.
2. Run checks with `make lint && make test` (or `.\.venv\Scripts\python.exe -m pytest -q` on Windows; set `BLOCKPULSE_TEST_DSN` and start Postgres for the database tests; see [04](guides/04-postgres-api-dashboard.md)).
3. Stop any running containers or k3d cluster when finished, and update sections 2 and 3 if anything changes.

Behind a TLS-inspecting proxy, pass `K3D_CA_BUNDLE=/path/to/ca-bundle.crt` to the Kubernetes scripts ([14](guides/14-kubernetes.md#restricted-hosts)).
