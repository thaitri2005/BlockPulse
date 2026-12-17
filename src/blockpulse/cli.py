"""Command-line entry points for capture and offline processing."""

import argparse
import asyncio
import json
import shutil
import sys
from datetime import date
from pathlib import Path

from blockpulse.detect import detect_features
from blockpulse.detector import DetectorConfig
from blockpulse.kafka_pipeline import (
    DEFAULT_BOOTSTRAP_SERVERS,
    RawKafkaPublisher,
    archive_topic,
    create_m1_topics,
    publish_capture,
)
from blockpulse.lab import run_rule_lab
from blockpulse.process import process_capture
from blockpulse.storage import StorageError, new_run_path


def _kafka_call(label, action):
    try:
        return action()
    except (OSError, ValueError, RuntimeError):
        raise
    except Exception as error:
        raise RuntimeError(f"{label} failed: {error}") from error


def _parse_seeds(value: str) -> tuple[int, ...]:
    seeds = tuple(int(part.strip()) for part in value.split(",") if part.strip())
    if not seeds:
        raise ValueError("seeds must not be empty")
    return seeds


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="blockpulse", description="Capture Bitcoin mempool observations and replay them locally.")
    commands = parser.add_subparsers(dest="command", required=True)
    capture_parser = commands.add_parser("capture", help="Record a bounded live WebSocket session")
    capture_parser.add_argument("--duration", type=float, default=60, help="Maximum capture time in seconds (default: 60)")
    capture_parser.add_argument("--output", type=Path, help="New output directory; existing paths are never overwritten")
    capture_parser.add_argument("--url", default="wss://mempool.space/api/v1/ws")
    capture_parser.add_argument("--subscription", choices=("track-mempool", "track-mempool-txids"), default="track-mempool")
    capture_parser.add_argument("--max-messages", type=int, default=10_000)
    capture_parser.add_argument("--max-bytes", type=int, default=50 * 1024 * 1024, help="Maximum messages.jsonl size in bytes")
    capture_parser.add_argument("--max-reconnects", type=int, default=3)
    capture_parser.add_argument("--open-timeout", type=float, default=15)
    capture_kafka = commands.add_parser("capture-kafka", help="Capture to local JSONL and publish the same envelopes to Kafka")
    capture_kafka.add_argument("--duration", type=float, default=60)
    capture_kafka.add_argument("--output", type=Path, help="New output directory; existing paths are never overwritten")
    capture_kafka.add_argument("--url", default="wss://mempool.space/api/v1/ws")
    capture_kafka.add_argument("--subscription", choices=("track-mempool", "track-mempool-txids"), default="track-mempool")
    capture_kafka.add_argument("--max-messages", type=int, default=10_000)
    capture_kafka.add_argument("--max-bytes", type=int, default=50 * 1024 * 1024)
    capture_kafka.add_argument("--max-reconnects", type=int, default=3)
    capture_kafka.add_argument("--open-timeout", type=float, default=15)
    capture_kafka.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    process_parser = commands.add_parser("process", help="Normalize a capture and write features without network access")
    process_parser.add_argument("source", type=Path, help="Path to messages.jsonl")
    process_parser.add_argument("--output", type=Path, help="New output directory")
    detect_parser = commands.add_parser("detect", help="Apply explainable, offline transaction-structure rules")
    detect_parser.add_argument("source", type=Path, help="Path to transaction-v2 features.jsonl")
    detect_parser.add_argument("--output", type=Path, help="New output directory")
    detect_parser.add_argument("--many-outputs-min", type=int, default=10, help="Output threshold for the fan-out shape rule")
    detect_parser.add_argument("--many-outputs-max-inputs", type=int, default=2)
    detect_parser.add_argument("--many-inputs-min", type=int, default=10, help="Input threshold for the fan-in shape rule")
    detect_parser.add_argument("--many-inputs-max-outputs", type=int, default=2)
    detect_parser.add_argument("--repeated-value-min", type=int, default=3, help="Equal-value output threshold")
    detect_parser.add_argument("--repeated-value-min-inputs", type=int, default=3)
    lab_parser = commands.add_parser("lab", help="Run controlled synthetic examples through the structural rules")
    lab_parser.add_argument("--output", type=Path, help="New output directory")
    kafka_init = commands.add_parser("kafka-init", help="Create the local raw, enriched, and error Kafka topics")
    kafka_init.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    kafka_replay = commands.add_parser("kafka-replay", help="Replay a saved messages.jsonl file into Kafka")
    kafka_replay.add_argument("source", type=Path)
    kafka_replay.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    kafka_archive = commands.add_parser("kafka-archive", help="Consume Kafka records into a restart-safe JSONL archive")
    kafka_archive.add_argument("--output", type=Path, required=True, help="Archive directory; reuse to resume")
    kafka_archive.add_argument("--group-id", required=True, help="Stable group ID for restart/resume")
    kafka_archive.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    kafka_archive.add_argument("--max-messages", type=int, help="Optional stop limit; otherwise stops after idle timeout")
    kafka_archive.add_argument("--idle-timeout", type=float, default=3.0)
    kafka_enrich = commands.add_parser("kafka-enrich", help="Enrich incomplete added transactions from the bounded REST API")
    kafka_enrich.add_argument("--group-id", required=True, help="Stable group ID for restart/resume")
    kafka_enrich.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    kafka_enrich.add_argument("--api-base", default="https://mempool.space/api")
    kafka_enrich.add_argument("--requests-per-second", type=float, default=1.0)
    kafka_enrich.add_argument("--max-requests", type=int, default=100)
    kafka_enrich.add_argument("--max-messages", type=int)
    kafka_enrich.add_argument("--idle-timeout", type=float, default=3.0)
    kafka_enrich.add_argument("--metrics-port", type=int, help="Expose Prometheus metrics on this port")
    kafka_lake = commands.add_parser("kafka-lake", help="Stream the enriched topic into the lake (features, rules, quality gate)")
    kafka_lake.add_argument("--lake", type=Path, default=Path("data/lake-stream"),
                            help="Lake folder to write (keep it separate from the batch lake for the same captures)")
    kafka_lake.add_argument("--group-id", required=True, help="Stable group ID for restart/resume")
    kafka_lake.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    kafka_lake.add_argument("--batch-messages", type=int, default=500)
    kafka_lake.add_argument("--batch-seconds", type=float, default=5.0)
    kafka_lake.add_argument("--idle-timeout", type=float, default=10.0)
    kafka_lake.add_argument("--max-messages", type=int)
    kafka_lake.add_argument("--metrics-port", type=int, help="Expose Prometheus metrics on this port")
    kafka_parquet = commands.add_parser("kafka-parquet", help="Archive enriched Kafka messages as restart-safe Parquet files")
    kafka_parquet.add_argument("--output", type=Path, required=True)
    kafka_parquet.add_argument("--group-id", required=True, help="Stable group ID for restart/resume")
    kafka_parquet.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    kafka_parquet.add_argument("--max-messages", type=int)
    kafka_parquet.add_argument("--idle-timeout", type=float, default=3.0)
    db_init = commands.add_parser("db-init", help="Apply pending Postgres migrations (uses BLOCKPULSE_DSN or the local default)")
    db_init.add_argument("--create-database", action="store_true", help="First create the database if it doesn't exist")
    load_results = commands.add_parser("load-results", help="Load screened.jsonl into Postgres (safe to repeat)")
    load_results.add_argument("source", type=Path, help="A `detect` output directory or its screened.jsonl")
    load_results.add_argument("--run-id", help="Identity of this result set; default is the directory name")
    load_events_parser = commands.add_parser("load-events", help="Load lifecycle events into Postgres and refresh transaction status (safe to repeat)")
    load_events_parser.add_argument("source", type=Path, help="A `process` output directory or its events.jsonl")
    serve = commands.add_parser("serve", help="Run the read-only API (localhost only unless --host is changed)")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    trace = commands.add_parser("trace", help="Show everything stored about one txid; with --capture, re-derive its features from the archive")
    trace.add_argument("txid")
    trace.add_argument("--capture", type=Path, help="The messages.jsonl the data was loaded from")
    trace.add_argument("--brief", action="store_true", help="Print a short human summary instead of the full JSON")
    verify_dataset = commands.add_parser("verify-dataset", help="Check a recorded manifest is intact and its files unchanged")
    verify_dataset.add_argument("manifest", type=Path)
    verify_dataset.add_argument("--root", type=Path, default=Path("data/screened"))
    build_dataset = commands.add_parser("build-dataset", help="Build a checksummed chronological train/calibration/test manifest from screened sessions")
    build_dataset.add_argument("--root", type=Path, default=Path("data/screened"), help="Directory of screened run folders")
    build_dataset.add_argument("--output", type=Path, help="Manifest path; default data/datasets/dataset-<id>.json")
    build_dataset.add_argument("--min-rows", type=int, default=100, help="Exclude sessions with fewer rows")
    train = commands.add_parser("train-iforest", help="Fit an Isolation Forest on a dataset manifest's train split")
    train.add_argument("manifest", type=Path, help="Manifest from build-dataset")
    train.add_argument("--root", type=Path, default=Path("data/screened"))
    train.add_argument("--output", type=Path, help="New model directory; default data/models/iforest-<manifest id>-seed<seed>")
    train.add_argument("--seed", type=int, default=7)
    train.add_argument("--trees", type=int, default=100)
    train.add_argument("--max-train-rows", type=int, default=50_000)
    train.add_argument("--relative-fee", action="store_true",
                       help="Include rolling-median-normalized fee rate feature (fee_rate_vs_median)")
    evaluate = commands.add_parser("evaluate-iforest", help="Calibrate an alert threshold, score the test split, and compare with the rules")
    evaluate.add_argument("manifest", type=Path)
    evaluate.add_argument("model", type=Path, help="Model directory from train-iforest")
    evaluate.add_argument("--root", type=Path, default=Path("data/screened"))
    evaluate.add_argument("--alerts-per-1000", type=float, default=25.0, help="Alert budget on calibration traffic")
    evaluate.add_argument("--output", type=Path, help="New directory; default data/evaluations/<model name>-budget<N>")
    sweep = commands.add_parser("sweep", help="Run labeled synthetic patterns through the rules and the calibrated model")
    sweep.add_argument("manifest", type=Path)
    sweep.add_argument("model", type=Path, help="Model directory from train-iforest")
    sweep.add_argument("evaluation", type=Path, help="Directory from evaluate-iforest (supplies the calibrated threshold)")
    sweep.add_argument("--root", type=Path, default=Path("data/screened"))
    sweep.add_argument("--seed", type=int, default=11)
    sweep.add_argument("--output", type=Path, help="New directory; default data/sweeps/<evaluation name>-seed<N>")
    stability = commands.add_parser("gate-stability", help="Run train, evaluate, sweep, and promotion gate across multiple training seeds")
    stability.add_argument("manifest", type=Path)
    stability.add_argument("--root", type=Path, default=Path("data/screened"))
    stability.add_argument("--output", type=Path, help="New directory; default data/evaluations/gate-stability-<manifest id>")
    stability.add_argument("--seeds", type=_parse_seeds, default="1,2,3,5,7",
                           help="Comma-separated training seeds (default: 1,2,3,5,7)")
    stability.add_argument("--alerts-per-1000", type=float, default=25.0, help="Alert budget on calibration traffic")
    stability.add_argument("--trees", type=int, default=100)
    stability.add_argument("--max-train-rows", type=int, default=50_000)
    stability.add_argument("--relative-fee", action="store_true",
                           help="Include rolling-median-normalized fee rate feature (fee_rate_vs_median)")
    detectors = commands.add_parser("detectors", help="Package, register, promote, and roll back detector bundles")
    detectors.add_argument("--root", type=Path, default=Path("data/detectors"))
    actions = detectors.add_subparsers(dest="action", required=True)
    pkg_rules = actions.add_parser("package-rules", help="Bundle and register the rule baseline")
    pkg_rules.add_argument("--many-outputs-min", type=int, default=10)
    pkg_rules.add_argument("--many-inputs-min", type=int, default=10)
    pkg_model = actions.add_parser("package-model", help="Bundle and register a trained, calibrated, swept model")
    pkg_model.add_argument("manifest", type=Path)
    pkg_model.add_argument("model", type=Path)
    pkg_model.add_argument("evaluation", type=Path)
    pkg_model.add_argument("sweep", type=Path)
    pkg_model.add_argument("--screened-root", type=Path, default=Path("data/screened"))
    promote_cmd = actions.add_parser("promote", help="Make a registered detector the champion if it passes its gate")
    promote_cmd.add_argument("detector_id")
    promote_cmd.add_argument("--reason", required=True)
    rollback_cmd = actions.add_parser("rollback", help="Return to the previous champion")
    rollback_cmd.add_argument("--reason", required=True)
    actions.add_parser("status", help="Show registered detectors, the champion, and recent events")
    collect_parser = commands.add_parser("collect", help="One capture, then process (and optionally load) every finished session")
    collect_parser.add_argument("--root", type=Path, default=Path("data"))
    collect_parser.add_argument("--duration", type=float, default=3540)
    collect_parser.add_argument("--url", default="wss://node203.sv1.mempool.space/api/v1/ws")
    collect_parser.add_argument("--prefix", default="session", help="Session folder prefix; must start with 'session'")
    collect_parser.add_argument("--load-db", action="store_true", help="Also load results into Postgres (BLOCKPULSE_DSN)")
    collect_parser.add_argument("--min-free-gib", type=float, default=15.0)
    loop_parser = commands.add_parser("collect-loop", help="Capture sessions back to back until a deadline or limit")
    loop_parser.add_argument("--root", type=Path, default=Path("data"))
    loop_parser.add_argument("--session-seconds", type=float, default=3600)
    loop_parser.add_argument("--url", default="wss://node203.sv1.mempool.space/api/v1/ws")
    loop_parser.add_argument("--prefix", default="session")
    loop_parser.add_argument("--until", help="Stop at this UTC time (ISO 8601), for example 2026-10-19T04:00:00Z")
    loop_parser.add_argument("--max-sessions", type=int)
    loop_parser.add_argument("--min-free-gib", type=float, default=15.0)
    pending_parser = commands.add_parser("process-pending", help="Process, screen, compact (and optionally load) every finished capture")
    pending_parser.add_argument("--root", type=Path, default=Path("data"))
    pending_parser.add_argument("--load-db", action="store_true", help="Also load into Postgres (BLOCKPULSE_DSN); safe to repeat")
    pending_parser.add_argument("--no-lake", action="store_true", help="Skip writing the partitioned Parquet lake tables")
    pending_parser.add_argument("--date", type=date.fromisoformat,
                                help="Only captures that started on this UTC date (YYYY-MM-DD); refused while one is recording")
    pending_parser.add_argument("--no-compact", action="store_true",
                                help="Leave events and raw uncompressed (a later stage of the same session will compact)")
    lake_compact = commands.add_parser("lake-compact", help="Merge the streamed lake's small files: one file per closed hour")
    lake_compact.add_argument("--lake", type=Path, default=Path("data/lake-stream"), help="The stream sink's lake folder")
    lake_compact.add_argument("--include-latest", action="store_true", help="Also compact the newest hour (only when no sink is writing)")
    lake_query = commands.add_parser("lake-query", help="Run SQL over the local Parquet lake with DuckDB (same SQL as Athena)")
    lake_query.add_argument("query", help="A .sql file, or a named query from analytics/queries (e.g. hourly_flag_rate)")
    lake_query.add_argument("--root", type=Path, default=Path("data"))
    dbt_parser = commands.add_parser("dbt", help="Run the dbt project on the lake, e.g. `blockpulse dbt build` or `dbt docs generate`")
    dbt_parser.add_argument("--root", type=Path, default=Path("data"))
    dbt_parser.add_argument("--date", type=date.fromisoformat, help="Scope incremental runs via dbt var dts for this UTC date (YYYY-MM-DD)")
    dbt_parser.add_argument("dbt_args", nargs=argparse.REMAINDER, help="Arguments passed to dbt")
    rebuild = commands.add_parser("serving-rebuild", help="Rebuild the Postgres serving tables from the lake in bulk and swap them in")
    rebuild.add_argument("--root", type=Path, default=Path("data"))
    rebuild.add_argument("--lake", type=Path, help="Serve this lake folder instead of <root>/lake, for example data/lake-stream")
    rebuild.add_argument("--resolve-sessions", action="store_true", help="Look up capture session names under <root>/raw for transactions without sessions")
    serving_sync = commands.add_parser("serving-sync", help="Incrementally sync new lake Parquet files into the Postgres serving tables")
    serving_sync.add_argument("--root", type=Path, default=Path("data"))
    serving_sync.add_argument("--lake", type=Path, help="Sync this lake folder instead of <root>/lake, for example data/lake-stream")
    serving_sync.add_argument("--resolve-sessions", action="store_true",
                              help="Look up capture session names under <root>/raw for transactions without sessions")
    compact = commands.add_parser("compact-raw", help="Gzip the raw capture of every fully processed session (about 5x smaller)")
    compact.add_argument("--root", type=Path, default=Path("data"))
    lake_schema = commands.add_parser("lake-schema", help="Print the lake table schemas (the source for the Athena/Glue tables)")
    lake_schema.add_argument("--output", type=Path, help="Write to this file instead of printing")
    sync_parser = commands.add_parser("sync-pending", help="Upload each processed session to S3 once, plus a status file")
    sync_parser.add_argument("--root", type=Path, default=Path("data"))
    sync_parser.add_argument("--bucket", required=True)
    sync_parser.add_argument("--prefix", default="data")
    bench = commands.add_parser("benchmark", help="Load-test the batch or streaming path on recorded sessions")
    bench.add_argument("path", choices=("batch", "streaming"))
    bench.add_argument("--root", type=Path, default=Path("data"))
    bench.add_argument("--sessions", default="session-aws-20261017",
                       help="Session name prefix to replay, e.g. one UTC day (default: Saturday 2026-10-17)")
    bench.add_argument("--limit", type=int, help="Use at most this many matching sessions")
    bench.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    bench.add_argument("--output", type=Path, default=Path("data/benchmarks"))
    drill = commands.add_parser("drill", help="Failure drills: crash a component mid-run and verify no loss or duplicates")
    drill.add_argument("name", choices=("enrich-crash", "broker-restart", "postgres-crash", "kafka-verify",
                                        "k8s-enrich-kill", "k8s-broker-kill", "k8s-postgres-kill"),
                       help="k8s-* drills kill pods in a k3d cluster (docs/guides/14-kubernetes.md); kafka-verify checks the topics only")
    drill.add_argument("--root", type=Path, default=Path("data"))
    drill.add_argument("--sessions", default="session-aws-20261017T0", help="Session name prefix for the Kafka drills")
    drill.add_argument("--limit", type=int, default=2)
    drill.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    drill.add_argument("--screened", type=Path, default=Path("data/screened/session-aws-20261017T104546Z"),
                       help="Screened session to load in the Postgres drill")
    drill.add_argument("--admin-dsn", default="postgresql://blockpulse:blockpulse_dev@127.0.0.1:5432/blockpulse",
                       help="Used only to create and drop the separate blockpulse_drill database")
    drill.add_argument("--output", type=Path, default=Path("data/drills"))
    drill.add_argument("--messages", type=int, help="k8s drills: synthetic messages (default 30000 for the Kafka drills, 50000 for Postgres)")
    drill.add_argument("--published", type=int, help="kafka-verify: how many messages were published")
    drill.add_argument("--keep", action="store_true", help="k8s drills: leave the drill namespace in place afterwards")
    synth = commands.add_parser("synth-capture", help="Generate a synthetic capture session for drills and load tests (labelled synthetic)")
    synth.add_argument("--output", type=Path, required=True, help="New session directory")
    synth.add_argument("--messages", type=int, required=True)
    synth.add_argument("--seed", type=int, default=7)
    synth.add_argument("--transactions-per-message", type=int, default=4)
    return parser


def _terminate(signum, frame):
    raise SystemExit(128 + signum)  # unwind normally, so locks and temporary files are cleaned up


def main(argv: list[str] | None = None) -> int:
    """Run one command. SIGTERM (what Airflow, Docker and Kubernetes send to stop a task) exits through cleanup
    code instead of killing the process outright; without this a killed task left its processing lock behind."""
    import signal
    import threading
    if threading.current_thread() is not threading.main_thread():
        return _main(argv)
    previous = signal.signal(signal.SIGTERM, _terminate)
    try:
        return _main(argv)
    finally:
        signal.signal(signal.SIGTERM, previous)


def _run_capture(args: argparse.Namespace) -> tuple[dict, Path, int]:
    from blockpulse.capture import CaptureConfig, capture

    config = CaptureConfig(
        url=args.url, subscription=args.subscription, duration=args.duration,
        max_messages=args.max_messages, max_bytes=args.max_bytes,
        max_reconnects=args.max_reconnects, open_timeout=args.open_timeout,
    )
    output = args.output or new_run_path(Path("data/raw"), "capture")
    publisher = None
    if args.command == "capture-kafka":
        _kafka_call("Kafka topic initialization", lambda: create_m1_topics(args.bootstrap_servers))
        publisher = RawKafkaPublisher(args.bootstrap_servers)
    capture_error = None
    summary = None
    try:
        summary = asyncio.run(capture(config, output, on_message=publisher if publisher else None))
    except BaseException as error:
        capture_error = error
    if publisher is not None:
        try:
            kafka_summary = publisher.close()
        except Exception as error:
            kafka_summary = publisher.summary()
            kafka_summary["status"] = "failed"
            kafka_summary["error"] = str(error)
            capture_error = capture_error or error
        if summary is None:
            try:
                summary = json.loads((output / "summary.json").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                summary = None
        if summary is not None:
            summary["kafka_publish"] = kafka_summary
            from blockpulse.storage import write_summary

            write_summary(output / "summary.json", summary)
    if capture_error is not None:
        raise capture_error
    code = 130 if summary["stop_reason"] == "interrupted" else (0 if sum(summary["event_counts"].values()) else 3)
    return summary, output, code


def _run_offline(args: argparse.Namespace) -> tuple[dict, Path, int]:
    if args.command == "process":
        output = args.output or new_run_path(Path("data/processed"), "features")
        summary = process_capture(args.source, output)
        return summary, output, 0 if summary["features_written"] else 3
    if args.command == "detect":
        config = DetectorConfig(
            many_outputs_min=args.many_outputs_min,
            many_outputs_max_inputs=args.many_outputs_max_inputs,
            many_inputs_min=args.many_inputs_min,
            many_inputs_max_outputs=args.many_inputs_max_outputs,
            repeated_value_min=args.repeated_value_min,
            repeated_value_min_inputs=args.repeated_value_min_inputs,
        )
        output = args.output or new_run_path(Path("data/screened"), "detections")
        summary = detect_features(args.source, output, config)
        return summary, output, 0 if summary["rows_screened"] else 3
    output = args.output or new_run_path(Path("data/labs"), "rule-lab")
    summary = run_rule_lab(output)
    return summary, output, 0 if summary["cases_matching_expected_rules"] == summary["scenario_count"] else 4


def _run_db(args: argparse.Namespace) -> tuple[dict, None, int] | int:
    if args.command == "serve":
        try:
            import uvicorn
        except ImportError as error:
            raise RuntimeError('uvicorn is not installed; run: pip install -e ".[m2]"') from error
        uvicorn.run("blockpulse.api:create_default_app", factory=True, host=args.host, port=args.port)
        return 0
    from blockpulse import db

    if args.command == "db-init":
        def run_db_init():
            created = db.create_database() if args.create_database else False
            with db.connect() as connection:
                return {"database_created": created, **db.apply_migrations(connection)}

        return _kafka_call("Database initialization", run_db_init), None, 0
    if args.command == "load-results":
        from blockpulse.results import load_screened

        run_id = args.run_id or (args.source if args.source.is_dir() else args.source.parent).resolve().name

        def run_load():
            with db.connect() as connection:
                return load_screened(connection, args.source, run_id)

        summary = _kafka_call("Result load", run_load)
        return summary, None, 0 if summary["conflicts"] == 0 and summary["invalid"] == 0 else 4
    if args.command == "load-events":
        from blockpulse.lifecycle import load_events

        def run_load_events():
            with db.connect() as connection:
                return load_events(connection, args.source)

        summary = _kafka_call("Lifecycle load", run_load_events)
        return summary, None, 0 if summary["invalid"] == 0 else 4
    from blockpulse.trace import trace_transaction

    def run_trace():
        with db.connect() as connection:
            return trace_transaction(connection, args.txid.lower(), args.capture)

    summary = _kafka_call("Transaction trace", run_trace)
    check = summary["replay_check"]
    if args.brief:
        flagged = [s["is_flagged"] for s in summary["scores"]]
        print(f"status: {summary['transaction']['lifecycle_status']}; scores: {len(flagged)} ({sum(flagged)} flagged); "
              f"lifecycle events: {', '.join(e['event_type'] for e in summary['lifecycle_events']) or 'none'}")
        if check is not None:
            print(f"archived features match stored features: {check['matches_stored_features']}")
    else:
        print(json.dumps(summary, indent=2, default=str))
    return 0 if check is None or check["matches_stored_features"] is not False else 4


def _run_ml(args: argparse.Namespace) -> tuple[dict, Path | None, int]:
    if args.command == "verify-dataset":
        from blockpulse.dataset import verify_manifest

        summary = verify_manifest(json.loads(args.manifest.read_text(encoding="utf-8")), args.root)
        return summary, None, 0 if summary["ok"] else 4
    if args.command == "build-dataset":
        from blockpulse.dataset import build_manifest, write_manifest

        manifest = build_manifest(args.root, min_rows=args.min_rows)
        path = args.output or Path("data/datasets") / f"dataset-{manifest['manifest_id'][:12]}.json"
        created = write_manifest(manifest, path)
        summary = {"manifest": str(path), "created": created, "manifest_id": manifest["manifest_id"],
                   "splits": manifest["splits"], "excluded": manifest["excluded"]}
        return summary, None, 0
    if args.command == "train-iforest":
        try:
            from blockpulse.model import train_isolation_forest
        except ImportError as error:
            raise RuntimeError('scikit-learn is not installed; run: pip install -e ".[ml]"') from error
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        output = args.output or Path("data/models") / f"iforest-{manifest['manifest_id'][:12]}-seed{args.seed}"
        summary = train_isolation_forest(
            manifest, args.root, output, seed=args.seed, n_estimators=args.trees,
            max_train_rows=args.max_train_rows, relative_fee=args.relative_fee,
        )
        return summary, output, 0
    if args.command == "evaluate-iforest":
        try:
            from blockpulse.evaluate import evaluate_detector
        except ImportError as error:
            raise RuntimeError('scikit-learn is not installed; run: pip install -e ".[ml]"') from error
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        output = args.output or Path("data/evaluations") / f"{args.model.name}-budget{args.alerts_per_1000:g}"
        return evaluate_detector(manifest, args.root, args.model, output, alerts_per_1000=args.alerts_per_1000), output, 0
    if args.command == "sweep":
        try:
            from blockpulse.sweep import run_sweep
        except ImportError as error:
            raise RuntimeError('scikit-learn is not installed; run: pip install -e ".[ml]"') from error
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        output = args.output or Path("data/sweeps") / f"{args.evaluation.name}-seed{args.seed}"
        return run_sweep(manifest, args.root, args.model, args.evaluation, output, seed=args.seed), output, 0
    if args.command == "gate-stability":
        from blockpulse import registry

        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        output = args.output or Path("data/evaluations") / f"gate-stability-{manifest['manifest_id'][:12]}"
        try:
            summary = registry.evaluate_gate_stability(
                manifest, args.root, output, seeds=args.seeds, alerts_per_1000=args.alerts_per_1000,
                n_estimators=args.trees, max_train_rows=args.max_train_rows, relative_fee=args.relative_fee,
            )
        except ImportError as error:
            raise RuntimeError('scikit-learn is not installed; run: pip install -e ".[ml]"') from error
        return summary, output, 0
    from blockpulse import registry

    args.root.mkdir(parents=True, exist_ok=True)
    code = 0
    if args.action == "package-rules":
        config = DetectorConfig(many_outputs_min=args.many_outputs_min, many_inputs_min=args.many_inputs_min)
        directory = registry.package_rules(args.root, config)
        summary = {"bundle": str(directory), "registered": registry.register(args.root, directory)}
    elif args.action == "package-model":
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        directory = registry.package_model(manifest, args.screened_root, args.model, args.evaluation, args.sweep, args.root)
        summary = {"bundle": str(directory), "registered": registry.register(args.root, directory)}
    elif args.action == "promote":
        summary = registry.promote(args.root, args.detector_id, args.reason)
        code = 0 if summary["promoted"] or summary.get("note") else 4
    elif args.action == "rollback":
        summary = registry.rollback(args.root, args.reason)
    else:
        events = registry.read_events(args.root)
        current = registry.state(events)
        summary = {"champion": current["champion"], "previous_champions": current["previous_champions"],
                   "registered": {k: v["family"] for k, v in current["registered"].items()}, "recent_events": events[-8:]}
    return summary, None, code


def _run_collector(args: argparse.Namespace) -> tuple[dict, None, int]:
    from datetime import datetime

    from blockpulse import collector

    layout = collector.Layout(args.root)
    if args.command == "collect":
        summary = collector.collect(layout, duration=args.duration, url=args.url, prefix=args.prefix,
                                    load_db=args.load_db, min_free_gib=args.min_free_gib)
        code = 130 if summary["capture"]["stop_reason"] == "interrupted" else (4 if summary["processing"]["failed"] else 0)
        return summary, None, code
    if args.command == "collect-loop":
        until = datetime.fromisoformat(args.until.replace("Z", "+00:00")) if args.until else None
        if until is not None and until.tzinfo is None:
            raise ValueError("--until needs a time zone, for example 2026-10-19T04:00:00Z")
        summary = collector.collect_loop(layout, session_seconds=args.session_seconds, url=args.url, prefix=args.prefix,
                                         until=until, max_sessions=args.max_sessions, min_free_gib=args.min_free_gib)
        return summary, None, 130 if summary["stop_reason"] == "interrupted" else 0
    if args.command == "process-pending":
        summary = collector.process_pending(layout, load_db=args.load_db, lake=not args.no_lake, on=args.date,
                                            compact=not args.no_compact)
        return summary, None, 0 if not summary["failed"] else 4
    summary = collector.sync_pending(layout, bucket=args.bucket, prefix=args.prefix)
    return summary, None, 0 if not summary["failed"] else 4


def _run_lake(args: argparse.Namespace) -> tuple[dict, None, int] | int:
    if args.command == "lake-compact":
        from blockpulse.lake_compact import compact_lake

        return compact_lake(args.lake, include_latest=args.include_latest), None, 0
    if args.command == "lake-query":
        try:
            from blockpulse.analytics import run_query
        except ImportError as error:
            raise RuntimeError('duckdb is not installed; run: pip install -e ".[analytics]"') from error
        return run_query(args.root, args.query), None, 0
    if args.command == "dbt":
        from blockpulse.warehouse import run_dbt

        return 0 if run_dbt(args.root, args.dbt_args or ["build"], on=args.date) else 1
    if args.command == "serving-rebuild":
        from blockpulse.serving import rebuild_serving

        summary = _kafka_call(
            "Serving rebuild",
            lambda: rebuild_serving(args.root, lake_dir=args.lake, resolve_sessions=args.resolve_sessions),
        )
        return summary, None, 0
    if args.command == "serving-sync":
        from blockpulse.serving import sync_serving

        summary = _kafka_call(
            "Serving sync",
            lambda: sync_serving(args.root, lake_dir=args.lake, resolve_sessions=args.resolve_sessions),
        )
        return summary, None, 0
    if args.command == "compact-raw":
        from blockpulse import collector
        from blockpulse.storage import compress_capture

        layout = collector.Layout(args.root)
        pending = set(collector.pending_sessions(layout))
        saved, compacted, skipped = 0, 0, []
        for name in collector.finished_captures(layout):
            if name in pending:  # not fully processed yet: leave it for process-pending
                skipped.append(name)
                continue
            bytes_saved = compress_capture(layout.raw / name)
            saved += bytes_saved
            compacted += bytes_saved > 0
        return {"sessions_compacted": compacted, "gb_saved": round(saved / 1e9, 2), "skipped_unprocessed": skipped}, None, 0
    from blockpulse.lake import glue_columns

    text = json.dumps(glue_columns(), indent=2) + "\n"
    if args.output:
        args.output.write_text(text, encoding="utf-8", newline="\n")
        print(f"Wrote {args.output}")
    else:
        print(text, end="")
    return 0


def _run_ops(args: argparse.Namespace) -> tuple[dict, Path, int]:
    if args.command == "benchmark":
        from blockpulse import benchmark

        raw_root = args.root / "raw"
        sessions = sorted(p for p in raw_root.glob(f"{args.sessions}*") if (p / "summary.json").is_file())[:args.limit]
        if not sessions:
            raise ValueError(f"No finished captures under {raw_root} start with {args.sessions!r}")
        if args.path == "batch":
            work = args.output / f"work-{benchmark.utc_now()[:19].replace(':', '').replace('-', '')}"
            report = benchmark.benchmark_batch(sessions, work)
        else:
            report = benchmark.benchmark_streaming(sessions, args.bootstrap_servers)
        output = benchmark.write_report(report, args.output)  # save the numbers before any cleanup
        if args.path == "batch":
            shutil.rmtree(work, ignore_errors=True)  # scratch copies only
        summary = {k: report[k] for k in ("input", "seconds", "throughput")}
        if "end_to_end_latency_ms" in report:
            summary["end_to_end_latency_ms"] = report["end_to_end_latency_ms"]
        return summary, output, 0
    if args.command == "drill":
        from blockpulse import drills

        if args.name == "postgres-crash":
            report = drills.drill_postgres_crash(args.screened, args.admin_dsn)
        elif args.name == "kafka-verify":
            if not args.published:
                raise ValueError("kafka-verify needs --published")
            report = drills.verify_kafka(args.bootstrap_servers, args.published, args.output / "archive")
        elif args.name.startswith("k8s-"):
            from blockpulse import k8s_drills

            run = {"k8s-enrich-kill": k8s_drills.drill_enrich_kill, "k8s-broker-kill": k8s_drills.drill_broker_kill,
                   "k8s-postgres-kill": k8s_drills.drill_postgres_kill}[args.name]
            report = run(keep=args.keep, **({"messages": args.messages} if args.messages else {}))
        else:
            sessions = sorted(p for p in (args.root / "raw").glob(f"{args.sessions}*") if (p / "summary.json").is_file())[:args.limit]
            if not sessions:
                raise ValueError(f"No finished captures start with {args.sessions!r}")
            work = args.output / f"work-{args.name}-{drills.utc_now()[:19].replace(':', '').replace('-', '')}"
            run = drills.drill_enrich_crash if args.name == "enrich-crash" else drills.drill_broker_restart
            report = run(sessions, args.bootstrap_servers, work)
        output = drills.write_report(report, args.output)
        summary = {"drill": report["drill"], "passed": report["passed"],
                   "checks": [f"{'PASS' if c['passed'] else 'FAIL'} {c['check']}" for c in report["checks"]]}
        return summary, output, 0 if report["passed"] else 4
    from blockpulse.synth import generate_capture

    output = args.output
    summary = generate_capture(output, messages=args.messages, seed=args.seed, transactions_per_message=args.transactions_per_message)
    return summary, output, 0


def _run_kafka(args: argparse.Namespace) -> tuple[dict, Path | None, int]:
    if args.command == "kafka-init":
        return _kafka_call("Kafka topic initialization", lambda: create_m1_topics(args.bootstrap_servers)), None, 0
    if args.command == "kafka-replay":
        return _kafka_call("Kafka capture replay", lambda: publish_capture(args.source, args.bootstrap_servers)), None, 0
    if args.command == "kafka-enrich":
        from blockpulse.enrichment import RateLimitedEnricher
        from blockpulse.kafka_workers import enrich_topic

        enricher = RateLimitedEnricher(
            api_base=args.api_base, requests_per_second=args.requests_per_second,
            max_requests=args.max_requests,
        )
        metrics = None
        if args.metrics_port:
            from blockpulse.metrics import EnrichmentMetrics

            metrics = EnrichmentMetrics(args.metrics_port)
        summary = _kafka_call("Kafka enrichment worker", lambda: enrich_topic(
            args.group_id, args.bootstrap_servers, enricher=enricher,
            max_messages=args.max_messages, idle_timeout=args.idle_timeout, metrics=metrics,
        ))
        return summary, None, 0
    if args.command == "kafka-lake":
        from blockpulse.stream_lake import stream_to_lake

        output = args.lake
        metrics = None
        if args.metrics_port:
            from blockpulse.metrics import StreamLakeMetrics

            metrics = StreamLakeMetrics(args.metrics_port)
        summary = _kafka_call("Kafka lake sink", lambda: stream_to_lake(
            args.lake, args.group_id, args.bootstrap_servers, batch_messages=args.batch_messages,
            batch_seconds=args.batch_seconds, idle_timeout=args.idle_timeout, max_messages=args.max_messages,
            metrics=metrics))
        return summary, output, 0
    if args.command == "kafka-parquet":
        from blockpulse.parquet_archive import archive_enriched_to_parquet

        output = args.output
        summary = _kafka_call("Kafka Parquet archive", lambda: archive_enriched_to_parquet(
            args.output, args.group_id, args.bootstrap_servers,
            max_messages=args.max_messages, idle_timeout=args.idle_timeout,
        ))
        return summary, output, 0
    output = args.output
    summary = _kafka_call(
        "Kafka archive consumer",
        lambda: archive_topic(
            args.output, args.group_id, args.bootstrap_servers,
            max_messages=args.max_messages, idle_timeout=args.idle_timeout,
        ),
    )
    return summary, output, 0


_COMMAND_GROUPS = {
    "capture": _run_capture,
    "capture-kafka": _run_capture,
    "process": _run_offline,
    "detect": _run_offline,
    "lab": _run_offline,
    "db-init": _run_db,
    "load-results": _run_db,
    "load-events": _run_db,
    "serve": _run_db,
    "trace": _run_db,
    "verify-dataset": _run_ml,
    "build-dataset": _run_ml,
    "train-iforest": _run_ml,
    "evaluate-iforest": _run_ml,
    "sweep": _run_ml,
    "gate-stability": _run_ml,
    "detectors": _run_ml,
    "collect": _run_collector,
    "collect-loop": _run_collector,
    "process-pending": _run_collector,
    "sync-pending": _run_collector,
    "lake-compact": _run_lake,
    "lake-query": _run_lake,
    "dbt": _run_lake,
    "serving-rebuild": _run_lake,
    "serving-sync": _run_lake,
    "compact-raw": _run_lake,
    "lake-schema": _run_lake,
    "benchmark": _run_ops,
    "drill": _run_ops,
    "synth-capture": _run_ops,
    "kafka-init": _run_kafka,
    "kafka-replay": _run_kafka,
    "kafka-enrich": _run_kafka,
    "kafka-lake": _run_kafka,
    "kafka-parquet": _run_kafka,
    "kafka-archive": _run_kafka,
}


def _main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = _COMMAND_GROUPS[args.command](args)
        if isinstance(result, int):
            return result
        summary, output, code = result
        print(json.dumps(summary, indent=2))
        if output is not None:
            print(f"Saved to: {output.resolve()}")
        return code
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError, RuntimeError, StorageError) as error:
        print(f"BlockPulse: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
