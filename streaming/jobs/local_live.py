"""Local supervision of the existing Kafka, Bronze, Silver and Gold jobs."""

from __future__ import annotations

import argparse
import signal
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from math import isfinite
from threading import Event
from time import monotonic

from pyspark.sql.streaming import StreamingQuery

from ingestion.producer import main as produce
from streaming.config import load_settings
from streaming.jobs import bronze_ingest
from streaming.jobs import gold_metrics
from streaming.jobs import silver_transform
from streaming.ops import StageRun
from streaming.spark_session import create_spark


def _check(*queries: StreamingQuery) -> None:
    for query in queries:
        if not query.isActive:
            query.awaitTermination()  # Propagate the original streaming failure.
            raise RuntimeError(f"Streaming query {query.id} stopped unexpectedly")


def _progress(name: str, query: StreamingQuery) -> None:
    progress = next((p for p in reversed(query.recentProgress) if p["numInputRows"]), None)
    if not progress:
        return
    state_rows = sum(op["numRowsTotal"] for op in progress["stateOperators"])
    state_bytes = sum(op["memoryUsedBytes"] for op in progress["stateOperators"])
    lag = progress["sources"][0].get("metrics", {}).get("maxOffsetsBehindLatest")
    print(
        f"{name}: batch={progress['batchId']} at {progress['timestamp']}, "
        f"rows={progress['numInputRows']}, processed={progress['processedRowsPerSecond']:.1f} rows/s, "
        f"batch_ms={progress['durationMs'].get('triggerExecution', 'n/a')}, "
        f"state_rows={state_rows}, state_bytes={state_bytes}, "
        f"max_partition_lag={lag if lag is not None else 'n/a'}",
        flush=True,
    )


def run(rate: float, count: int | None, anomaly_rate: float, gold_interval: int, stop: Event) -> None:
    settings = load_settings()
    if settings.uses_unity_catalog or settings.checkpoint_root:
        raise ValueError("The live demo uses local Delta tables and checkpoints")
    spark = create_spark("hvacpulse-live", delta=True)
    # SparkContext installs its own SIGINT handler at creation time.
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        with ExitStack() as stack:
            if not settings.delta_exists(spark, settings.bronze_path):
                if settings.starting_offsets != "earliest":
                    raise ValueError("Use earliest offsets to bootstrap a fresh live root")
                produce(["--wall-clock", "--count", "1", "--rate", "0", "--anomaly-rate", "0"], stop=stop)
                if stop.is_set():
                    return

            bronze_stage = stack.enter_context(StageRun(spark, settings, "bronze_ingest", outputs=["bronze_telemetry"]))
            bronze = bronze_ingest.start_query(spark, settings)
            stack.callback(bronze.stop)
            deadline = monotonic() + 180
            while not settings.delta_exists(spark, settings.bronze_path):
                _check(bronze)
                if stop.wait(0.5):
                    return
                if monotonic() > deadline:
                    raise TimeoutError("Bronze did not publish its first snapshot")

            silver_stage = stack.enter_context(StageRun(
                spark, settings, "silver_transform",
                outputs=["silver_telemetry_history", "silver_telemetry_current", "quarantine_events"],
            ))
            silver = silver_transform.start_query(spark, settings)
            stack.callback(silver.stop)
            producer_args = ["--wall-clock", "--rate", str(rate), "--anomaly-rate", str(anomaly_rate)]
            producer_args += ["--continuous"] if count is None else ["--count", str(count)]
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(produce, producer_args, stop=stop)
                print(f"Live pipeline on {settings.topic} at {settings.root.resolve()}; Ctrl+C to stop.", flush=True)
                next_gold = 0.0
                try:
                    while not stop.is_set():
                        _check(bronze, silver)
                        if future.done():
                            future.result()
                        if monotonic() >= next_gold and settings.delta_exists(spark, settings.silver_current_path):
                            started = monotonic()
                            gold_metrics.run(settings, spark=spark)
                            _progress("Bronze", bronze)
                            _progress("Silver", silver)
                            print(f"Gold refreshed in {monotonic() - started:.1f} s.", flush=True)
                            next_gold = monotonic() + gold_interval
                        stop.wait(0.5)
                finally:
                    stop.set()
                    silver_stage.record_stream(silver)
                    bronze_stage.record_stream(bronze)
            future.result()
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=float, default=10)
    parser.add_argument("--count", type=int)
    parser.add_argument("--anomaly-rate", type=float, default=0.15)
    parser.add_argument("--gold-interval-sec", type=int, default=30)
    args = parser.parse_args(argv)
    if (args.count is not None and args.count <= 0) or not isfinite(args.rate) or args.rate <= 0 or args.gold_interval_sec <= 0:
        parser.error("rate, count and Gold interval must be positive")
    if not 0 <= args.anomaly_rate <= 1:
        parser.error("anomaly rate must be within [0,1]")
    run(args.rate, args.count, args.anomaly_rate, args.gold_interval_sec, Event())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
