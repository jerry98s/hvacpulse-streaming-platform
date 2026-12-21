"""Report drained-run timings or measure sensor-to-Silver visibility live.

Reads Bronze/Silver/Quarantine via delta-rs (no Spark) and reports:
  - source latency   (kafka_timestamp - event_time)
  - bronze processing (bronze_ingest_ts - kafka_timestamp)
  - silver processing (silver_commit_ts - bronze_ingest_ts)
  - end-to-end latency (silver_commit_ts - event_time)
  - throughput estimate and quarantine rate

Drained-run timestamps are written inside Spark jobs and the demo event clock
is synthetic. They do not measure live visibility. Live mode polls the Delta
snapshot and reports when each wall-clock event was first read successfully.

Usage: python scripts/local/benchmark.py [--csv out.csv] [--live-count N] [--timeout-sec S]
"""

from __future__ import annotations

import argparse
import os
import time
from contextlib import suppress
from datetime import datetime
from datetime import timezone
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = Path(os.environ.get("HVACPULSE_DATA_ROOT", str(REPO_ROOT / ".local")))


def load(name: str) -> pd.DataFrame:
    path = DATA_ROOT / "delta" / name
    if not (path / "_delta_log").exists():
        return pd.DataFrame()
    return DeltaTable(str(path)).to_pandas()


def percentiles(series: pd.Series) -> dict[str, float]:
    if series.empty:
        return {"p50": float("nan"), "p95": float("nan"), "p99": float("nan"), "max": float("nan")}
    q = series.quantile([0.5, 0.95, 0.99])
    return {
        "p50": round(float(q.loc[0.5]), 3),
        "p95": round(float(q.loc[0.95]), 3),
        "p99": round(float(q.loc[0.99]), 3),
        "max": round(float(series.max()), 3),
    }


def measure_live(topic: str, expected: int, timeout: int) -> pd.DataFrame:
    """Observe a single clean producer run that starts after the readiness message."""
    path = DATA_ROOT / "delta" / "silver_telemetry_history"
    started = datetime.now(timezone.utc)
    deadline = time.monotonic() + timeout
    table = None
    version = None
    timings: dict[str, tuple[float, ...]] = {}
    print(f"Ready: send {expected} wall-clock events without anomalies to {topic}.", flush=True)
    while time.monotonic() < deadline:
        if table is None and (path / "_delta_log").is_dir():
            # The writer can create the directory before its first commit.
            with suppress(TableNotFoundError):
                table = DeltaTable(str(path))
        if table is not None:
            table.update_incremental()
            if table.version() != version:
                version = table.version()
                rows = table.to_pandas(
                    columns=["event_id", "event_time", "kafka_timestamp", "bronze_ingest_ts", "silver_commit_ts"],
                    filters=[("kafka_topic", "=", topic), ("event_time", ">=", started)],
                )
                observed = datetime.now(timezone.utc)
                if rows["event_id"].duplicated().any() or len(rows) > expected:
                    raise ValueError(f"Unexpected Silver rows in live cohort (read {len(rows)}, expected {expected}).")
                for event_id, event_time, kafka_ts, bronze_ts, silver_ts in rows.itertuples(index=False, name=None):
                    if event_id in timings:
                        continue
                    latency = (observed - event_time).total_seconds()
                    if latency < 0:
                        raise ValueError("Future event timestamp in live cohort; use wall-clock events on this host.")
                    timings[event_id] = (
                        latency,
                        (kafka_ts - event_time).total_seconds(),
                        (bronze_ts - kafka_ts).total_seconds(),
                        (silver_ts - bronze_ts).total_seconds(),
                        (observed - silver_ts).total_seconds(),
                    )
                if len(timings) == expected:
                    phases = pd.DataFrame.from_records(
                        list(timings.values()),
                        columns=["sensor_to_silver_visible_s", "sensor_to_kafka_s", "kafka_to_bronze_write_s",
                                 "bronze_to_silver_write_s", "silver_write_to_visible_s"],
                    )
                    return pd.DataFrame({name: percentiles(phases[name]) for name in phases}).T
        time.sleep(1)
    raise TimeoutError(f"Timed out with {len(timings)}/{expected} accepted events visible in Silver.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=None, help="Optional CSV output path")
    parser.add_argument("--live-count", type=int, help="Number of clean events to observe in live mode")
    parser.add_argument("--timeout-sec", type=int, default=300, help="Live observation timeout (default: 300)")
    args = parser.parse_args()

    if args.live_count is not None:
        if args.live_count <= 0 or args.timeout_sec <= 0:
            parser.error("live count and timeout must be positive")
        try:
            report = measure_live(os.environ.get("HVACPULSE_TOPIC", "hvac.telemetry"), args.live_count, args.timeout_sec)
        except (ValueError, TimeoutError) as exc:
            print(exc)
            return 1
        print(f"Observed {args.live_count} accepted events (seconds; includes polling and read time).")
        print("Kafka timestamps follow broker configuration; Bronze and Silver write times are not commit times.")
        print(report.to_string())
        if args.csv:
            report.to_csv(args.csv)
        return 0

    silver = load("silver_telemetry_history")
    quarantine = load("quarantine_events")
    if silver.empty:
        print("No Silver data found. Run the local pipeline first.")
        return 1

    event_time = pd.to_datetime(silver["event_time"], utc=True)
    kafka_ts = pd.to_datetime(silver["kafka_timestamp"], utc=True)
    bronze_ts = pd.to_datetime(silver["bronze_ingest_ts"], utc=True)
    silver_ts = pd.to_datetime(silver["silver_commit_ts"], utc=True)

    rows = {
        "source_latency_s": percentiles((kafka_ts - event_time).dt.total_seconds()),
        "bronze_processing_s": percentiles((bronze_ts - kafka_ts).dt.total_seconds()),
        "silver_processing_s": percentiles((silver_ts - bronze_ts).dt.total_seconds()),
        "end_to_end_latency_s": percentiles((silver_ts - event_time).dt.total_seconds()),
    }
    report = pd.DataFrame(rows).T
    report.index.name = "metric"

    span_s = max((silver_ts.max() - event_time.min()).total_seconds(), 1.0)
    received = len(silver) + len(quarantine)
    summary = {
        "silver_rows": len(silver),
        "quarantine_rows": len(quarantine),
        "quarantine_rate": round(len(quarantine) / received, 4) if received else 0.0,
        "devices": int(silver["device_id"].nunique()),
        "span_seconds": round(span_s, 1),
        "avg_throughput_eps": round(received / span_s, 2),
    }

    print("== Latency percentiles (seconds) ==")
    print(report.to_string())
    print("\n== Run summary ==")
    for key, value in summary.items():
        print(f"{key}: {value}")

    if args.csv:
        report.to_csv(args.csv)
        print(f"\nwrote {args.csv}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
