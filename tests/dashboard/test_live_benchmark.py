from __future__ import annotations

from datetime import datetime
from datetime import timedelta
from datetime import timezone

import pandas as pd
import pytest
from deltalake import write_deltalake

from scripts.local import benchmark

pytestmark = pytest.mark.dashboard


def test_live_benchmark_filters_warmup_and_other_topics(tmp_path, monkeypatch):
    start = datetime(2026, 12, 21, tzinfo=timezone.utc)
    timestamps = iter([start, start + timedelta(seconds=5)])

    class Clock:
        @staticmethod
        def now(tz):
            return next(timestamps).astimezone(tz)

    monkeypatch.setattr(benchmark, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(benchmark, "datetime", Clock)
    event_times = [start - timedelta(seconds=1), start + timedelta(seconds=1), start + timedelta(seconds=2)]
    write_deltalake(
        tmp_path / "delta" / "silver_telemetry_history",
        pd.DataFrame(
            {
                "event_id": ["warmup", "elsewhere", "observed"],
                "kafka_topic": ["live", "other", "live"],
                "event_time": event_times,
                "kafka_timestamp": [ts + timedelta(milliseconds=100) for ts in event_times],
                "bronze_ingest_ts": [ts + timedelta(seconds=1) for ts in event_times],
                "silver_commit_ts": [ts + timedelta(seconds=2) for ts in event_times],
            }
        ),
    )

    result = benchmark.measure_live("live", expected=1, timeout=5)
    assert result.loc["sensor_to_silver_visible_s", "p95"] == 3.0
    assert result.loc["sensor_to_kafka_s", "p95"] == 0.1
    assert result.loc["kafka_to_bronze_write_s", "p95"] == 0.9
    assert result.loc["bronze_to_silver_write_s", "p95"] == 1.0
    assert result.loc["silver_write_to_visible_s", "p95"] == 1.0


def test_live_benchmark_fails_without_expected_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(benchmark, "DATA_ROOT", tmp_path)
    (tmp_path / "delta" / "silver_telemetry_history" / "_delta_log").mkdir(parents=True)
    monotonic = iter([0.0, 1.0, 6.0])
    monkeypatch.setattr(benchmark.time, "monotonic", lambda: next(monotonic))
    monkeypatch.setattr(benchmark.time, "sleep", lambda _: None)

    with pytest.raises(TimeoutError, match="0/5 accepted events"):
        benchmark.measure_live("live", expected=5, timeout=5)
