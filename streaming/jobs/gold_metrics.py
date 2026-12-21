"""Silver → Gold windowed metrics with versioning and restatement.

Gold current  (keyed site_id + device_id + window_start)      — idempotent MERGE
Gold history  (key + metric_version, append-only)             — every published
                                                                  version kept

A window whose inputs changed after publication is republished with an
incremented ``metric_version`` and status RESTATED; the previous version stays
in history so a customer report can be reproduced as of any date.

Energy integrates power over event-time intervals, capped by each device's
hold policy. Intervals are split at UTC window boundaries; uncovered time
contributes neither measured energy nor coverage.

Usage: python -m streaming.jobs.gold_metrics
"""

from __future__ import annotations

import argparse
import re
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from math import isfinite

from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql.functions import avg
from pyspark.sql.functions import coalesce
from pyspark.sql.functions import col
from pyspark.sql.functions import concat_ws
from pyspark.sql.functions import count
from pyspark.sql.functions import create_map
from pyspark.sql.functions import current_timestamp
from pyspark.sql.functions import explode
from pyspark.sql.functions import floor
from pyspark.sql.functions import greatest
from pyspark.sql.functions import lead
from pyspark.sql.functions import least
from pyspark.sql.functions import lit
from pyspark.sql.functions import max as max_
from pyspark.sql.functions import round as round_
from pyspark.sql.functions import row_number
from pyspark.sql.functions import sequence
from pyspark.sql.functions import sha2
from pyspark.sql.functions import sum as sum_
from pyspark.sql.functions import timestamp_micros
from pyspark.sql.functions import to_date
from pyspark.sql.functions import unix_micros
from pyspark.sql.functions import when
from pyspark.sql.functions import window

from quality.signals import load_equipment_limits
from streaming.config import Settings
from streaming.config import load_settings
from streaming.ops import StageRun
from streaming.spark_session import create_spark

CALCULATION_VERSION = "gold-v3"
GOLD_KEY = ["site_id", "device_id", "window_start"]
METRIC_VALUE_COLUMNS = [
    "event_count",
    "avg_power_kw",
    "max_power_kw",
    "avg_zone_temp_c",
    "avg_humidity_pct",
    "energy_kwh",
    "coverage",
    "incomplete",
]
ROUNDED_COLUMNS = [c for c in METRIC_VALUE_COLUMNS if c not in ("event_count", "incomplete")]
METRIC_DECIMALS = 6

OPEN = "OPEN"
FINAL = "FINAL"
RESTATED = "RESTATED"


def _window_seconds(duration: str) -> int:
    match = re.fullmatch(r"([1-9]\d*) (second|minute|hour|day)s?", duration)
    if not match:
        raise ValueError(f"Expected a whole-second UTC window duration, got {duration!r}")
    return int(match[1]) * {"second": 1, "minute": 60, "hour": 3600, "day": 86400}[match[2]]


def _device_seconds(policy: dict[str, float]):
    return create_map(*[lit(value) for item in policy.items() for value in item])[col("device_id")]


def _integrate_power(
    readings: DataFrame,
    cadence: dict[str, float],
    hold: dict[str, float],
    width: int,
) -> DataFrame:
    timeline = Window.partitionBy("site_id", "device_id").orderBy("_start_us")
    points = readings.groupBy("site_id", "device_id", "event_time").agg(avg("power_kw").alias("_kw"))
    points = points.withColumn("_start_us", unix_micros("event_time"))
    next_us = lead("_start_us").over(timeline)
    tail_us = col("_start_us") + (_device_seconds(cadence) * lit(1_000_000)).cast("long")
    cap_us = col("_start_us") + (_device_seconds(hold) * lit(1_000_000)).cast("long")
    intervals = (
        points.withColumn("_end_us", coalesce(least(coalesce(next_us, tail_us), cap_us), col("_start_us")))
        .filter(col("_end_us") > col("_start_us"))
        .withColumn(
            "_window_index",
            explode(sequence(
                floor(col("_start_us") / lit(width)),
                floor((col("_end_us") - lit(1)) / lit(width)),
            )),
        )
        .withColumn("window_start", timestamp_micros(col("_window_index") * lit(width)))
    )
    left = col("_window_index") * lit(width)
    covered_us = least(col("_end_us"), left + lit(width)) - greatest(col("_start_us"), left)
    summary = intervals.groupBy(*GOLD_KEY).agg(
        sum_(when(col("_kw").isNotNull(), covered_us).otherwise(lit(0))).alias("_covered_us"),
        sum_(col("_kw") * covered_us).alias("_power_us"),
    )
    return summary.select(
        *GOLD_KEY,
        (col("_power_us") / lit(3_600_000_000)).alias("energy_kwh"),
        (coalesce(col("_covered_us"), lit(0)) / lit(width)).alias("coverage"),
    )


def compute_window_metrics(
    silver_current: DataFrame,
    report_interval_sec: dict[str, float],
    *,
    window_duration: str = "1 minute",
    max_hold_sec: dict[str, float] | None = None,
    finalize_after: timedelta = timedelta(minutes=10),
    now: datetime | None = None,
) -> DataFrame:
    """Complete-window aggregates from the current (latest-revision) Silver state."""
    if not report_interval_sec or any(not isfinite(v) or v <= 0 for v in report_interval_sec.values()):
        raise ValueError("Every device needs a positive expected report interval")
    if max_hold_sec and (
        max_hold_sec.keys() - report_interval_sec.keys()
        or any(not isfinite(v) or v <= 0 for v in max_hold_sec.values())
    ):
        raise ValueError("Hold limits must be positive seconds for known devices")
    hold_sec = report_interval_sec | (max_hold_sec or {})
    window_seconds = _window_seconds(window_duration)
    now = now or datetime.now(timezone.utc)
    finalize_before = now - finalize_after
    readings = silver_current.filter(col("event_time").isNotNull())
    samples = (
        readings.groupBy("site_id", "device_id", window(col("event_time"), window_duration))
        .agg(
            count("*").alias("event_count"),
            avg("power_kw").alias("avg_power_kw"),
            max_("power_kw").alias("max_power_kw"),
            avg("zone_temp_c").alias("avg_zone_temp_c"),
            avg("relative_humidity_pct").alias("avg_humidity_pct"),
        )
        .withColumn("window_start", col("window.start"))
        .drop("window")
    )
    width_us = window_seconds * 1_000_000
    metrics = (
        samples.join(_integrate_power(readings, report_interval_sec, hold_sec, width_us), GOLD_KEY, "full")
        .withColumn("window_end", timestamp_micros(unix_micros("window_start") + lit(width_us)))
        .fillna({"coverage": 0.0, "event_count": 0})
        .withColumn(
            "incomplete",
            col("coverage") < lit(0.95)
        )
        # Spark double sums vary in the last bits with partition order; rounding
        # keeps that noise out of _content_hash so it never restates a window.
        .withColumns({c: round_(col(c), METRIC_DECIMALS) for c in ROUNDED_COLUMNS})
        .withColumn(
            "window_status",
            when(col("window_end") < lit(finalize_before), lit(FINAL)).otherwise(lit(OPEN)),
        )
    )
    content = concat_ws(
        "|", lit(CALCULATION_VERSION), *[coalesce(col(c).cast("string"), lit("")) for c in METRIC_VALUE_COLUMNS]
    )
    return metrics.withColumn("_content_hash", sha2(content, 256))


def _merge_history(
    spark: SparkSession, settings: Settings, published: DataFrame
) -> None:
    """Publish each business-window version once, including after job retries."""
    if published.limit(1).count() == 0:
        return
    if not settings.delta_exists(spark, settings.gold_history_path):
        settings.write_delta(published, settings.gold_history_path, partition_by=["window_date"])
        return
    target = settings.delta_table(spark, settings.gold_history_path)
    history_key = [*GOLD_KEY, "metric_version"]
    condition = " AND ".join(f"t.{column} = s.{column}" for column in history_key)
    target.alias("t").merge(published.alias("s"), condition).whenNotMatchedInsertAll().execute()


def publish_gold(spark: SparkSession, metrics: DataFrame, settings: Settings) -> None:
    """Versioned publish: append new/changed versions to history, merge current."""
    metrics = metrics.persist()
    try:
        _publish_gold(spark, metrics, settings)
    finally:
        metrics.unpersist()


def _read_version(spark: SparkSession, settings: Settings, target: str, version: int | None) -> DataFrame:
    if version is None:
        return settings.read_delta(spark, target)
    reader = spark.read.format("delta").option("versionAsOf", version)
    return reader.table(target) if settings.is_table_target(target) else reader.load(target)


def _published_windows(spark: SparkSession, settings: Settings) -> DataFrame | None:
    history_target = settings.gold_history_path
    if settings.delta_exists(spark, history_target):
        # Pin the source version: history can advance before the current-table MERGE.
        version = settings.delta_table(spark, history_target).history(1).first().version
        history = _read_version(spark, settings, history_target, version)
        latest = Window.partitionBy(*GOLD_KEY).orderBy(col("metric_version").desc())
        return history.withColumn("_rank", row_number().over(latest)).filter(col("_rank") == 1)
    if settings.delta_exists(spark, settings.gold_current_path):
        return settings.read_delta(spark, settings.gold_current_path)
    return None


def _publish_gold(spark: SparkSession, metrics: DataFrame, settings: Settings) -> None:
    prior = _published_windows(spark, settings)
    if prior is not None:
        existing = prior.select(
            *GOLD_KEY,
            col("metric_version").alias("_prior_version"),
            col("_content_hash").alias("_prior_hash"),
            col("window_status").alias("_prior_status"),
            col("restated_at").alias("_prior_restated_at"),
        )
        joined = (
            metrics.join(existing, GOLD_KEY, "left")
            .withColumn("_content_changed", col("_prior_hash").isNull() | (col("_prior_hash") != col("_content_hash")))
            .withColumn(
                "window_status",
                when(
                    col("_prior_status").isin(FINAL, RESTATED) & col("_content_changed"), lit(RESTATED),
                )
                .when(col("_prior_status").isin(FINAL, RESTATED), col("_prior_status"))
                .otherwise(col("window_status")),
            )
            .withColumn("_changed", col("_content_changed") | (col("_prior_status") != col("window_status")))
        )
        versioned = (
            joined.withColumn(
                "metric_version",
                when(col("_prior_hash").isNull(), lit(1)).otherwise(
                    when(col("_changed"), col("_prior_version") + 1).otherwise(col("_prior_version"))
                ),
            )
            .withColumn(
                "restated_at",
                when(
                    col("_content_changed") & col("_prior_status").isin(FINAL, RESTATED),
                    current_timestamp(),
                ).otherwise(col("_prior_restated_at")),
            )
            .drop("_prior_version", "_prior_hash", "_prior_status", "_prior_restated_at")
        )
        to_publish = versioned.filter(col("_changed")).drop("_changed", "_content_changed")
        versioned = versioned.drop("_changed", "_content_changed")
    else:
        versioned = metrics.withColumn("metric_version", lit(1)).withColumn(
            "restated_at", lit(None).cast("timestamp")
        )
        to_publish = versioned

    published = to_publish.withColumn("published_at", current_timestamp()).withColumn(
        "calculation_version", lit(CALCULATION_VERSION)
    ).withColumn("window_date", to_date(col("window_start")))
    _merge_history(spark, settings, published)

    versioned = versioned.withColumn("window_date", to_date(col("window_start")))
    if not settings.delta_exists(spark, settings.gold_current_path):
        settings.write_delta(versioned, settings.gold_current_path, partition_by=["window_date"])
    else:
        target = settings.delta_table(spark, settings.gold_current_path)
        condition = " AND ".join(f"t.{k} = s.{k}" for k in GOLD_KEY)
        (
            target.alias("t")
            .merge(versioned.alias("s"), condition)
            .whenMatchedUpdateAll(condition="t.metric_version < s.metric_version")
            .whenNotMatchedInsertAll()
            .execute()
        )


def run(settings: Settings, *, spark: SparkSession | None = None) -> None:
    spark = spark if spark is not None else create_spark("hvacpulse-gold-metrics", delta=True)
    with StageRun(
        spark,
        settings,
        "gold_metrics",
        inputs=["silver_telemetry_current"],
        outputs=["gold_hvac_metrics_history", "gold_hvac_metrics_current"],
    ) as stage:
        silver_current = _read_version(
            spark, settings, settings.silver_current_path, stage.input_versions["silver_telemetry_current"]
        )
        equipment = load_equipment_limits(settings.known_devices_csv)
        intervals = {device: limits.expected_report_interval_sec for device, limits in equipment.items()}
        hold = {
            device: limits.energy_max_hold_sec for device, limits in equipment.items()
            if limits.energy_max_hold_sec is not None
        }
        metrics = compute_window_metrics(silver_current, intervals, max_hold_sec=hold)
        publish_gold(spark, metrics, settings)


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description="Gold metrics job").parse_args(argv)
    run(load_settings())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
