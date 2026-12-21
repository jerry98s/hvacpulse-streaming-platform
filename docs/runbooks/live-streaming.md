# Live streaming and checkpoint recovery

`-Task all` is the bounded demo. `-Task live` runs the wall-clock producer and
the same Bronze and Silver Spark queries concurrently, with separate
checkpoints. It periodically runs the existing bounded Gold job against
Silver current. Gold has no streaming checkpoint: it rebuilds and publishes
versioned metrics idempotently. Reconciliation remains on demand.

## Run and watch the dashboard

Install with `uv sync --group dev --group dashboard` (dashboard dependencies
include the read-only Delta client for the benchmark). Start Kafka with
`.\scripts\local\run_local_stack.ps1 -Task up`, or use an existing local broker.

```powershell
.\scripts\local\run_local_stack.ps1 -Task live
```

By default this uses `hvac.telemetry.live`, `.local/live`, and 10 events/s.
Set `-Count` for a finite input while leaving the queries running. In another
terminal from the repository root, point the dashboard at the same data:

```powershell
$env:HVACPULSE_DATA_ROOT = Join-Path (Get-Location) ".local/live"
.\scripts\local\run_local_stack.ps1 -Task dashboard
```

Energy and pipeline audit views refresh every five seconds. The runner logs
the latest nonempty Bronze and Silver batches, processing rates, batch time,
state-store size and Kafka partition lag when Spark reports it. Press Ctrl+C
to stop the producer and streaming queries; repeat the command with the same
topic and root to resume. Acknowledged messages that have not reached Delta
remain in Kafka and are eligible for checkpoint recovery.

## Measure sensor-to-Silver latency

Use the individual tasks below to isolate Bronze and Silver from periodic Gold
work and to leave Bronze running when interrupting Silver.

In every shell, use the same dedicated topic and fresh, absolute data root.
Leave checkpoint and Unity Catalog overrides unset, and use the default
`earliest` starting offsets so Bronze reads the warm-up records. Keep the
root and topic unchanged across a recovery test.

```powershell
$env:HVACPULSE_DATA_ROOT = Join-Path ([System.IO.Path]::GetTempPath()) "hvacpulse-live"
$topic = "hvac.telemetry.live"
$runner = ".\scripts\local\run_local_stack.ps1"
```

1. Create the topic and seed warm-up records:
   ```powershell
   & $runner -Task topics -Topic $topic
   & $runner -Task simulate -Live -Topic $topic -Count 50 -Rate 10 -AnomalyRate 0
   ```
2. In separate shells, start Bronze and then Silver. Before starting Silver,
   wait for `delta/bronze_telemetry/_delta_log/00000000000000000000.json` under
   the data root. Before measuring, wait for the corresponding first commit
   in `silver_telemetry_current`.
   ```powershell
   & $runner -Task bronze -Live -Topic $topic
   & $runner -Task silver -Live -Topic $topic
   ```
3. Start the observer. After it prints `Ready`, run the producer in another shell:
   ```powershell
   & $runner -Task benchmark -Live -Topic $topic -Count 600
   & $runner -Task simulate -Live -Topic $topic -Count 600 -Rate 10 -AnomalyRate 0
   ```

The observer reports p50/p95/p99 and max for clean events generated after it
started. Each latency includes polling and query/read time: it is an upper
bound on Delta visibility, not the timestamp evaluated inside a Spark write.
The report also breaks down the Kafka record timestamp, Bronze and Silver
write-time markers, and the final wait for visibility. These markers are not
Delta commit timestamps. Gold refresh duration is logged separately; window
publication is not a one-to-one event latency measurement.
Warm-up and other topics are excluded; fewer than 600 accepted rows is a
failed run, not a smaller sample. Record the producer's achieved rate,
hardware, run size and percentiles together. One workload does not establish
maximum sustainable throughput or latency in Azure.

### Recorded local baseline

On a Linux VM with 4 vCPUs, Java 17, Kafka 3.9.1, Spark 3.5.5 and Delta 3.2.1,
two `local[2]` Spark applications accepted all 600 clean events produced at
10.0 events/s after a 50-record warm-up. Sensor-to-Silver visibility was
8.625 s p50, 13.404 s p95 and 15.408 s p99. This workload did not meet the
five-second p95 target.

With periodic Gold enabled in one local Spark application, an 80-event
checkpoint-resume run at 4.0 events/s measured 21.891 s p95 Silver visibility.
The Bronze-to-Silver write phase was 18.068 s p95. The cohorts and execution
modes differ, so this is not a before/after comparison.

## Recover and reconcile

- **Checkpoint recovery:** Repeat the paired observer and producer commands.
  While producing, interrupt the Silver job, then restart it with the same
  command, root and topic. Keep Bronze running. The observer should account for
  all new accepted events; record elapsed time from interruption to catch-up
  separately from steady-state latency. Do not run a drain or a second copy
  against either live checkpoint.
- **Recorded restart:** Silver was force-stopped during a second, 300-event
  run at 10 events/s. All 300 were readable about 30 s after the stop. Across
  warm-up, baseline and restart there were 950 rows each in Bronze, Silver
  history and Silver current, with no duplicate keys in any of the three.
- **Invalid and late telemetry:** After the clean cohort finishes, run the
  same simulator with `-AnomalyRate 0.30` and inspect `quarantine_events` for
  typed errors. Do not mix it into the clean latency cohort.
- **Historical correction:** The separate
  [Delta portfolio tests](../../tests/delta/test_portfolio_demo.py) verify that
  a corrected observation restates both windows intersecting its interval.
  They also inject failures between history and current writes in Silver and
  Gold and verify replay repairs current without duplicating versions.

In the recorded dirty run, Silver quarantined eight corrupt payloads as
`SCHEMA_INVALID` and five too-late observations as `EVENT_TOO_LATE`. A separate
accepted revision changed one finalized window from 0.014139 to 0.027778 kWh
under the previous fixed-cadence formula (`gold-v2`). Gold retained version 1 (`FINAL`)
and published version 2 (`RESTATED`).

## Interpret energy and coverage

`gold-v3` holds a power observation until the next event or the equipment's
`energy_max_hold_sec`, whichever comes first. The last observation has at
most one nominal reporting interval of support. Intervals are split at UTC
window boundaries, so a late point can change both adjacent windows. Energy
is the sum of `kW × covered seconds / 3600`. Coverage is covered seconds
divided by window seconds. Missing power contributes no coverage and no
energy; a valid 0 kW interval contributes coverage and zero energy.

The existing Gold table remains at one-minute grain; a device that sends
nothing is surfaced in the sensor-freshness job instead of generating
synthetic Gold rows. The [Spark tests](../../tests/spark/test_transforms.py)
verify hourly and daily boundary calculations without adding materialized
hourly or daily tables.

For intentional Kafka or Bronze replays, follow [the replay runbook](local-replay.md).
