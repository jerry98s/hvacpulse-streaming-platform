# Live streaming and checkpoint recovery

`-Task all` is the bounded demo. This run uses the same Bronze and Silver jobs
with continuous micro-batches and the same validation and Delta writes. Gold
and reconciliation stay bounded; no model training or mock control is needed.

## Measure sensor-to-Silver latency

Install with `uv sync --group dev --group dashboard` (dashboard dependencies
include the read-only Delta client for the benchmark). Start Kafka with
`.\scripts\local\run_local_stack.ps1 -Task up`, or use an existing local broker.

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
  a corrected observation restates Gold and preserves previous metric
  versions. They also inject a failure between the Silver history and current
  writes and verify that replay repairs current without duplicating history.

In the recorded dirty run, Silver quarantined eight corrupt payloads as
`SCHEMA_INVALID` and five too-late observations as `EVENT_TOO_LATE`. A separate
accepted revision changed one finalized window from 0.014139 to 0.027778 kWh
under the existing fixed-cadence formula. Gold retained version 1 (`FINAL`)
and published version 2 (`RESTATED`).

For intentional Kafka or Bronze replays, follow [the replay runbook](local-replay.md).
