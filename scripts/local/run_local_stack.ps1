# Local stack runner for HVACPulse.
#
#   .\scripts\local\run_local_stack.ps1 -Task all
#
# Order matters: Kafka up -> topics -> simulate -> bronze -> silver -> gold.
# `-Task all` runs the full demo in that order (streaming jobs use
# trigger(availableNow) so each one drains its input and exits).
#
# Prerequisites: Docker Desktop, Python 3.10+ (or uv), Java 11/17 for Spark.

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("up", "down", "topics", "simulate", "bronze", "silver", "gold",
                 "quality", "recommendations", "reconcile", "benchmark", "dashboard",
                 "maintain", "semantic", "test", "verify", "health", "all", "live", "plant-all", "plant-cycle",
                 "plant-silver", "features", "train", "control")]
    [string]$Task,

    [int]$Count = 2000,
    [double]$Rate = 100.0,
    [double]$AnomalyRate = 0.15,
    [string]$Topic = "hvac.telemetry",
    [int]$Partitions = 6,
    [switch]$Live,
    [int]$TimeoutSec = 300,
    [switch]$SimulateControl,
    [string]$PythonExecutable = ""
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ComposeFile = Join-Path $RepoRoot "infra\docker\compose\docker-compose.yml"

$Python = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $Python)) { $Python = Join-Path $RepoRoot ".venv/bin/python" }
if ($PythonExecutable) { $Python = $PythonExecutable }
if (-not (Test-Path $Python)) { $Python = "python" }
if ($Live -and $Task -notin @("simulate", "bronze", "silver", "benchmark")) {
    throw "-Live is supported for simulate, bronze, silver, and benchmark."
}
if ($Live -and -not $env:HVACPULSE_DATA_ROOT) {
    throw "Set HVACPULSE_DATA_ROOT to a separate live-run directory."
}
if (($Live -or $Task -eq "live") -and ($env:HVACPULSE_CHECKPOINT_ROOT -or ($env:HVACPULSE_CATALOG -and $env:HVACPULSE_SCHEMA))) {
    throw "-Live uses local tables and checkpoints under HVACPULSE_DATA_ROOT. Unset the checkpoint and Unity Catalog overrides."
}
$PreviousTopic = $env:HVACPULSE_TOPIC
$PreviousDataRoot = $env:HVACPULSE_DATA_ROOT
if ($Task -eq "live") {
    if (-not $PSBoundParameters.ContainsKey("Topic")) { $Topic = "hvac.telemetry.live" }
    if (-not $PSBoundParameters.ContainsKey("Rate")) { $Rate = 10.0 }
    if (-not $env:HVACPULSE_DATA_ROOT) { $env:HVACPULSE_DATA_ROOT = Join-Path $RepoRoot ".local/live" }
}
$LimitLive = $PSBoundParameters.ContainsKey("Count")
$env:HVACPULSE_TOPIC = $Topic

function Invoke-Plant {
    param([string]$Module, [string[]]$Arguments)
    Push-Location $RepoRoot
    try {
        & $Python -m $Module @Arguments
        if ($LASTEXITCODE -ne 0) { throw "Plant stage failed: $Module" }
    } finally { Pop-Location }
}

function Invoke-Up {
    # Windows PowerShell turns redirected native stderr into an error record;
    # under Stop, a cold broker's startup WARN would abort the readiness retry.
    $ErrorActionPreference = "Continue"
    docker compose -f $ComposeFile up -d
    Write-Host "Waiting for Kafka..."
    $ready = $false
    foreach ($i in 1..30) {
        docker exec hvacpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $ready) { throw "Kafka did not become ready in time." }
    docker compose -f $ComposeFile ps
}

function Invoke-Down {
    docker compose -f $ComposeFile down
}

function Invoke-Topics {
    Push-Location $RepoRoot
    try {
        # Use the same configured broker and topic as the producer and Spark.
        # Single quotes only: PowerShell mangles embedded double quotes in -c.
        & $Python -c @"
import sys
from kafka.admin import KafkaAdminClient, NewTopic
from streaming.config import load_settings
settings = load_settings()
topic = settings.topic
admin = KafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
try:
    admin.create_topics([NewTopic(topic, num_partitions=int(sys.argv[1]), replication_factor=1)])
    print('created topic', topic)
except Exception as exc:
    if 'TopicAlreadyExists' in type(exc).__name__:
        print('topic already exists:', topic)
    else:
        raise
print(admin.describe_topics([topic]))
"@ $Partitions
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Simulate {
    Push-Location $RepoRoot
    try {
        $Mode = @()
        if ($Live) { $Mode += "--wall-clock" }
        & $Python -m ingestion.producer --count $Count --rate $Rate --anomaly-rate $AnomalyRate @Mode
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Bronze {
    Push-Location $RepoRoot
    try {
        $Mode = @()
        if (-not $Live) { $Mode += "--once" }
        & $Python -m streaming.jobs.bronze_ingest @Mode
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Live {
    Invoke-Topics
    Push-Location $RepoRoot
    try {
        $Limit = @()
        if ($LimitLive) { $Limit += @("--count", "$Count") }
        & $Python -m streaming.jobs.local_live --rate $Rate --anomaly-rate $AnomalyRate @Limit
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Silver {
    Push-Location $RepoRoot
    try {
        $Mode = @()
        if (-not $Live) { $Mode += "--once" }
        & $Python -m streaming.jobs.silver_transform @Mode
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Gold {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.gold_metrics
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Quality {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.quality_metrics
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Recommendations {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.recommendations_job
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Reconcile {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.reconciliation
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Benchmark {
    Push-Location $RepoRoot
    try {
        $Mode = @()
        if ($Live) { $Mode += @("--live-count", "$Count", "--timeout-sec", "$TimeoutSec") }
        & $Python scripts/local/benchmark.py @Mode
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Dashboard {
    Push-Location $RepoRoot
    try {
        & $Python -m streamlit run dashboard/app.py
    } finally { Pop-Location }
}

function Invoke-Maintenance {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.maintenance --optimize --vacuum --retention-days 7
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Semantic {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.semantic_layer
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Verify {
    Push-Location $RepoRoot
    try {
        & $Python scripts\local\verify_local.py
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Health {
    Push-Location $RepoRoot
    try {
        & $Python -m streaming.jobs.pipeline_health
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

function Invoke-Test {
    Push-Location $RepoRoot
    try {
        & $Python -m pytest tests/unit -m unit
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        & $Python contracts\check_compatibility.py contracts\avro
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally { Pop-Location }
}

# One run id per invocation groups its stages in ops_pipeline_stage_runs. Restore
# the caller's value afterwards: $env: changes outlive the script in this session.
$PreviousRunId = $env:HVACPULSE_RUN_ID
$env:HVACPULSE_RUN_ID = "local-{0}-{1}" -f (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ"),
    [guid]::NewGuid().ToString("N").Substring(0, 8)
try {
switch ($Task) {
    "plant-all" {
        Invoke-Up
        Invoke-Topics
        $PlantArgs = @("bootstrap", "--count", "$Count")
        if ($SimulateControl) { $PlantArgs += "--simulate" }
        Invoke-Plant "streaming.jobs.plant_pipeline" $PlantArgs
    }
    "plant-cycle" {
        $PlantArgs = @("cycle")
        if ($SimulateControl) { $PlantArgs += "--simulate" }
        Invoke-Plant "streaming.jobs.plant_pipeline" $PlantArgs
    }
    "plant-silver" { Invoke-Plant "streaming.jobs.plant_silver" @("--once") }
    "features" { Invoke-Plant "streaming.jobs.plant_features" @("--once") }
    "train" { Invoke-Plant "streaming.jobs.plant_learning" @("train") }
    "control" {
        $PlantArgs = @("control")
        if ($SimulateControl) { $PlantArgs += "--simulate" }
        Invoke-Plant "streaming.jobs.plant_learning" $PlantArgs
    }
    "up"       { Invoke-Up }
    "down"     { Invoke-Down }
    "topics"   { Invoke-Topics }
    "simulate" { Invoke-Simulate }
    "bronze"   { Invoke-Bronze }
    "silver"   { Invoke-Silver }
    "gold"     { Invoke-Gold }
    "quality"  { Invoke-Quality }
    "recommendations" { Invoke-Recommendations }
    "reconcile" { Invoke-Reconcile }
    "benchmark" { Invoke-Benchmark }
    "dashboard" { Invoke-Dashboard }
    "maintain"  { Invoke-Maintenance }
    "semantic"  { Invoke-Semantic }
    "test"     { Invoke-Test }
    "verify"   { Invoke-Verify }
    "health"   { Invoke-Health }
    "live"     { Invoke-Live }
    "all" {
        Invoke-Up
        Invoke-Topics
        Invoke-Simulate
        Invoke-Bronze
        Invoke-Silver
        Invoke-Gold
        Invoke-Quality
        Invoke-Recommendations
        Invoke-Reconcile
        Invoke-Semantic
        Invoke-Maintenance
        Invoke-Verify
        Invoke-Benchmark
        Invoke-Health
    }
}
} finally {
    $env:HVACPULSE_RUN_ID = $PreviousRunId
    $env:HVACPULSE_TOPIC = $PreviousTopic
    $env:HVACPULSE_DATA_ROOT = $PreviousDataRoot
}
