# CryptoPulse - one-command startup with automatic downtime catch-up & pre-dashboard calculations.
#
#   powershell -ExecutionPolicy Bypass -File scripts\start.ps1
#   powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Full       (force HDFS archive + baseline + metrics)
#   powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Analytics  (force full Silver/Gold/ML refresh)
#
# Steps: Docker services -> wait for Kafka/MongoDB/consumer -> ensure topics & indexes
#        -> fill any offline gaps (candles, macro, news) & run stale calculations BEFORE launching dashboard
#        -> live producers (Binance, FRED, GDELT) -> dashboard (http://localhost:8501, waits until HTTP 200).

param([switch]$Full, [switch]$Analytics)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)      # project root
$root = (Get-Location).Path
$python = Join-Path $root ".venv\Scripts\python.exe"

if (-not (Test-Path $python)) {
    Write-Host "Virtual environment not found at $python. Create .venv and install requirements.txt first."
    exit 1
}

function Wait-Until($label, [scriptblock]$check, $tries = 40) {
    $prevErrorAction = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        for ($i = 0; $i -lt $tries; $i++) {
            $global:LASTEXITCODE = 0
            $ok = & $check
            if ($ok) { Write-Host "   $label is ready"; return }
            Start-Sleep -Seconds 3
        }
    } finally {
        $ErrorActionPreference = $prevErrorAction
    }
    Write-Host "   $label did not become ready in time. Check: docker compose ps"
    exit 1
}

function Invoke-Checked($label, [scriptblock]$action) {
    & $action
    if ($LASTEXITCODE -ne 0) {
        Write-Host "   $label failed (exit code $LASTEXITCODE)."
        exit $LASTEXITCODE
    }
}

Write-Host "1/6 Starting Docker services..."
$prevEAP = $ErrorActionPreference
$ErrorActionPreference = "Continue"
docker info 1>$null 2>$null
$dockerReady = ($LASTEXITCODE -eq 0)
$ErrorActionPreference = $prevEAP
if (-not $dockerReady) {
    $dockerExe = @(
        (Join-Path $env:LOCALAPPDATA "Programs\DockerDesktop\Docker Desktop.exe"),
        (Join-Path $env:ProgramFiles "Docker\Docker\Docker Desktop.exe")
    ) | Where-Object { Test-Path $_ } | Select-Object -First 1
    if ($dockerExe) {
        Write-Host "   Docker Desktop is stopped; launching $dockerExe ..."
        Start-Process -FilePath $dockerExe
        Wait-Until "Docker Engine" {
            docker info 1>$null 2>$null
            return ($LASTEXITCODE -eq 0)
        } 60
    } else {
        Write-Host "   Docker Engine is not running and Docker Desktop executable was not found."
        exit 1
    }
}
Invoke-Checked "Docker Compose" { docker compose up -d }

Write-Host "2/6 Waiting for Kafka, MongoDB, and consumer-price..."
Wait-Until "Kafka" {
    docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list 1>$null 2>$null
    return ($LASTEXITCODE -eq 0)
}
Wait-Until "MongoDB" {
    docker exec mongodb mongosh --quiet --eval "db.runCommand({ping:1}).ok" 1>$null 2>$null
    return ($LASTEXITCODE -eq 0)
}
Wait-Until "consumer-price" {
    $running = docker inspect -f "{{.State.Running}}" consumer-price 2>$null
    return ($LASTEXITCODE -eq 0 -and ($running -eq "true"))
}

Write-Host "3/6 Ensuring Kafka topics and MongoDB indexes exist..."
$topics = @(
    @{ Name = "price";    Partitions = 3 },
    @{ Name = "news";     Partitions = 1 },
    @{ Name = "annonces"; Partitions = 1 }
)
foreach ($t in $topics) {
    Invoke-Checked "Kafka topic '$($t.Name)'" {
        docker exec kafka kafka-topics --bootstrap-server kafka:29092 `
            --create --if-not-exists --topic $t.Name `
            --partitions $t.Partitions --replication-factor 1 1>$null
    }
}
Invoke-Checked "MongoDB init" { & $python src\pipeline\init_mongo.py }

Write-Host "4/6 Catching up missed data & updating calculations before opening dashboard..."
Invoke-Checked "Pre-catchup check" { & $python src\pipeline\smart_sync.py --pre }
Invoke-Checked "Candle catch-up (+wait for Spark consumer)" { & $python src\pipeline\catch_up.py --auto-backfill --wait }

$planArgs = @("src\pipeline\smart_sync.py", "--plan")
if ($Full)      { $planArgs += "--full" }
if ($Analytics) { $planArgs += "--analytics" }
$planRaw = & $python @planArgs
if ($LASTEXITCODE -ne 0) {
    Write-Host "   Sync planner failed (exit code $LASTEXITCODE)."
    exit $LASTEXITCODE
}
$plan = $planRaw | ConvertFrom-Json
Write-Host ("   Sync plan: macro={0}, news={1}, archive_days={2}, metrics_days={3}, resample={4}, regime={5}, event_study={6}, forecasts={7}" -f `
    $plan.need_macro, $plan.need_news, $plan.need_archive_days, $plan.need_metrics_days, `
    $plan.need_resample, $plan.need_regime, $plan.need_event_study, $plan.need_forecasts)

if ($plan.need_macro) {
    $macroSince = if ($Analytics) { "2017-08-01" } else { (Get-Date).ToUniversalTime().AddDays(-60).ToString("yyyy-MM-dd") }
    Invoke-Checked "FRED/FOMC macro catch-up" { & $python src\macro\macro_backfill.py --start-date $macroSince }
}
if ($plan.need_news) {
    if ($Analytics) {
        Invoke-Checked "GDELT full news sync" { & $python src\news\gdelt_backfill.py }
    } else {
        Invoke-Checked "GDELT news catch-up" { & $python src\news\gdelt_backfill.py --auto-catchup }
    }
}
if ($plan.need_finbert) {
    Invoke-Checked "GPU FinBERT news sentiment" { & $python src\news\finbert_sentiment.py }
}
if ($plan.need_q1_1s) {
    Invoke-Checked "Binance 1s macro shock study" { & $python src\batch\q1_subsecond_job.py }
}
if ($plan.need_hdfs) {
    Write-Host "   Waiting for HDFS namenode & datanode..."
    Wait-Until "HDFS" {
        docker exec namenode hdfs dfsadmin -safemode wait 1>$null 2>$null
        if ($LASTEXITCODE -ne 0) { return $false }
        $report = docker exec namenode hdfs dfsadmin -report 2>$null
        return ($LASTEXITCODE -eq 0 -and (($report -join "`n") -match "Live datanodes \([1-9]"))
    }
    if ($plan.need_archive_days -gt 0) {
        Invoke-Checked "HDFS archive (--days $($plan.need_archive_days))" { docker compose run --rm batch-archive --days $plan.need_archive_days }
    }
    if ($plan.need_baseline) {
        Invoke-Checked "Baseline z-score job" { docker compose run --rm batch-baseline }
    }
    if ($plan.need_metrics_days -gt 0) {
        Invoke-Checked "Batch live_metrics (--days $($plan.need_metrics_days))" { docker compose run --rm batch-metrics --days $plan.need_metrics_days }
    }
    if ($plan.need_resample) {
        Invoke-Checked "Silver resample job" { docker compose run --rm batch-resample }
    }
    if ($plan.need_regime) {
        Invoke-Checked "Gold market regimes job" { docker compose run --rm batch-regime }
    }
    if ($plan.need_event_study) {
        Invoke-Checked "Gold event studies job" { docker compose run --rm batch-event-study }
    }
}
if ($plan.need_forecasts) {
    Invoke-Checked "GPU ML & Chronos forecasts" { & $python src\ml\forecast_job.py }
}
if ($plan.need_archive_days -gt 0 -or $plan.need_regime -or $plan.need_forecasts) {
    Invoke-Checked "Mark sync complete" { & $python src\pipeline\smart_sync.py --mark-synced }
}

Write-Host "5/6 Starting the live producers (Binance, FRED, GDELT)..."
$procs = Get-CimInstance Win32_Process -Filter "Name='python.exe'" -ErrorAction SilentlyContinue
foreach ($spec in @(
    @{ Label = "Binance producer"; Pattern = 'binance_producer\.py'; Script = 'src\producers\binance_producer.py' },
    @{ Label = "FRED producer";    Pattern = 'fred_producer\.py';    Script = 'src\producers\fred_producer.py' },
    @{ Label = "GDELT producer";   Pattern = 'gdelt_producer\.py';   Script = 'src\producers\gdelt_producer.py' }
)) {
    $running = $procs | Where-Object { $_.CommandLine -match $spec.Pattern }
    if ($running) {
        Write-Host "   $($spec.Label) is already running (skipped)."
    } else {
        Start-Process powershell -ArgumentList "-NoExit", "-Command", "Set-Location '$root'; & '$python' $($spec.Script)"
    }
}

Write-Host "6/6 Starting the dashboard (http://localhost:8501)..."
$existingDashboard = Get-NetTCPConnection -LocalPort 8501 -State Listen -ErrorAction SilentlyContinue
if ($existingDashboard) {
    Write-Host "   Dashboard is already running at http://localhost:8501 (skipped)."
} else {
    Start-Process powershell -ArgumentList "-NoExit", "-Command", "Set-Location '$root'; & '$python' -m streamlit run src\dashboard\app.py"
}
Wait-Until "Dashboard (http://localhost:8501)" {
    try {
        $resp = Invoke-WebRequest -Uri "http://localhost:8501/" -UseBasicParsing -TimeoutSec 3
        return ($resp.StatusCode -eq 200)
    } catch {
        return $false
    }
}

Write-Host ""
Write-Host "Done! All data and calculations are up to date at http://localhost:8501"
Write-Host "Monitor Spark streaming logs with: docker compose logs -f consumer-price"
