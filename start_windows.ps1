# start_windows.ps1 — Master Windows Launcher for Anomalyze Detection Platform
param(
    [ValidateSet("native", "cluster", "train")]
    [string]$Mode = "native",
    [int]$Port = 3000
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectRoot

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "   Anomalyze — Real-Time Log Anomaly Detection (Windows)    " -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

$ModelPath = Join-Path $ProjectRoot "python\models\logbert.pt"

if ($Mode -eq "train" -or -not (Test-Path $ModelPath)) {
    Write-Host "[1/2] Training & exporting LogBERT TorchScript model + seeding Drain3 templates..." -ForegroundColor Yellow
    python "$ProjectRoot\python\logbert_model.py"
    if ($Mode -eq "train") {
        Write-Host "LogBERT training complete!" -ForegroundColor Green
        exit 0
    }
}

if ($Mode -eq "cluster") {
    Write-Host "[Cluster Mode] Starting Docker Kafka & Zookeeper..." -ForegroundColor Cyan
    & "$ProjectRoot\Kafka\start_kafka.ps1"
    Write-Host "[Cluster Mode] Starting Drain3 Bridge & PySpark LogBERT Streaming..." -ForegroundColor Cyan
    & "$ProjectRoot\python\run.ps1"
    Write-Host "[Cluster Mode] Starting Web Producer..." -ForegroundColor Cyan
    & "$ProjectRoot\scala\run_scala.ps1"
    exit 0
}

$env:PORT = "$Port"
Write-Host "[Windows Native Mode] Launching Anomalyze Pipeline & Dashboard at http://localhost:$Port ..." -ForegroundColor Green
python "$ProjectRoot\python\windows_server.py"
