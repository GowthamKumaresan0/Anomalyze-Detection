# run.ps1 - Windows PowerShell launcher for Drain3 & PySpark LogBERT Streaming
$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ScriptDir

# ========= Environment Variables =========
$env:KAFKA_BOOTSTRAP = if ($env:KAFKA_BOOTSTRAP) { $env:KAFKA_BOOTSTRAP } else { "localhost:9094" }
$env:INPUT_TOPIC     = if ($env:INPUT_TOPIC) { $env:INPUT_TOPIC } else { "processed-log" }
$env:OUTPUT_TOPIC    = if ($env:OUTPUT_TOPIC) { $env:OUTPUT_TOPIC } else { "anomalies" }
$CheckpointPath      = Join-Path $ScriptDir "checkpoints\logbert_v2"
$CheckpointUri       = ([System.Uri]$CheckpointPath).AbsoluteUri
$env:CHECKPOINT      = if ($env:CHECKPOINT) { $env:CHECKPOINT } else { $CheckpointUri }
$env:SEQ_LEN         = if ($env:SEQ_LEN) { $env:SEQ_LEN } else { "20" }
$env:THRESH          = if ($env:THRESH) { $env:THRESH } else { "0.5" }
$env:LOGBERT_MODEL   = if ($env:LOGBERT_MODEL) { $env:LOGBERT_MODEL } else { (Join-Path $ScriptDir "models\logbert.pt") }

# Ensure LogBERT model is trained and available
if (-not (Test-Path $env:LOGBERT_MODEL)) {
    Write-Host "[Setup] Training initial LogBERT model..." -ForegroundColor Cyan
    python "$ScriptDir\logbert_model.py"
}

Write-Host "Starting Drain3 Bridge in a new PowerShell window..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "Set-Location '$ScriptDir'; python drain_3.py"

Write-Host "Starting Spark LogBERT Streaming in a new PowerShell window..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "Set-Location '$ScriptDir'; python spark_logbert_streaming.py"

Write-Host "Starting Anomaly OutputConsumer in a new PowerShell window..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "Set-Location '$ScriptDir'; python OutputConsumer.py"

Write-Host "All Python streaming workers launched!" -ForegroundColor Cyan
