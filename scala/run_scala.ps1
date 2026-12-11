# run_scala.ps1 - Windows PowerShell launcher for Scala Akka HTTP Kafka Producer
$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ScriptDir

if (-not (Get-Command sbt -ErrorAction SilentlyContinue)) {
    Write-Host "sbt is not installed or not in PATH. Falling back to the Windows-Native Server (python/windows_server.py)..." -ForegroundColor Yellow
    python "$ScriptDir\..\python\windows_server.py"
    exit 0
}

Write-Host "Starting Scala Akka HTTP Producer on http://localhost:3000 ..." -ForegroundColor Green
sbt run
