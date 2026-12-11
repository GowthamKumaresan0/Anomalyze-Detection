# start_kafka.ps1 - Windows PowerShell script to start Kafka & Zookeeper and create topics
$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ScriptDir

Write-Host "Starting Kafka and Zookeeper with docker compose..." -ForegroundColor Cyan
docker compose up -d

Write-Host "Waiting for Kafka to be ready..." -ForegroundColor Yellow
while ($true) {
    docker exec kafka kafka-broker-api-versions.sh --bootstrap-server localhost:9092 *> $null
    if ($LASTEXITCODE -eq 0) {
        break
    }
    Write-Host "Kafka not ready yet. Waiting 5 seconds..."
    Start-Sleep -Seconds 5
}

Write-Host "Kafka is ready!" -ForegroundColor Green
Write-Host "Creating topics (logs, processed-log, anomalies)..." -ForegroundColor Cyan

$existingTopics = docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

foreach ($topic in @("logs", "processed-log", "anomalies")) {
    if ($existingTopics -notcontains $topic) {
        docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $topic --partitions 1 --replication-factor 1
        Write-Host "Created topic: $topic" -ForegroundColor Green
    } else {
        Write-Host "Topic already exists: $topic" -ForegroundColor Gray
    }
}

Write-Host "All Kafka topics are ready!" -ForegroundColor Green
