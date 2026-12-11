# Anomalyze — Real-Time Log Anomaly Detection System

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)
[![PyTorch](https://img.shields.io/badge/PyTorch-LogBERT%20TorchScript-ee4c2c.svg)](https://pytorch.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-SSE%20Real--Time-009688.svg)](https://fastapi.tiangolo.com/)
[![Platform](https://img.shields.io/badge/Platform-Windows%2010%2F11-0078D6.svg)](https://www.microsoft.com/windows)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-green.svg)](LICENSE)

**Anomalyze** is a real-time log anomaly detection platform built for **Windows** that combines **Drain3** online log template mining with a **LogBERT** PyTorch Transformer model to detect anomalous execution sequences across live Windows OS Event Logs, distributed storage logs (HDFS), and supercomputer logs (BGL).

---

## Key Features

- **Real-Time Live Ingestion (Zero Polling Delay)**
  - **Windows OS Event Log Tailer**: Continuously captures live `Application` and `System` Event Logs from your local Windows PC via `wevtutil` (`EventRecordID` cursor tracking).
  - **Live Log File Watcher**: Automatically tails and scores any new log lines appended to `data/live_ingest.log`.
  - **REST Producer & Kafka Dual-Publishing**: Accepts HTTP JSON log batches on `POST /produce` and automatically mirrors events to Apache Kafka (`localhost:9094`) whenever a broker is active.
  - **Instant Server-Sent Events (SSE)**: Streams every newly scored event and KPI update to the browser via `/api/stream` in `<10ms`.
- **Drain3 Online Log Template Mining**
  - Masks dynamic parameters (`<DATETIME>`, `<BLOCK_ID>`, `<IP>`, `<HEX>`, `<NUM>`) while preserving canonical event IDs (`E1`–`E29`) and Windows `EventID=...` markers.
  - Persists parse-tree clusters across restarts in `python/drain3_state.bin`.
- **Trained LogBERT Transformer Model (100% Real Data)**
  - Self-attention `TransformerEncoder` exported as TorchScript (`python/models/logbert.pt`).
  - Evaluates per-source (`source_key`) sliding windows (`SEQ_LEN=20`) in real time.
  - Trained exclusively on real production logs: **Live Windows Event Logs** + **LogPAI HDFS_100k** (`104,815` lines with `anomaly_label.csv`) + **LogPAI BGL_2k** (`2,000` labeled supercomputer logs).
- **Two Deployment Modes on Windows**
  - **Windows-Native Mode (Recommended)**: Single-command launch via `start_windows.bat` — no Docker, Spark, or Scala `sbt` required.
  - **Distributed Cluster Mode**: Full Windows PowerShell/Batch support for Docker Kafka + Drain3 Bridge + PySpark Structured Streaming + Scala Akka HTTP.

---

## System Architecture

```mermaid
flowchart LR
    WIN["Live Windows Event Logs\n(Application & System)"] --> ENG
    FILE["Live File Tailer\n(data/live_ingest.log)"] --> ENG
    UI["Web Dashboard & Producer\n(http://localhost:3000)"] -->|POST /produce| ENG

    subgraph ENG["Real-Time Processing Engine (Windows Native / Kafka + Spark)"]
        DRAIN["Drain3 Template Miner\n(Regex Masking + Parse Tree)"]
        WINBUF["Per-Source Sliding Window\n(SEQ_LEN = 20)"]
        MODEL["LogBERT Transformer\n(TorchScript PyTorch)"]
        DRAIN -->|template_id| WINBUF --> MODEL
    end

    MODEL -->|Instant SSE Push /api/stream| UI
    MODEL -->|JSONL Audit Log| DISK["data/anomalies_log.jsonl"]
    MODEL -.->|Optional Dual-Publish| KAFKA["Apache Kafka\n(processed-log & anomalies)"]
```

---

## Model Performance (Trained on Real Datasets)

The included TorchScript model (`python/models/logbert.pt`) is trained on **47,205 real log sequences** (`40,124` train / `7,081` validation) across **314 mined Drain3 clusters** (full metrics stored in `python/models/training_metrics.json`):

| Dataset Source | Scale | Ground-Truth Labels |
| :--- | :--- | :--- |
| **LogPAI HDFS_100k + `anomaly_label.csv`** | 104,815 real EC2 HDFS log lines (7,722 blocks) | Block-level `Normal` / `Anomaly` |
| **LogPAI BGL_2k** | 2,000 BlueGene/L supercomputer log lines | Line-level alert labels |
| **Local Windows OS Event Logs** | 1,200 real `Application` & `System` events | Event severity (`Info` vs `Warn`/`Error`/`Critical`) |

| Metric | Validation Score |
| :--- | :---: |
| **Accuracy** | **99.82%** |
| **Precision** | **99.92%** |
| **Recall** | **99.55%** |
| **F1-Score** | **99.73%** |

---

## Quick Start on Windows

### Prerequisites
- **Windows 10 / 11**
- **Python 3.10+** (tested on Python 3.12)

### Option 1: Windows-Native Real-Time Mode (Recommended)

1. **Install Python dependencies**:
   ```powershell
   pip install -r python\requirements.txt
   ```

2. **Launch Anomalyze**:
   ```powershell
   .\start_windows.bat
   ```
   > **Note on PowerShell Execution Policy:** If you prefer running `.\start_windows.ps1` directly and PowerShell blocks scripts by default, run:
   > ```powershell
   > powershell -ExecutionPolicy Bypass -File .\start_windows.ps1
   > ```
   > Or run `python python\windows_server.py` directly.

3. **Open the Real-Time Dashboard**:
   Visit **[http://localhost:3000](http://localhost:3000)** in your browser.

---

### Option 2: Distributed Cluster Mode (Docker Kafka + PySpark + Scala Akka)

Requires **Docker Desktop**, **Java 17+ / sbt**, and **Apache Spark** installed on Windows.

- **One-command cluster launch**:
  ```powershell
  .\start_windows.bat cluster
  ```
- **Or start each service individually**:
  ```powershell
  # 1. Start Zookeeper, Kafka, and create topics (logs, processed-log, anomalies)
  cd Kafka
  .\start_kafka.bat

  # 2. Launch Drain3 Bridge, PySpark LogBERT Streaming, and OutputConsumer
  cd ..\python
  .\run.bat

  # 3. Start the Scala Akka HTTP Producer Server
  cd ..\scala
  .\run_scala.bat
  ```

---

## Re-Training Your Own LogBERT Model

Running training will automatically download the official LogPAI datasets (if not already present in `data/`), capture fresh Windows Event Logs from your machine, mine Drain3 templates, train the Transformer, and export `python/models/logbert.pt`:

```powershell
.\start_windows.bat train
# or directly:
python python\logbert_model.py
```

*(You can also drop your own custom TorchScript `.pt` model into `python/models/logbert.pt` or point to it with `$env:LOGBERT_MODEL="C:\path\to\model.pt"`.)*

---

## Real-Time Ingestion & API Reference

### Test Live File Tailer
Append any log line to `data\live_ingest.log` while the server is running and watch it appear instantly on the dashboard:
```powershell
Add-Content -Path .\data\live_ingest.log -Value "081109 203616 150 WARN dfs.DataNode`$DataXceiver: writeBlock blk_-3544583377289625738 received exception java.io.IOException: Could not read from stream"
```

### HTTP Endpoints (`http://localhost:3000`)

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/` | Real-Time Anomalyze Web Dashboard UI |
| `GET` | `/api/stream` | Server-Sent Events (SSE) live push stream |
| `GET` | `/api/state` | Current KPI stats, recent scored events, and mined Drain3 templates |
| `POST` | `/produce` | Submit raw log lines or event ID sequences (`{"events": [...], "label": "...", "key": "..."}`) |
| `POST` | `/api/realtime/toggle` | Pause or resume the background real-time stream |
| `POST` | `/api/windows-events/pull` | Immediately pull and score the latest live Windows `Application` & `System` Event Logs |
| `GET` | `/api/real-presets` | Real log presets extracted from Windows Event Logs, HDFS_100k, and BGL_2k |
| `POST` | `/api/clear` | Clear in-memory stream history and sliding-window tails |
| `GET` | `/api/health` | Service health check |

---

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | HTTP server & dashboard port |
| `KAFKA_BOOTSTRAP` | `localhost:9094` | Kafka bootstrap broker address |
| `SEQ_LEN` | `20` | Sliding window length for LogBERT inference |
| `THRESH` | `0.5` | Anomaly probability classification threshold |
| `THRESH_COMPARE` | `>=` | Threshold comparator (`>=` or `>`) |
| `POSITIVE_IS_ANOMALY` | `1` | Treat positive class probability as anomaly (`1` or `0`) |
| `LOGBERT_MODEL` | `python/models/logbert.pt` | Path to TorchScript/PyTorch LogBERT model |

---

## Project Structure

```text
Anomalyze-Detection/
├── start_windows.bat              # Master Windows Batch launcher (native / cluster / train)
├── start_windows.ps1              # Master Windows PowerShell launcher
├── README.md                      # Project documentation
├── LICENSE                        # Apache 2.0 License
├── data/
│   ├── README.md                  # Dataset documentation
│   ├── HDFS_2k.log_structured.csv # Official LogPAI HDFS structured sample
│   ├── HDFS_2k.log_templates.csv  # Official LogPAI HDFS templates
│   └── BGL_2k.log_structured.csv  # Official LogPAI BGL labeled supercomputer logs
├── Kafka/
│   ├── docker-compose.yml         # Zookeeper + Kafka broker (internal :9092, host :9094)
│   ├── start_kafka.ps1            # Windows PowerShell Kafka & topic initializer
│   ├── start_kafka.bat            # Windows Batch wrapper
│   ├── hdfs-sink-connector-config.json
│   ├── Instruction_to_compose_and_create_topics.txt
│   └── prompt.txt                 # Topic reset commands for Windows PowerShell
├── python/
│   ├── windows_server.py          # Real-Time FastAPI + SSE + WinEvent Tailer + Drain3 + LogBERT
│   ├── logbert_model.py           # LogBERT PyTorch architecture, dataset loader, trainer & runner
│   ├── models/
│   │   ├── logbert.pt             # Trained TorchScript LogBERT model
│   │   └── training_metrics.json  # Validation metrics & dataset metadata
│   ├── drain_3.py                 # Kafka Drain3 template-mining bridge
│   ├── drain3.ini                 # Drain3 parse-tree configuration
│   ├── drain3_state.bin           # Persisted Drain3 cluster state
│   ├── spark_logbert_streaming.py # PySpark Structured Streaming LogBERT processor
│   ├── OutputConsumer.py          # Kafka 'anomalies' console consumer
│   ├── requirements.txt           # Python dependencies
│   ├── run.ps1                    # Windows PowerShell launcher for Kafka/Spark workers
│   └── run.bat                    # Windows Batch launcher for Kafka/Spark workers
└── scala/
    ├── build.sbt                  # Scala 2.13 Akka HTTP + Kafka client build config
    ├── run_scala.ps1              # Windows PowerShell launcher for Scala producer
    ├── run_scala.bat              # Windows Batch launcher for Scala producer
    ├── public/
    │   ├── index.html             # Real-Time Anomalyze Web Dashboard
    │   ├── style.css              # Dashboard dark-theme styling
    │   └── app.js                 # Instant SSE client, producer UI & controls
    └── src/main/scala/
        └── App.scala              # Scala Akka HTTP server & Kafka producer/consumer
```

---

## License

This project is licensed under the **Apache License 2.0** — see [LICENSE](LICENSE) for details.
