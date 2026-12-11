# Anomalyze Datasets & Real-Time Log Storage

This directory stores the real benchmark datasets and real-time log ingestion files used by **Anomalyze**.

## Included & Auto-Downloaded Datasets (100% Real Data)

- `HDFS_2k.log_structured.csv` & `HDFS_2k.log_templates.csv`: Official LogPAI HDFS structured logs and event templates.
- `BGL_2k.log_structured.csv`: 2,000 real BlueGene/L supercomputer logs with per-line ground-truth anomaly labels.
- `HDFS_100k.log_structured.csv` & `anomaly_label.csv` *(auto-downloaded on training by `python/logbert_model.py`, gitignored due to size)*: 104,815 real Amazon EC2 HDFS log lines and 575,061 ground-truth block labels from LogPAI.

## Real-Time Runtime Files (Gitignored)

- `live_ingest.log`: Live file watched in real time by `python/windows_server.py`. Any log lines appended to this file are immediately parsed by Drain3, scored by LogBERT, and pushed to the dashboard via SSE.
- `anomalies_log.jsonl`: Append-only JSONL audit log of every event processed and scored by the pipeline.

## Quick Start on Windows

From the project root:

```powershell
.\start_windows.bat
```

To re-download missing datasets and re-train `python/models/logbert.pt`:

```powershell
.\start_windows.bat train
```
