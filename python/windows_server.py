"""
windows_server.py — Real-Time Windows-Native Server & Pipeline for Anomalyze.

Features:
1. Live Windows OS Event Log Tailer (`Application` & `System` channels via `wevtutil`):
   automatically captures new Windows OS events as they happen on this machine.
2. Live File Tailer (`data/live_ingest.log`): watches and ingests lines appended to
   `data/live_ingest.log` in real time.
3. Continuous Real-Time Stream Engine: streams real logs from Windows Event Logs,
   LogPAI HDFS_100k, and BGL_2k continuously (toggleable via UI).
4. Instant Server-Sent Events (`/api/stream` SSE): pushes every newly scored event
   and updated KPI metrics to connected browsers in <10ms.
"""

import asyncio
from collections import defaultdict, deque
import csv
from datetime import datetime
import json
import os
from pathlib import Path
import re
import socket
import threading
import time
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
import uvicorn

from logbert_model import (
    BLK_RE,
    DEFAULT_MODEL_PATH,
    DEFAULT_STATE_PATH,
    LogBERTRunner,
    create_drain3_miner,
    ensure_online_datasets,
    fetch_windows_event_logs,
    normalize_log_text,
    seed_drain3_templates,
)

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
PUBLIC_DIR = PROJECT_ROOT / "scala" / "public"
DATA_DIR = PROJECT_ROOT / "data"
ANOMALIES_JSONL = DATA_DIR / "anomalies_log.jsonl"
LIVE_INGEST_LOG = DATA_DIR / "live_ingest.log"

PORT = int(os.getenv("PORT", "3000"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
SEQ_LEN = int(os.getenv("SEQ_LEN", "20"))
THRESH = float(os.getenv("THRESH", "0.5"))
POSITIVE_IS_ANOMALY = os.getenv("POSITIVE_IS_ANOMALY", "1") not in ("0", "false", "False", "FALSE", "")
THRESH_COMPARE = os.getenv("THRESH_COMPARE", ">=")

app = FastAPI(
    title="Anomalyze Real-Time Windows LogBERT Pipeline",
    version="3.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ========= Pipeline State =========
_lock = threading.Lock()
if not DEFAULT_STATE_PATH.exists():
    seed_drain3_templates(DEFAULT_STATE_PATH)

template_miner = create_drain3_miner(DEFAULT_STATE_PATH)
logbert_runner = LogBERTRunner(str(DEFAULT_MODEL_PATH))

TAILS: Dict[str, List[int]] = {}
EVENT_HISTORY: deque = deque(maxlen=500)
TOTAL_EVENTS = 0
TOTAL_ANOMALIES = 0
LATEST_SCORE = 0.0
MAX_SCORE = 0.0
STATE_VERSION = 0

# Real-time background ingestion flags
REALTIME_AUTO_STREAM = True
WIN_EVENT_TAILER_ACTIVE = True
_LAST_WIN_RECORD_ID: Dict[str, int] = {"Application": 0, "System": 0}
_kafka_producer = None
_REAL_DATASET_SAMPLES: Optional[Dict[str, Any]] = None


def _load_real_dataset_samples() -> Dict[str, Any]:
    """Load real normal and anomalous traces directly from Windows Event Logs, HDFS_100k, and BGL_2k."""
    global _REAL_DATASET_SAMPLES
    if _REAL_DATASET_SAMPLES is not None:
        return _REAL_DATASET_SAMPLES

    paths = ensure_online_datasets()
    label_map: Dict[str, str] = {}
    with open(paths["anomaly_label.csv"], "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            label_map[row["BlockId"]] = row["Label"].strip()

    block_events: Dict[str, List[str]] = defaultdict(list)
    block_raw_lines: Dict[str, List[str]] = defaultdict(list)
    with open(paths["HDFS_100k.log_structured.csv"], "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            content = row.get("Content", "")
            m = BLK_RE.search(content)
            if not m:
                continue
            bid = m.group(1)
            if len(block_events[bid]) < 20:
                block_events[bid].append((row.get("EventId") or "").strip())
                raw_line = f"{row['Date']} {row['Time']} {row['Pid']} {row['Level']} {row['Component']}: {content}"
                block_raw_lines[bid].append(raw_line)

    normal_blocks = []
    anomaly_blocks = []
    for bid, evs in block_events.items():
        lbl = label_map.get(bid)
        if lbl == "Normal" and len(evs) >= 10 and len(normal_blocks) < 12:
            normal_blocks.append({
                "block_id": bid,
                "events": evs,
                "raw_logs": block_raw_lines[bid],
                "label": "Normal",
            })
        elif lbl == "Anomaly" and any(e in evs for e in ("E7", "E8", "E10", "E13", "E14", "E15", "E27")) and len(anomaly_blocks) < 12:
            anomaly_blocks.append({
                "block_id": bid,
                "events": evs,
                "raw_logs": block_raw_lines[bid],
                "label": "Anomaly",
            })

    bgl_anomaly_lines = []
    bgl_normal_lines = []
    with open(paths["BGL_2k.log_structured.csv"], "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            raw_line = f"{row['Date']} {row['Time']} {row['Level']} {row['Component']}: {row['Content']}"
            if (row.get("Label") or "-").strip() != "-":
                if len(bgl_anomaly_lines) < 20:
                    bgl_anomaly_lines.append(raw_line)
            else:
                if len(bgl_normal_lines) < 20:
                    bgl_normal_lines.append(raw_line)

    win_events = fetch_windows_event_logs("Application", max_events=120) + fetch_windows_event_logs("System", max_events=120)
    win_normal_lines = [w["raw_log"] for w in win_events if not w["is_anomaly"]]
    win_anom_lines = [w["raw_log"] for w in win_events if w["is_anomaly"]]

    norm0 = normal_blocks[0] if normal_blocks else {"block_id": "blk_-1608999687919862906", "events": ["E5", "E22", "E5"], "raw_logs": []}
    anom0 = anomaly_blocks[0] if anomaly_blocks else {"block_id": "blk_-3544583377289625738", "events": ["E22", "E5", "E5", "E7"], "raw_logs": []}

    # Build a rich list of single-event real stream items for continuous real-time streaming
    realtime_feed = []
    for w in win_events[:30]:
        realtime_feed.append({
            "events": [w["raw_log"]],
            "label": "Anomaly" if w["is_anomaly"] else "Normal",
            "key": w["source_key"],
        })
    for b in normal_blocks[:4]:
        for line in b["raw_logs"][:5]:
            realtime_feed.append({"events": [line], "label": "Normal", "key": b["block_id"]})
    for b in anomaly_blocks[:4]:
        for line in b["raw_logs"]:
            realtime_feed.append({"events": [line], "label": "Anomaly", "key": b["block_id"]})
    for line in bgl_anomaly_lines[:10]:
        realtime_feed.append({"events": [line], "label": "Anomaly", "key": "bgl-supercomputer"})

    _REAL_DATASET_SAMPLES = {
        "presets": {
            "normal_events": {
                "events": "\n".join(win_normal_lines[:6]) if win_normal_lines else ", ".join(norm0["events"][:13]),
                "label": "Normal",
                "key": "win-application",
            },
            "normal_raw": {
                "events": "\n".join(norm0["raw_logs"][:8]),
                "label": "Normal",
                "key": norm0["block_id"],
            },
            "anom_events": {
                "events": "\n".join(win_anom_lines[:5]) if win_anom_lines else ", ".join(anom0["events"]),
                "label": "Anomaly",
                "key": "win-system-alert",
            },
            "anom_raw": {
                "events": "\n".join((anom0["raw_logs"] + bgl_anomaly_lines[:3])[:6]),
                "label": "Anomaly",
                "key": anom0["block_id"],
            },
        },
        "realtime_feed": realtime_feed,
    }
    return _REAL_DATASET_SAMPLES


def _is_port_open(host: str, port: int, timeout: float = 0.4) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def get_kafka_producer():
    global _kafka_producer
    host, _, port_str = KAFKA_BOOTSTRAP.partition(":")
    port = int(port_str or 9094)
    if not _is_port_open(host, port):
        _kafka_producer = None
        return None
    if _kafka_producer is not None:
        return _kafka_producer
    try:
        from kafka import KafkaProducer
        _kafka_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: str(k).encode("utf-8"),
        )
        return _kafka_producer
    except Exception:
        return None


SPLIT_RE = re.compile(r"\s*[,;]\s*")
EVENT_CODE_LIST_RE = re.compile(r"^(?:E\d+[\s,;]+)+E\d+$", re.IGNORECASE)


def split_event_string(s: str) -> List[str]:
    if not s:
        return []
    s_strip = s.strip()
    if EVENT_CODE_LIST_RE.match(s_strip):
        return [p.strip().upper() for p in re.split(r"[,\s;]+", s_strip) if p.strip()]
    if re.match(r"^E\d+$", s_strip, re.IGNORECASE):
        return [s_strip.upper()]
    if "," in s_strip and not any(k in s_strip for k in ("INFO", "ERROR", "WARN", "DEBUG", "FATAL", "CRITICAL", "blk_", "[WinEvent:")):
        return [p.strip() for p in SPLIT_RE.split(s_strip) if p.strip()]
    return [s_strip]


def _shift_token_id(tid: Optional[int]) -> int:
    if tid is None:
        return 0
    try:
        v = int(tid)
    except Exception:
        return 0
    return (v + 1) if v >= 0 else 0


def _flag_anomaly(prob: float):
    anomaly_prob = prob if POSITIVE_IS_ANOMALY else (1.0 - prob)
    if THRESH_COMPARE == ">":
        return anomaly_prob > THRESH, anomaly_prob
    return anomaly_prob >= THRESH, anomaly_prob


def process_events_through_pipeline(
    raw_events: List[str],
    source_key: str = "web",
    label: str = "Normal",
) -> List[Dict[str, Any]]:
    """Run raw log events through Drain3 template mining + LogBERT sliding-window scoring."""
    global TOTAL_EVENTS, TOTAL_ANOMALIES, LATEST_SCORE, MAX_SCORE, STATE_VERSION

    expanded: List[str] = []
    for item in raw_events:
        expanded.extend(split_event_string(str(item)))
    if not expanded:
        return []

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    results: List[Dict[str, Any]] = []

    with _lock:
        mined_records = []
        for ev_text in expanded:
            clean_text = normalize_log_text(ev_text) or ev_text
            res = template_miner.add_log_message(clean_text) or {}
            template = (res.get("template_mined") or res.get("template") or clean_text)
            cid = int(res.get("cluster_id", -1))
            tok_id = _shift_token_id(cid)
            mined_records.append({
                "raw_log": ev_text,
                "template": template,
                "template_id": cid,
                "token_id": tok_id,
                "timestamp": now_str,
                "source_key": source_key,
                "label": label,
            })

        prefix = list(TAILS.get(source_key, []))
        seqs: List[List[int]] = []
        for rec in mined_records:
            prefix.append(rec["token_id"])
            if len(prefix) < SEQ_LEN:
                window = [0] * (SEQ_LEN - len(prefix)) + prefix
            else:
                window = prefix[-SEQ_LEN:]
            seqs.append(window)

        TAILS[source_key] = prefix[-(SEQ_LEN - 1):] if SEQ_LEN > 1 else []
        scores = logbert_runner.score(seqs, pad_id=0)

        DATA_DIR.mkdir(parents=True, exist_ok=True)
        with open(ANOMALIES_JSONL, "a", encoding="utf-8") as log_f:
            for rec, raw_score, win in zip(mined_records, scores, seqs):
                is_anom, anom_prob = _flag_anomaly(float(raw_score))
                TOTAL_EVENTS += 1
                if is_anom:
                    TOTAL_ANOMALIES += 1
                LATEST_SCORE = anom_prob
                if anom_prob > MAX_SCORE:
                    MAX_SCORE = anom_prob

                out_item = {
                    "timestamp": rec["timestamp"],
                    "source_key": rec["source_key"],
                    "raw_log": rec["raw_log"],
                    "template": rec["template"],
                    "template_id": rec["template_id"],
                    "token_id": rec["token_id"],
                    "label": rec["label"],
                    "score": round(float(raw_score), 6),
                    "anomaly_prob": round(float(anom_prob), 6),
                    "threshold": THRESH,
                    "is_anomaly": bool(is_anom),
                    "seq_len": SEQ_LEN,
                    "window_tail": [t for t in win if t != 0][-6:],
                }
                results.append(out_item)
                EVENT_HISTORY.appendleft(out_item)
                log_f.write(json.dumps(out_item) + "\n")

        STATE_VERSION += 1

    kp = get_kafka_producer()
    if kp is not None:
        try:
            for item in results:
                kp.send("processed-log", key=source_key, value=item)
                kp.send("anomalies", key=source_key, value=item)
            kp.flush(timeout=1.0)
        except Exception:
            pass

    return results


def _build_state_snapshot() -> Dict[str, Any]:
    with _lock:
        clusters = []
        for c in sorted(template_miner.drain.clusters, key=lambda x: x.cluster_id):
            clusters.append({
                "cluster_id": c.cluster_id,
                "token_id": c.cluster_id + 1,
                "template": c.get_template(),
                "size": c.size,
            })

        kafka_live = get_kafka_producer() is not None
        stream_state = "LIVE STREAMING" if REALTIME_AUTO_STREAM else "PAUSED (WinEvent Tailer Active)"
        broker_mode = (
            f"Kafka + Real-Time WinEvent ({stream_state})"
            if kafka_live
            else f"Real-Time WinEvent + LogPAI Stream ({stream_state})"
        )

        return {
            "version": STATE_VERSION,
            "realtime_active": REALTIME_AUTO_STREAM,
            "stats": {
                "total_events": TOTAL_EVENTS,
                "total_anomalies": TOTAL_ANOMALIES,
                "total_templates": len(clusters),
                "active_sources": len(TAILS),
                "latest_score": round(LATEST_SCORE, 4),
                "max_score": round(MAX_SCORE, 4),
                "seq_len": SEQ_LEN,
                "threshold": THRESH,
                "broker_mode": broker_mode,
                "realtime_active": REALTIME_AUTO_STREAM,
            },
            "events": list(EVENT_HISTORY)[:100],
            "templates": clusters,
        }


# ========= Real-Time Background Collectors =========
def _realtime_collector_loop():
    """
    Background daemon thread that:
    1. Polls Windows OS Event Logs (`Application` & `System`) for any newly created
       events (`EventRecordID > last_id`) and ingests them immediately.
    2. Watches `data/live_ingest.log` for any newly appended lines.
    3. When `REALTIME_AUTO_STREAM` is enabled, streams real log events from the
       Windows Event Log & LogPAI HDFS/BGL feed every 1.8 seconds.
    """
    # Initialize Windows Event Log cursors to current latest EventRecordID
    for ch in ("Application", "System"):
        latest = fetch_windows_event_logs(ch, max_events=1, min_record_id=0)
        if latest:
            _LAST_WIN_RECORD_ID[ch] = latest[0]["record_id"]

    # Initialize file tailer offset
    LIVE_INGEST_LOG.parent.mkdir(parents=True, exist_ok=True)
    if not LIVE_INGEST_LOG.exists():
        LIVE_INGEST_LOG.write_text("", encoding="utf-8")
    file_offset = LIVE_INGEST_LOG.stat().st_size

    samples = _load_real_dataset_samples()
    feed = samples.get("realtime_feed", [])
    feed_idx = 0

    while True:
        time.sleep(1.8)
        try:
            # 1. Check live Windows Event Logs (Application & System) for brand-new OS events
            if WIN_EVENT_TAILER_ACTIVE:
                for ch in ("Application", "System"):
                    last_id = _LAST_WIN_RECORD_ID.get(ch, 0)
                    new_win_events = fetch_windows_event_logs(ch, max_events=15, min_record_id=last_id)
                    for wev in new_win_events:
                        if wev["record_id"] > _LAST_WIN_RECORD_ID[ch]:
                            _LAST_WIN_RECORD_ID[ch] = wev["record_id"]
                        process_events_through_pipeline(
                            [wev["raw_log"]],
                            source_key=wev["source_key"],
                            label="Anomaly" if wev["is_anomaly"] else "Normal",
                        )

            # 2. Check `data/live_ingest.log` for newly appended lines
            if LIVE_INGEST_LOG.exists():
                cur_size = LIVE_INGEST_LOG.stat().st_size
                if cur_size > file_offset:
                    with open(LIVE_INGEST_LOG, "r", encoding="utf-8", errors="replace") as lf:
                        lf.seek(file_offset)
                        new_lines = [line.strip() for line in lf.read().splitlines() if line.strip()]
                        file_offset = lf.tell()
                    if new_lines:
                        process_events_through_pipeline(new_lines, source_key="live-log-file", label="LiveFile")

            # 3. Continuous Real-Time Stream (replays real Windows OS + HDFS_100k + BGL_2k logs)
            if REALTIME_AUTO_STREAM and feed:
                item = feed[feed_idx % len(feed)]
                feed_idx += 1
                process_events_through_pipeline(
                    item["events"],
                    source_key=item["key"],
                    label=item["label"],
                )
        except Exception:
            pass


@app.on_event("startup")
async def on_startup_event():
    _seed_initial_demo_events()
    t = threading.Thread(target=_realtime_collector_loop, daemon=True)
    t.start()


@app.post("/produce")
async def produce_endpoint(request: Request):
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body")

    level = body.get("level") or "INFO"
    label = (body.get("label") or "").strip() or ("Error" if str(level).upper() == "ERROR" else "Normal")
    key = (body.get("key") or "web").strip() or "web"

    raw_events = body.get("events")
    if isinstance(raw_events, list) and raw_events:
        events = [str(x).strip() for x in raw_events if str(x).strip()]
    elif isinstance(raw_events, str) and raw_events.strip():
        events = split_event_string(raw_events)
    elif body.get("text"):
        events = split_event_string(str(body["text"]))
    else:
        events = ["E5"]

    now_iso = datetime.now().isoformat()
    results = process_events_through_pipeline(events, source_key=key, label=label)
    last_res = results[-1] if results else {}
    any_anom = any(r["is_anomaly"] for r in results)
    max_batch_score = max((r["anomaly_prob"] for r in results), default=0.0)

    sent_entry = {
        "timestamp": now_iso,
        "raw_log": {
            "events": events,
            "label": label,
            "template": last_res.get("template", ""),
            "template_id": last_res.get("template_id", -1),
            "timestamp": now_iso,
        },
        "template": last_res.get("template", ""),
        "score": round(max_batch_score, 4),
        "is_anomaly": any_anom,
        "seq_len": len(events),
    }

    return {
        "ok": True,
        "sent": sent_entry,
        "processed_count": len(results),
        "anomalies_in_batch": sum(1 for r in results if r["is_anomaly"]),
        "max_anomaly_prob": round(max_batch_score, 4),
        "results": results,
    }


@app.post("/api/realtime/toggle")
async def toggle_realtime_stream():
    global REALTIME_AUTO_STREAM, STATE_VERSION
    with _lock:
        REALTIME_AUTO_STREAM = not REALTIME_AUTO_STREAM
        STATE_VERSION += 1
    return {"ok": True, "realtime_active": REALTIME_AUTO_STREAM}


@app.post("/api/windows-events/pull")
async def pull_live_windows_events():
    """Immediately fetch the latest real Windows OS Event Logs (Application & System) and score them."""
    pulled = fetch_windows_event_logs("Application", max_events=8) + fetch_windows_event_logs("System", max_events=8)
    processed = []
    for wev in reversed(pulled):
        res = process_events_through_pipeline(
            [wev["raw_log"]],
            source_key=wev["source_key"],
            label="Anomaly" if wev["is_anomaly"] else "Normal",
        )
        processed.extend(res)
    return {"ok": True, "pulled_count": len(processed)}


@app.get("/api/stream")
async def sse_realtime_stream(request: Request):
    """Server-Sent Events (SSE) endpoint pushing real-time updates to the browser."""
    async def event_generator():
        last_seen_version = -1
        while True:
            if await request.is_disconnected():
                break
            if STATE_VERSION != last_seen_version:
                last_seen_version = STATE_VERSION
                snapshot = _build_state_snapshot()
                yield f"data: {json.dumps(snapshot)}\n\n"
            await asyncio.sleep(0.15)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/real-presets")
async def get_real_presets():
    return _load_real_dataset_samples()


@app.get("/api/state")
async def get_dashboard_state():
    return _build_state_snapshot()


@app.post("/api/clear")
async def clear_stream_history():
    global TOTAL_EVENTS, TOTAL_ANOMALIES, LATEST_SCORE, MAX_SCORE, STATE_VERSION
    with _lock:
        EVENT_HISTORY.clear()
        TAILS.clear()
        TOTAL_EVENTS = 0
        TOTAL_ANOMALIES = 0
        LATEST_SCORE = 0.0
        MAX_SCORE = 0.0
        STATE_VERSION += 1
        if ANOMALIES_JSONL.exists():
            try:
                ANOMALIES_JSONL.unlink()
            except OSError:
                pass
    return {"ok": True}


@app.get("/api/health")
async def health_check():
    return {
        "status": "ok",
        "platform": "Windows",
        "realtime_active": REALTIME_AUTO_STREAM,
        "model_loaded": True,
        "templates_count": len(template_miner.drain.clusters),
    }


# ========= Static Frontend Routes =========
@app.get("/")
async def serve_index():
    return FileResponse(PUBLIC_DIR / "index.html")


@app.get("/style.css")
async def serve_css():
    return FileResponse(PUBLIC_DIR / "style.css", media_type="text/css")


@app.get("/app.js")
async def serve_js():
    return FileResponse(PUBLIC_DIR / "app.js", media_type="application/javascript")


def _seed_initial_demo_events():
    """Populate initial stream with real Windows OS Event Logs and real LogPAI HDFS/BGL traces."""
    if EVENT_HISTORY:
        return
    # 1. Pull real Windows OS Event Logs from this machine first
    win_evs = fetch_windows_event_logs("Application", max_events=5) + fetch_windows_event_logs("System", max_events=5)
    for wev in reversed(win_evs):
        process_events_through_pipeline(
            [wev["raw_log"]],
            source_key=wev["source_key"],
            label="Anomaly" if wev["is_anomaly"] else "Normal",
        )

    # 2. Also include a real HDFS block trace from HDFS_100k
    samples = _load_real_dataset_samples()
    presets = samples["presets"]
    norm_raw_lines = [l for l in presets["normal_raw"]["events"].splitlines() if l.strip()]
    if norm_raw_lines:
        process_events_through_pipeline(
            norm_raw_lines[:4],
            source_key=presets["normal_raw"]["key"],
            label="Normal",
        )


if __name__ == "__main__":
    _seed_initial_demo_events()
    print(f"\n============================================================")
    print(f" Anomalyze Real-Time Windows Server at http://localhost:{PORT}/")
    print(f" Live Windows Event Log Tailer : ACTIVE (Application & System)")
    print(f" Live Log File Watcher         : {LIVE_INGEST_LOG}")
    print(f" Drain3 Templates Loaded       : {len(template_miner.drain.clusters)}")
    print(f" LogBERT Model                 : {DEFAULT_MODEL_PATH}")
    print(f"============================================================\n")
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
