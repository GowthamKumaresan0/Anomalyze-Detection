# drain_3.py
# Windows & Cross-Platform Drain3 Kafka Bridge
# pip install kafka-python-ng drain3

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import signal
import sys

from kafka import KafkaConsumer, KafkaProducer
from drain3 import TemplateMiner
from drain3.template_miner_config import TemplateMinerConfig
from drain3.masking import MaskingInstruction
from drain3.file_persistence import FilePersistence

BASE_DIR = Path(__file__).resolve().parent

# --- Config (with environment variable overrides) ---
BOOTSTRAP     = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
INPUT_TOPIC   = os.getenv("INPUT_TOPIC", "logs")
OUTPUT_TOPIC  = os.getenv("OUTPUT_TOPIC", "processed-log")
GROUP_ID      = os.getenv("DRAIN3_GROUP_ID", "drain3-bridge")
STATE_PATH    = os.getenv("DRAIN3_STATE_PATH", str(BASE_DIR / "drain3_state.bin"))
INI_PATH      = os.getenv("DRAIN3_INI_PATH", str(BASE_DIR / "drain3.ini"))
FLUSH_EVERY_N = int(os.getenv("FLUSH_EVERY_N", "1"))

# ---- Drain3 config with useful masking ----
cfg = TemplateMinerConfig()
if os.path.exists(INI_PATH):
    cfg.load(INI_PATH)

cfg.masking = [
    MaskingInstruction(r"\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}", "<DATETIME>"),
    MaskingInstruction(r"blk_-?\d+", "<BLOCK_ID>"),
    MaskingInstruction(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b", "<IP>"),
    MaskingInstruction(r"\b0x[0-9a-fA-F]+\b", "<HEX>"),
    MaskingInstruction(r"\b[0-9a-fA-F]{8,}\b", "<HEX>"),
    MaskingInstruction(r"(?<!E)\b\d+\b", "<NUM>"),  # numbers (preserving E-codes like E5, E22)
]
persistence = FilePersistence(STATE_PATH)
template_miner = TemplateMiner(persistence, cfg)

# --- Helpers ---
SPLIT_RE = re.compile(r"\s*[,;]\s*")
EVENT_CODE_LIST_RE = re.compile(r"^(?:E\d+[\s,;]+)+E\d+$", re.IGNORECASE)


def split_events(s: str):
    """
    Split multi-event strings on comma/semicolon (or whitespace if event codes),
    trim, drop empties, preserve order.
    Example: 'E91, E92, E91' -> ['E91', 'E92', 'E91']
    """
    if not s:
        return []
    s_strip = s.strip()
    if EVENT_CODE_LIST_RE.match(s_strip):
        return [p.strip().upper() for p in re.split(r"[,\s;]+", s_strip) if p.strip()]
    if "," in s_strip or ";" in s_strip:
        return [p.strip() for p in SPLIT_RE.split(s_strip) if p.strip()]
    return [s_strip]


def extract_events_list(raw_json: str):
    """Extract list of log events from incoming JSON payload or raw string."""
    try:
        payload = json.loads(raw_json)
    except Exception:
        text = (raw_json or "").strip()
        return split_events(text), None

    if isinstance(payload, dict):
        rl = payload.get("raw_log", {})
        label = payload.get("label")
        if isinstance(rl, dict):
            label = rl.get("label") or label
            ev = rl.get("events", [])
            if isinstance(ev, list) and ev:
                out = []
                for item in ev:
                    out.extend(split_events(str(item)))
                if out:
                    return out, label
        if isinstance(payload.get("events"), list):
            out = []
            for item in payload["events"]:
                out.extend(split_events(str(item)))
            if out:
                return out, label
        for key in ("text", "message"):
            t = (payload.get(key, "") or "").strip()
            if t:
                return split_events(t), label
    return split_events((raw_json or "").strip()), None


LOG_HEADER_RE = re.compile(
    r"^(?:\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}|\d{6}\s+\d{6})(?:\s+\d+)?\s+(?:INFO|WARN|WARNING|ERROR|DEBUG|FATAL)\s+[\w\.$]+:\s*"
)


def mine_template(msg_text: str):
    """Run Drain3 and normalize the result keys."""
    try:
        clean_text = LOG_HEADER_RE.sub("", (msg_text or "").strip()) or msg_text
        res = template_miner.add_log_message(clean_text) or {}
    except Exception as e:
        print(f"[Drain3] ERROR: {e}", file=sys.stderr)
        res = {}

    template = (res.get("template_mined") or res.get("template") or "") or ""
    cluster_raw = res.get("cluster_id", -1)
    try:
        template_id = int(cluster_raw)
    except Exception:
        template_id = -1
    return template, template_id


def main():
    # ---- Kafka consumer/producer ----
    # consumer_timeout_ms=1000 ensures Ctrl+C (SIGINT) works cleanly on Windows
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=1000,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda m: m.decode("utf-8"),
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k if isinstance(k, (bytes, bytearray)) else str(k).encode("utf-8"),
    )

    print(f"Starting Drain3 bridge on Windows: {INPUT_TOPIC} -> {OUTPUT_TOPIC} (broker={BOOTSTRAP})", file=sys.stderr)

    running = True

    def _graceful_shutdown(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _graceful_shutdown)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _graceful_shutdown)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, _graceful_shutdown)

    to_flush = 0
    while running:
        try:
            for message in consumer:
                if not running:
                    break

                raw_json = message.value
                src_key_str = message.key or "web"

                ts_iso = datetime.fromtimestamp(message.timestamp / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

                events, label = extract_events_list(raw_json)
                if not events:
                    continue

                for ev_text in events:
                    template, template_id = mine_template(ev_text)

                    feature_data = {
                        "raw_log": ev_text,
                        "original_json": raw_json,
                        "template": template,
                        "template_id": template_id,
                        "source_key": src_key_str,
                        "ts": ts_iso,
                        "label": label,
                    }

                    print("Drain3 ->", feature_data, file=sys.stderr)

                    try:
                        producer.send(OUTPUT_TOPIC, key=src_key_str, value=feature_data)
                        to_flush += 1
                        if to_flush >= FLUSH_EVERY_N:
                            producer.flush()
                            to_flush = 0
                    except Exception as e:
                        print(f"[Kafka] produce error: {e}", file=sys.stderr)
        except KeyboardInterrupt:
            running = False

    # Shutdown
    try:
        if to_flush:
            producer.flush()
        producer.close()
    except Exception:
        pass
    try:
        consumer.close()
    except Exception:
        pass
    print("Drain3 bridge stopped.", file=sys.stderr)


if __name__ == "__main__":
    main()
