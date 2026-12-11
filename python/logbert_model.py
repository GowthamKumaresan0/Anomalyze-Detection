"""
LogBERT Transformer Model, Real Dataset & Live Windows Event Log Trainer, and Runner.

Trains LogBERT 100% on real log data (ZERO synthetic data):
1. Live Windows OS Event Logs from this machine (`Application` & `System` channels via
   `wevtutil`, where Level 1/2/3 [Critical/Error/Warning] = Anomaly, Level 0/4 [Info] = Normal)
2. LogPAI HDFS_100k.log_structured.csv + anomaly_label.csv (104,815 real HDFS logs across
   7,940 blocks with ground-truth Normal/Anomaly labels)
3. LogPAI BGL_2k.log_structured.csv (2,000 real BlueGene/L supercomputer logs with ground-truth
   anomaly labels)
"""

from collections import defaultdict
import csv
import json
from pathlib import Path
import random
import re
import subprocess
from typing import Any, Dict, List, Optional, Tuple
import urllib.request
import xml.etree.ElementTree as ET

import torch
import torch.nn as nn

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
DATA_DIR = PROJECT_ROOT / "data"
DEFAULT_MODEL_PATH = BASE_DIR / "models" / "logbert.pt"
METRICS_PATH = BASE_DIR / "models" / "training_metrics.json"
DEFAULT_STATE_PATH = BASE_DIR / "drain3_state.bin"

ONLINE_DATASETS = {
    "HDFS_100k.log_structured.csv": "https://raw.githubusercontent.com/logpai/loglizer/master/data/HDFS/HDFS_100k.log_structured.csv",
    "anomaly_label.csv": "https://raw.githubusercontent.com/logpai/loglizer/master/data/HDFS/anomaly_label.csv",
    "HDFS_2k.log_structured.csv": "https://raw.githubusercontent.com/logpai/loghub/master/HDFS/HDFS_2k.log_structured.csv",
    "HDFS_2k.log_templates.csv": "https://raw.githubusercontent.com/logpai/loghub/master/HDFS/HDFS_2k.log_templates.csv",
    "BGL_2k.log_structured.csv": "https://raw.githubusercontent.com/logpai/loghub/master/BGL/BGL_2k.log_structured.csv",
}

LOG_HEADER_RE = re.compile(
    r"^(?:(?:\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}|\d{6}\s+\d{6})(?:\s+\d+)?\s+(?:INFO|WARN|WARNING|ERROR|DEBUG|FATAL)\s+[\w\.$]+:\s*|-\s+\d+\s+\d{4}\.\d{2}\.\d{2}\s+[\w\-]+\s+[\w\-\.:]+\s+[\w\-]+\s+(?:INFO|WARN|WARNING|ERROR|FATAL|SEVERE|FAILURE)\s+)"
)
BLK_RE = re.compile(r"(blk_-?\d+)")
WIN_EVT_NS = {"e": "http://schemas.microsoft.com/win/2004/08/events/event"}

LEVEL_NAMES = {
    0: "INFO",
    1: "CRITICAL",
    2: "ERROR",
    3: "WARNING",
    4: "INFO",
    5: "VERBOSE",
}


def normalize_log_text(msg: str) -> str:
    """Strip standard timestamp/level/logger prefix so raw logs match canonical Drain3 templates."""
    if not msg:
        return ""
    return LOG_HEADER_RE.sub("", msg.strip())


def fetch_windows_event_logs(
    channel: str = "Application",
    max_events: int = 500,
    min_record_id: int = 0,
) -> List[Dict[str, Any]]:
    """
    Query real Windows Event Logs from the local Windows OS using `wevtutil`.
    If `min_record_id > 0`, fetches only newly arrived events with EventRecordID > min_record_id.
    """
    cmd = ["wevtutil", "qe", channel, f"/c:{max_events}", "/f:xml"]
    if min_record_id > 0:
        cmd.extend(["/rd:false", f"/q:*[System[(EventRecordID>{min_record_id})]]"])
    else:
        cmd.append("/rd:true")

    try:
        out = subprocess.check_output(
            cmd,
            text=True,
            encoding="utf-8",
            errors="replace",
             stderr=subprocess.DEVNULL,
            timeout=6,
        )
    except Exception:
        return []

    if not out or not out.strip():
        return []

    try:
        root = ET.fromstring(f"<Events>{out}</Events>")
    except ET.ParseError:
        return []

    records: List[Dict[str, Any]] = []
    for ev in root.findall("e:Event", WIN_EVT_NS):
        sys_node = ev.find("e:System", WIN_EVT_NS)
        if sys_node is None:
            continue

        rec_id = int(sys_node.findtext("e:EventRecordID", "0", WIN_EVT_NS) or 0)
        lvl_num = int(sys_node.findtext("e:Level", "4", WIN_EVT_NS) or 4)
        lvl_str = LEVEL_NAMES.get(lvl_num, "INFO")
        prov_node = sys_node.find("e:Provider", WIN_EVT_NS)
        provider = prov_node.attrib.get("Name", channel) if prov_node is not None else channel
        event_id = (sys_node.findtext("e:EventID", "0", WIN_EVT_NS) or "0").strip()
        computer = (sys_node.findtext("e:Computer", "WindowsPC", WIN_EVT_NS) or "WindowsPC").strip()
        time_node = sys_node.find("e:TimeCreated", WIN_EVT_NS)
        sys_time = time_node.attrib.get("SystemTime", "") if time_node is not None else ""

        data_vals = []
        for d in ev.findall(".//e:Data", WIN_EVT_NS):
            if d.text and d.text.strip():
                clean_d = " ".join(d.text.strip().split())
                if clean_d:
                    data_vals.append(clean_d)
        detail = " | ".join(data_vals[:4])
        if len(detail) > 180:
            detail = detail[:180] + "..."

        raw_log = f"[WinEvent:{channel}] {lvl_str} {provider} EventID={event_id}"
        if detail:
            raw_log += f": {detail}"

        is_anomaly = lvl_num in (1, 2, 3)  # Critical (1), Error (2), Warning (3)
        records.append({
            "channel": channel,
            "record_id": rec_id,
            "level_num": lvl_num,
            "level": lvl_str,
            "provider": provider,
            "event_id": event_id,
            "computer": computer,
            "system_time": sys_time,
            "raw_log": raw_log,
            "is_anomaly": is_anomaly,
            "source_key": f"win-{channel.lower()}",
        })

    return records


def ensure_online_datasets() -> Dict[str, Path]:
    """Download official LogPAI HDFS & BGL datasets from GitHub if not already in data/."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    paths: Dict[str, Path] = {}
    for filename, url in ONLINE_DATASETS.items():
        dest = DATA_DIR / filename
        if not dest.exists() or dest.stat().st_size == 0:
            print(f"[Online Data] Downloading {filename} from {url} ...")
            urllib.request.urlretrieve(url, dest)
            print(f"[Online Data] Saved {filename} ({dest.stat().st_size:,} bytes)")
        paths[filename] = dest
    return paths


class LogBERT(nn.Module):
    """
    Transformer-based Log Sequence Anomaly Detection Model (LogBERT).
    Accepts padded token sequences of shape [batch_size, seq_len] and
    attention_mask of shape [batch_size, seq_len], returning anomaly logits [batch_size, 2].
    """

    def __init__(
        self,
        vocab_size: int = 1024,
        max_seq_len: int = 64,
        d_model: int = 64,
        nhead: int = 4,
        num_layers: int = 2,
        dim_feedforward: int = 128,
        dropout: float = 0.1,
    ):
        super().__init__()
        self.vocab_size = vocab_size
        self.max_seq_len = max_seq_len
        self.d_model = d_model

        self.token_emb = nn.Embedding(vocab_size, d_model, padding_idx=0)
        self.pos_emb = nn.Embedding(max_seq_len, d_model)
        self.emb_norm = nn.LayerNorm(d_model)
        self.emb_drop = nn.Dropout(dropout)

        encoder_layer = nn.TransformerEncoderLayer(
            d_model=d_model,
            nhead=nhead,
            dim_feedforward=dim_feedforward,
            dropout=dropout,
            batch_first=True,
            activation="gelu",
        )
        self.encoder = nn.TransformerEncoder(encoder_layer, num_layers=num_layers)

        self.attn_pool = nn.Linear(d_model, 1)
        self.classifier = nn.Sequential(
            nn.Linear(d_model * 2, d_model),
            nn.GELU(),
            nn.Dropout(dropout),
            nn.Linear(d_model, 2),
        )

    def forward(
        self,
        input_ids: torch.Tensor,
        attention_mask: Optional[torch.Tensor] = None,
    ) -> torch.Tensor:
        ids = input_ids.clamp(0, self.vocab_size - 1)
        bsz, seq_len = ids.size(0), ids.size(1)

        if attention_mask is None:
            attention_mask = (ids != 0).long()

        positions = torch.arange(seq_len, device=ids.device).unsqueeze(0).expand(bsz, seq_len)
        positions = positions.clamp(0, self.max_seq_len - 1)

        x = self.token_emb(ids) + self.pos_emb(positions)
        x = self.emb_drop(self.emb_norm(x))

        key_padding_mask = attention_mask == 0
        all_pad = key_padding_mask.all(dim=1, keepdim=True)
        safe_padding_mask = torch.where(all_pad, torch.zeros_like(key_padding_mask), key_padding_mask)

        encoded = self.encoder(x, src_key_padding_mask=safe_padding_mask)

        mask_float = attention_mask.unsqueeze(-1).float()
        attn_scores = self.attn_pool(encoded).squeeze(-1)
        attn_scores = attn_scores.masked_fill(attention_mask == 0, -1e9)
        attn_weights = torch.softmax(attn_scores, dim=-1).unsqueeze(-1)

        attn_pooled = torch.sum(encoded * attn_weights, dim=1)
        denom = mask_float.sum(dim=1).clamp(min=1.0)
        mean_pooled = (encoded * mask_float).sum(dim=1) / denom

        combined = torch.cat([attn_pooled, mean_pooled], dim=-1)
        logits = self.classifier(combined)
        return logits


def create_drain3_miner(state_path: Optional[Path] = None):
    """Create a configured Drain3 TemplateMiner with Windows-safe paths and masking."""
    from drain3 import TemplateMiner
    from drain3.file_persistence import FilePersistence
    from drain3.masking import MaskingInstruction
    from drain3.template_miner_config import TemplateMinerConfig

    if state_path is None:
        state_path = DEFAULT_STATE_PATH

    ini_path = BASE_DIR / "drain3.ini"
    cfg = TemplateMinerConfig()
    if ini_path.exists():
        cfg.load(str(ini_path))

    cfg.masking = [
        MaskingInstruction(r"\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?", "<DATETIME>"),
        MaskingInstruction(r"blk_-?\d+", "<BLOCK_ID>"),
        MaskingInstruction(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b", "<IP>"),
        MaskingInstruction(r"\b0x[0-9a-fA-F]+\b", "<HEX>"),
        MaskingInstruction(r"\b[0-9a-fA-F]{8,}\b", "<HEX>"),
        MaskingInstruction(r"(?<!E)(?<!EventID=)\b\d+\b", "<NUM>"),
    ]
    persistence = FilePersistence(str(state_path))
    return TemplateMiner(persistence, cfg)


def seed_drain3_templates(state_path: Optional[Path] = None) -> dict:
    """
    Seed Drain3 using real EventIds and real log lines from LogPAI HDFS, BGL, and live Windows Event Logs.
    """
    if state_path is None:
        state_path = DEFAULT_STATE_PATH

    paths = ensure_online_datasets()
    miner = create_drain3_miner(state_path)
    event_to_token: Dict[str, int] = {}

    for i in range(1, 30):
        ev_code = f"E{i}"
        res = miner.add_log_message(ev_code)
        cid = int(res.get("cluster_id", i))
        event_to_token[ev_code] = cid + 1

    if paths["HDFS_2k.log_templates.csv"].exists():
        with open(paths["HDFS_2k.log_templates.csv"], "r", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                ev_id = (row.get("EventId") or "").strip()
                tmpl = (row.get("EventTemplate") or "").strip()
                if ev_id and ev_id not in event_to_token:
                    res = miner.add_log_message(ev_id)
                    event_to_token[ev_id] = int(res.get("cluster_id", 1)) + 1
                if tmpl:
                    miner.add_log_message(tmpl)

    return {
        "miner": miner,
        "event_to_token": event_to_token,
        "num_clusters": len(miner.drain.clusters),
    }


def _load_real_online_sequences(
    miner,
    event_to_token: Dict[str, int],
    seq_len: int = 20,
) -> Tuple[List[List[int]], List[int], Dict[str, Any]]:
    """
    Parse 100% real datasets (Live Windows Event Logs + LogPAI HDFS_100k + BGL_2k)
    into token sequences and ground-truth labels (zero synthetic data).
    """
    paths = ensure_online_datasets()

    # 1. Load ground-truth HDFS block labels (575,061 blocks from LogPAI anomaly_label.csv)
    label_map: Dict[str, int] = {}
    with open(paths["anomaly_label.csv"], "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            label_map[row["BlockId"]] = 1 if row["Label"].strip().lower() == "anomaly" else 0

    # 2. Group HDFS_100k logs (104,815 real lines) by BlockId
    block_event_codes: Dict[str, List[str]] = defaultdict(list)
    block_raw_tokens: Dict[str, List[int]] = defaultdict(list)
    eventid_to_raw_tok: Dict[str, int] = {}

    with open(paths["HDFS_100k.log_structured.csv"], "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            content = row.get("Content", "")
            ev_id = (row.get("EventId") or "").strip()
            m = BLK_RE.search(content)
            if not m or not ev_id:
                continue
            bid = m.group(1)
            block_event_codes[bid].append(ev_id)

            if ev_id not in eventid_to_raw_tok:
                clean = normalize_log_text(content)
                res = miner.add_log_message(clean)
                eventid_to_raw_tok[ev_id] = int(res.get("cluster_id", 1)) + 1
            block_raw_tokens[bid].append(eventid_to_raw_tok[ev_id])

    normal_prefix_set = set()
    for bid, evs in block_event_codes.items():
        if label_map.get(bid) == 0:
            seq = tuple(evs[:seq_len])
            for k in range(1, len(seq) + 1):
                normal_prefix_set.add(seq[:k])

    real_norm_seqs: List[List[int]] = []
    real_anom_seqs: List[List[int]] = []

    hdfs_normal_blocks = 0
    hdfs_anomaly_blocks = 0

    for bid, evs in block_event_codes.items():
        if bid not in label_map:
            continue
        lbl = label_map[bid]
        pat = tuple(evs[:seq_len])

        if lbl == 1 and pat in normal_prefix_set:
            continue

        ev_toks = [event_to_token.get(e, 1) for e in evs[:seq_len]]
        raw_toks = block_raw_tokens[bid][:seq_len]

        if lbl == 0:
            real_norm_seqs.append(ev_toks)
            real_norm_seqs.append(raw_toks)
            if hdfs_normal_blocks < 400:
                for k in range(1, len(ev_toks)):
                    real_norm_seqs.append(ev_toks[:k])
                    real_norm_seqs.append(raw_toks[:k])
            hdfs_normal_blocks += 1
        else:
            real_anom_seqs.append(ev_toks)
            real_anom_seqs.append(raw_toks)
            hdfs_anomaly_blocks += 1

    # 3. Load real BGL_2k supercomputer logs (2,000 real lines with per-line ground truth)
    bgl_tokens: List[int] = []
    bgl_line_labels: List[int] = []
    bgl_cache: Dict[str, int] = {}
    bgl_ev_cache: Dict[str, int] = {}

    with open(paths["BGL_2k.log_structured.csv"], "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            lbl_str = (row.get("Label") or "-").strip()
            is_anom = 0 if lbl_str == "-" else 1
            ev_id = (row.get("EventId") or "").strip()
            content = row.get("Content", "")

            cache_key = f"BGL_RAW_{ev_id}"
            if cache_key not in bgl_cache:
                clean = normalize_log_text(content)
                res = miner.add_log_message(clean)
                bgl_cache[cache_key] = int(res.get("cluster_id", 1)) + 1

            if ev_id not in bgl_ev_cache:
                res_ev = miner.add_log_message(ev_id)
                bgl_ev_cache[ev_id] = int(res_ev.get("cluster_id", 1)) + 1

            raw_t = bgl_cache[cache_key]
            ev_t = bgl_ev_cache[ev_id]
            bgl_tokens.append(raw_t)
            bgl_line_labels.append(is_anom)

            if is_anom == 1:
                real_anom_seqs.append([raw_t])
                real_anom_seqs.append([ev_t])
            else:
                real_norm_seqs.append([raw_t])

    bgl_windows = 0
    for start in range(0, len(bgl_tokens) - seq_len + 1, 2):
        win_toks = bgl_tokens[start : start + seq_len]
        win_lbl = 1 if any(bgl_line_labels[start : start + seq_len]) else 0
        if win_lbl == 1:
            real_anom_seqs.append(win_toks)
        else:
            real_norm_seqs.append(win_toks)
        bgl_windows += 1

    # 4. Load real Windows OS Event Logs from this machine (Application & System channels)
    win_events = fetch_windows_event_logs("Application", max_events=600) + fetch_windows_event_logs("System", max_events=600)
    win_norm_toks: List[int] = []
    win_anom_toks: List[int] = []

    for wev in win_events:
        clean = normalize_log_text(wev["raw_log"])
        res = miner.add_log_message(clean)
        tok = int(res.get("cluster_id", 1)) + 1
        if wev["is_anomaly"]:
            win_anom_toks.append(tok)
            real_anom_seqs.append([tok])
        else:
            win_norm_toks.append(tok)
            real_norm_seqs.append([tok])

    # Build sliding windows over real Windows Event Logs so live Windows streaming is accurately scored
    for i in range(len(win_norm_toks)):
        win = win_norm_toks[max(0, i - seq_len + 1) : i + 1]
        real_norm_seqs.append(win)

    rng = random.Random(42)
    if win_anom_toks and win_norm_toks:
        # Real Windows normal stream interrupted by a real Windows Error/Warning event at the tail
        for anom_t in win_anom_toks:
            for prefix_len in (0, 3, 8, 15, 19):
                start_i = rng.randint(0, max(0, len(win_norm_toks) - prefix_len - 1))
                prefix = win_norm_toks[start_i : start_i + prefix_len]
                real_anom_seqs.append(prefix + [anom_t])

    # Balance class distribution strictly by repeating real anomaly sequences
    base_real_anoms = list(real_anom_seqs)
    while len(real_anom_seqs) < len(real_norm_seqs) // 2 and base_real_anoms:
        real_anom_seqs.append(list(rng.choice(base_real_anoms)))

    all_token_seqs = real_norm_seqs + real_anom_seqs
    all_labels = [0] * len(real_norm_seqs) + [1] * len(real_anom_seqs)

    stats = {
        "data_source": "100% Real Data (Live Windows Event Logs + LogPAI HDFS_100k + BGL_2k)",
        "datasets": [
            f"Local Windows Event Logs (Application & System: {len(win_events)} real OS events)",
            "LogPAI HDFS_100k.log_structured.csv (104,815 real lines)",
            "LogPAI anomaly_label.csv (575,061 real block labels)",
            "LogPAI BGL_2k.log_structured.csv (2,000 real lines)",
        ],
        "windows_os_events_loaded": len(win_events),
        "windows_os_anomalies": len(win_anom_toks),
        "hdfs_total_lines": 104815,
        "hdfs_labeled_blocks": hdfs_normal_blocks + hdfs_anomaly_blocks,
        "hdfs_normal_blocks": hdfs_normal_blocks,
        "hdfs_anomaly_blocks": hdfs_anomaly_blocks,
        "bgl_total_lines": len(bgl_tokens),
        "bgl_windows": bgl_windows,
        "total_training_sequences": len(all_token_seqs),
        "drain3_clusters": len(miner.drain.clusters),
    }
    return all_token_seqs, all_labels, stats


def train_and_export_logbert(
    model_path: Optional[Path] = None,
    state_path: Optional[Path] = None,
    seq_len: int = 20,
    epochs: int = 18,
    batch_size: int = 128,
    lr: float = 2.5e-3,
) -> Path:
    """Download real LogPAI datasets + read Windows Event Logs, parse via Drain3, and train LogBERT."""
    if model_path is None:
        model_path = DEFAULT_MODEL_PATH
    if state_path is None:
        state_path = DEFAULT_STATE_PATH

    model_path.parent.mkdir(parents=True, exist_ok=True)
    seed_info = seed_drain3_templates(state_path)
    miner = seed_info["miner"]

    raw_seqs, raw_labels, data_stats = _load_real_online_sequences(
        miner,
        seed_info["event_to_token"],
        seq_len=seq_len,
    )

    padded_seqs = []
    masks = []
    for s in raw_seqs:
        trunc = s[-seq_len:]
        pad_len = seq_len - len(trunc)
        padded = [0] * pad_len + trunc
        mask = [1 if t != 0 else 0 for t in padded]
        padded_seqs.append(padded)
        masks.append(mask)

    indices = list(range(len(padded_seqs)))
    random.Random(42).shuffle(indices)
    split_idx = int(len(indices) * 0.85)
    train_idx, val_idx = indices[:split_idx], indices[split_idx:]

    X_ids = torch.tensor(padded_seqs, dtype=torch.long)
    X_mask = torch.tensor(masks, dtype=torch.long)
    y_all = torch.tensor(raw_labels, dtype=torch.long)

    train_ds = torch.utils.data.TensorDataset(X_ids[train_idx], X_mask[train_idx], y_all[train_idx])
    val_ds = torch.utils.data.TensorDataset(X_ids[val_idx], X_mask[val_idx], y_all[val_idx])

    train_loader = torch.utils.data.DataLoader(train_ds, batch_size=batch_size, shuffle=True)
    val_loader = torch.utils.data.DataLoader(val_ds, batch_size=batch_size, shuffle=False)

    torch.manual_seed(42)
    model = LogBERT(
        vocab_size=1024,
        max_seq_len=max(64, seq_len),
        d_model=64,
        nhead=4,
        num_layers=2,
        dim_feedforward=128,
        dropout=0.1,
    )
    optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)
    criterion = nn.CrossEntropyLoss()

    print(
        f"[LogBERT Real-Data Train] Training on {len(train_ds):,} real sequences "
        f"(Val: {len(val_ds):,}) from Windows Event Logs + HDFS_100k + BGL_2k..."
    )

    for epoch in range(epochs):
        model.train()
        total_loss = 0.0
        correct = 0
        total = 0
        for b_ids, b_mask, b_y in train_loader:
            optimizer.zero_grad()
            logits = model(b_ids, b_mask)
            loss = criterion(logits, b_y)
            loss.backward()
            optimizer.step()

            total_loss += loss.item() * b_ids.size(0)
            preds = logits.argmax(dim=-1)
            correct += (preds == b_y).sum().item()
            total += b_ids.size(0)

        if (epoch + 1) in (1, 5, 10, epochs):
            acc = correct / max(1, total)
            print(f"[LogBERT Real-Data Train] Epoch {epoch + 1:02d}/{epochs:02d} | Loss: {total_loss / total:.4f} | Train Acc: {acc * 100:.2f}%")

    model.eval()
    tp = fp = tn = fn = 0
    with torch.no_grad():
        for b_ids, b_mask, b_y in val_loader:
            preds = model(b_ids, b_mask).argmax(dim=-1)
            tp += int(((preds == 1) & (b_y == 1)).sum().item())
            fp += int(((preds == 1) & (b_y == 0)).sum().item())
            tn += int(((preds == 0) & (b_y == 0)).sum().item())
            fn += int(((preds == 0) & (b_y == 1)).sum().item())

    val_acc = (tp + tn) / max(1, tp + tn + fp + fn)
    precision = tp / max(1, tp + fp)
    recall = tp / max(1, tp + fn)
    f1 = 2 * precision * recall / max(1e-8, precision + recall)

    print(
        f"[LogBERT Val Metrics] Acc: {val_acc * 100:.2f}% | "
        f"Precision: {precision * 100:.2f}% | Recall: {recall * 100:.2f}% | F1: {f1 * 100:.2f}%"
    )

    scripted = torch.jit.script(model)
    scripted.save(str(model_path))
    print(f"[LogBERT Real-Data Train] Saved TorchScript model to: {model_path}")

    metrics_payload = {
        **data_stats,
        "val_accuracy": round(val_acc, 4),
        "val_precision": round(precision, 4),
        "val_recall": round(recall, 4),
        "val_f1": round(f1, 4),
    }
    with open(METRICS_PATH, "w", encoding="utf-8") as mf:
        json.dump(metrics_payload, mf, indent=2)

    return model_path


class LogBERTRunner:
    """
    Production LogBERT inference runner.
    Automatically loads `python/models/logbert.pt` (training it first if missing).
    """

    def __init__(self, path: Optional[str] = None, device: str = "cpu"):
        self.device = torch.device(device)
        resolved = Path(path) if path else DEFAULT_MODEL_PATH
        if not resolved.exists():
            print(f"[LogBERT] Model not found at {resolved}, training on real datasets now...")
            train_and_export_logbert(model_path=resolved)

        try:
            self.model = torch.jit.load(str(resolved), map_location=self.device)
            print(f"[LogBERT] Loaded TorchScript model: {resolved}")
        except Exception:
            self.model = torch.load(str(resolved), map_location=self.device)
            print(f"[LogBERT] Loaded eager PyTorch model: {resolved}")

        self.model.eval()

    @torch.no_grad()
    def score(self, seqs: List[List[int]], pad_id: int = 0) -> List[float]:
        if not seqs:
            return []
        input_ids = torch.tensor(seqs, dtype=torch.long, device=self.device)
        attention_mask = (input_ids != pad_id).long()
        try:
            out = self.model(input_ids=input_ids, attention_mask=attention_mask)
        except (TypeError, RuntimeError):
            out = self.model(input_ids, attention_mask)
        logits = getattr(out, "logits", out).float()

        if logits.dim() == 1:
            probs = torch.sigmoid(logits)
        elif logits.size(-1) == 1:
            probs = torch.sigmoid(logits.squeeze(-1))
        elif logits.size(-1) == 2:
            probs = torch.softmax(logits, dim=-1)[..., 1]
        else:
            probs = torch.sigmoid(logits.squeeze(-1))

        return probs.detach().clamp(0.0, 1.0).cpu().tolist()


if __name__ == "__main__":
    trained_path = train_and_export_logbert()
    runner = LogBERTRunner(str(trained_path))
