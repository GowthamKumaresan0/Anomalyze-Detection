// app.js — Anomalyze Real-Time Dashboard Frontend (Instant SSE Push + Live Windows Event Logs)

let REAL_PRESETS = {};
let activeTab = "all";
let sseSource = null;
let cachedState = {
  events: [],
  templates: [],
  stats: {}
};

async function initRealPresets() {
  try {
    const res = await fetch("/api/real-presets");
    if (!res.ok) return;
    const data = await res.json();
    if (data.presets) {
      REAL_PRESETS = data.presets;
    }
  } catch (_) {}
}

function loadPreset(presetKey) {
  const p = REAL_PRESETS[presetKey];
  if (!p) return;
  document.getElementById("events").value = p.events;
  document.getElementById("label").value = p.label;
  document.getElementById("key").value = p.key;
}

function handleClear() {
  document.getElementById("events").value = "";
  const responseEl = document.getElementById("response");
  responseEl.className = "";
  responseEl.textContent = "";
}

function parseInputEvents(rawInput) {
  if (!rawInput) return [];
  const lines = rawInput.split(/\r?\n/).map(l => l.trim()).filter(Boolean);
  if (lines.length > 1) {
    return lines;
  }
  if (rawInput.includes("[WinEvent:") || rawInput.includes("INFO") || rawInput.includes("WARN") || rawInput.includes("ERROR")) {
    return [rawInput.trim()];
  }
  return rawInput.split(",").map(e => e.trim()).filter(Boolean);
}

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function setTab(tab) {
  activeTab = tab;
  document.getElementById("tabAll").classList.toggle("active", tab === "all");
  document.getElementById("tabAnomalies").classList.toggle("active", tab === "anomalies");
  document.getElementById("tabTemplates").classList.toggle("active", tab === "templates");

  const eventsWrap = document.getElementById("eventsTableWrap");
  const templatesWrap = document.getElementById("templatesTableWrap");

  if (tab === "templates") {
    eventsWrap.style.display = "none";
    templatesWrap.style.display = "block";
    renderTemplates(cachedState.templates);
  } else {
    eventsWrap.style.display = "block";
    templatesWrap.style.display = "none";
    renderEvents(cachedState.events);
  }
}

function syncStreamToggleButton(isActive) {
  const btn = document.getElementById("simToggleBtn");
  if (!btn) return;
  if (isActive) {
    btn.textContent = "⏸ Pause Live Stream";
    btn.classList.add("active");
  } else {
    btn.textContent = "▶ Resume Live Stream";
    btn.classList.remove("active");
  }
}

function renderStats(stats) {
  if (!stats) return;
  document.getElementById("kpiTotal").textContent = stats.total_events ?? 0;
  document.getElementById("kpiSources").textContent = `Across ${stats.active_sources ?? 0} active log sources`;
  document.getElementById("kpiAnomalies").textContent = stats.total_anomalies ?? 0;
  const rate = stats.total_events > 0 ? ((stats.total_anomalies / stats.total_events) * 100).toFixed(1) : "0.0";
  document.getElementById("kpiAnomalyRate").textContent = `${rate}% anomaly rate`;
  document.getElementById("kpiTemplates").textContent = stats.total_templates ?? 0;
  document.getElementById("kpiLatestScore").textContent = Number(stats.latest_score ?? 0).toFixed(4);
  document.getElementById("kpiMaxScore").textContent = `Peak score: ${Number(stats.max_score ?? 0).toFixed(4)}`;

  if (stats.broker_mode) {
    document.getElementById("brokerStatusText").textContent = stats.broker_mode;
  }
  if (stats.seq_len && stats.threshold !== undefined) {
    document.getElementById("windowConfigText").textContent = `SEQ_LEN=${stats.seq_len} | THRESH=${Number(stats.threshold).toFixed(2)}`;
  }
  if (stats.realtime_active !== undefined) {
    syncStreamToggleButton(stats.realtime_active);
  }
}

function renderEvents(events) {
  const tbody = document.getElementById("streamTableBody");
  const filtered = activeTab === "anomalies"
    ? (events || []).filter(e => e.is_anomaly)
    : (events || []);

  if (!filtered.length) {
    tbody.innerHTML = `<tr><td colspan="6" class="empty-state">${
      activeTab === "anomalies"
        ? "No anomalies flagged in the current stream."
        : "Waiting for real-time log events..."
    }</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered.slice(0, 100).map(item => {
    const score = Number(item.anomaly_prob ?? item.score ?? 0);
    const pct = Math.min(100, Math.max(2, Math.round(score * 100)));
    const barColor = item.is_anomaly ? "#f43f5e" : (score > 0.3 ? "#f59e0b" : "#10b981");
    const statusBadge = item.is_anomaly
      ? `<span class="badge badge-anomaly">⚠ ANOMALY</span>`
      : `<span class="badge badge-normal">✓ NORMAL</span>`;
    const clusterBadge = item.template_id !== undefined && item.template_id >= 0
      ? `<span class="badge badge-cluster">#${item.template_id}</span> `
      : "";

    return `
      <tr class="${item.is_anomaly ? "row-anomaly" : ""}">
        <td class="mono">${escapeHtml(item.timestamp || "")}</td>
        <td><span class="badge badge-cluster">${escapeHtml(item.source_key || "web")}</span></td>
        <td class="mono">${escapeHtml(item.raw_log || "")}</td>
        <td class="mono">${clusterBadge}${escapeHtml(item.template || "")}</td>
        <td>
          <div class="score-cell">
            <div class="score-bar-bg">
              <div class="score-bar-fill" style="width:${pct}%; background:${barColor};"></div>
            </div>
            <span class="mono">${score.toFixed(4)}</span>
          </div>
        </td>
        <td>${statusBadge}</td>
      </tr>
    `;
  }).join("");
}

function renderTemplates(templates) {
  const tbody = document.getElementById("templatesTableBody");
  if (!templates || !templates.length) {
    tbody.innerHTML = `<tr><td colspan="4" class="empty-state">No templates mined yet.</td></tr>`;
    return;
  }

  tbody.innerHTML = templates.map(t => `
    <tr>
      <td><span class="badge badge-cluster">#${escapeHtml(t.cluster_id)}</span></td>
      <td class="mono">${escapeHtml(t.token_id)}</td>
      <td class="mono">${escapeHtml(t.template)}</td>
      <td class="mono">${escapeHtml(t.size)}</td>
    </tr>
  `).join("");
}

function applySnapshot(data) {
  if (!data) return;
  cachedState = data;
  renderStats(data.stats);
  if (activeTab === "templates") {
    renderTemplates(data.templates);
  } else {
    renderEvents(data.events);
  }
}

async function refreshDashboard() {
  try {
    const res = await fetch("/api/state");
    if (!res.ok) return;
    const data = await res.json();
    applySnapshot(data);
  } catch (_) {}
}

function connectRealtimeSSE() {
  if (sseSource) {
    sseSource.close();
  }
  try {
    sseSource = new EventSource("/api/stream");
    sseSource.onmessage = (event) => {
      try {
        const snapshot = JSON.parse(event.data);
        applySnapshot(snapshot);
      } catch (_) {}
    };
    sseSource.onerror = () => {
      // Fallback poll if SSE reconnects
      refreshDashboard();
    };
  } catch (_) {
    setInterval(refreshDashboard, 1500);
  }
}

async function submitPayload(payload, showResponseBox = true) {
  const responseBox = document.getElementById("response");
  if (showResponseBox) {
    responseBox.textContent = "Processing through Drain3 & LogBERT...";
    responseBox.className = "show";
  }

  try {
    const res = await fetch("/produce", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });

    const data = await res.json();
    if (!res.ok || data.ok === false) {
      throw new Error(data.error || "Failed to process log event");
    }

    if (showResponseBox) {
      responseBox.textContent = JSON.stringify(data, null, 2);
      responseBox.className = "show success";
    }
  } catch (err) {
    if (showResponseBox) {
      responseBox.textContent = "Error: " + err.message;
      responseBox.className = "show error";
    }
  }
}

document.getElementById("eventForm").addEventListener("submit", async function(e) {
  e.preventDefault();
  const eventsInput = document.getElementById("events").value;
  const events = parseInputEvents(eventsInput);
  if (!events.length) return;

  const payload = {
    events: events,
    label: document.getElementById("label").value || "Normal",
    key: document.getElementById("key").value || "web"
  };

  await submitPayload(payload, true);
});

async function resetStreamHistory() {
  try {
    await fetch("/api/clear", { method: "POST" });
    const responseBox = document.getElementById("response");
    responseBox.className = "";
    responseBox.textContent = "";
  } catch (_) {}
}

async function toggleSimulator() {
  try {
    const res = await fetch("/api/realtime/toggle", { method: "POST" });
    if (!res.ok) return;
    const data = await res.json();
    syncStreamToggleButton(data.realtime_active);
  } catch (_) {}
}

async function pullWindowsEvents() {
  try {
    await fetch("/api/windows-events/pull", { method: "POST" });
  } catch (_) {}
}

initRealPresets().then(() => {
  refreshDashboard();
  connectRealtimeSSE();
});
