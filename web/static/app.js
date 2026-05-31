/* ═══════════════════════════════════════════════════════════════════════════ */
/*    LogAnalyzer Dashboard — app.js                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

let chartTime = null, chartSpeed = null, chartThroughput = null;
let chartSeverity = null, chartAnomalies = null, chartHourly = null;

const form = document.getElementById("bench-form");
form.addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(form);
  const files = fd.getAll("files");
  const variants = fd.getAll("variants");
  const payload = {
    files,
    workers: parseInt(fd.get("workers"), 10),
    variants,
  };

  const btn = form.querySelector("button");
  btn.disabled = true;
  document.getElementById("status").textContent = "⏳ Analyse en cours…";
  document.getElementById("results").hidden = false;

  try {
    const r = await fetch("/bench", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await r.json();
    if (data.error) {
      document.getElementById("status").textContent = "Erreur : " + data.error;
      return;
    }
    render(data);
    document.getElementById("status").textContent =
      `✅ Analyse terminée — ${data.files.length} fichiers, ${data.workers} workers`;
  } catch (err) {
    document.getElementById("status").textContent = "Erreur : " + err;
  } finally {
    btn.disabled = false;
  }
});

function fmtInt(n) {
  return Number(n).toLocaleString("fr-FR");
}

function render(data) {
  const tbody = document.querySelector("#tbl tbody");
  const summary = document.getElementById("summary");
  tbody.innerHTML = "";
  summary.innerHTML = "";

  const labels = [], times = [], speeds = [], throughputs = [];
  let baseline = null;

  for (const r of data.results) {
    const tr = document.createElement("tr");
    if (r.error) {
      tr.innerHTML = `<td colspan="12" class="err">
        Erreur (${r.returncode}) : <code>${esc(r.stderr || "")}</code></td>`;
      tbody.appendChild(tr);
      continue;
    }
    if (!baseline) baseline = r;
    const mb = (r.total_bytes / (1024 * 1024)).toFixed(1);

    tr.innerHTML = `
      <td>${r.label || r.variant}</td>
      <td><code>${r.ipc || "—"}</code></td>
      <td class="small">${r.sync_patterns || "—"}</td>
      <td class="num">${r.workers}</td>
      <td class="num">${r.num_files}</td>
      <td class="num">${mb}</td>
      <td class="num">${fmtInt(r.total_lines)}</td>
      <td class="num">${fmtInt(r.total_events)}</td>
      <td class="num">${r.elapsed_ms.toFixed(1)}</td>
      <td class="num">${r.throughput_mbps.toFixed(2)}</td>
      <td class="num">${r.speedup != null ? r.speedup.toFixed(3) : "—"}</td>
      <td class="num">${r.efficiency != null ? r.efficiency.toFixed(3) : "—"}</td>`;
    tbody.appendChild(tr);
    labels.push(r.label || r.variant);
    times.push(r.elapsed_ms);
    speeds.push(r.speedup ?? 1);
    throughputs.push(r.throughput_mbps);
  }

  // Summary
  if (baseline) {
    const mb = (baseline.total_bytes / (1024 * 1024)).toFixed(1);
    const sev = baseline.severity || {};
    const anom = baseline.anomalies || {};
    const totalAnom = Object.values(anom).reduce((a, b) => a + b, 0);

    summary.innerHTML = `
      <div class="stat"><span class="stat-val">${baseline.num_files}</span><span class="stat-lbl">Fichiers</span></div>
      <div class="stat"><span class="stat-val">${mb} MB</span><span class="stat-lbl">Volume total</span></div>
      <div class="stat"><span class="stat-val">${fmtInt(baseline.total_events)}</span><span class="stat-lbl">Événements</span></div>
      <div class="stat"><span class="stat-val">${fmtInt(sev.ERROR || 0)}</span><span class="stat-lbl">ERROR</span></div>
      <div class="stat"><span class="stat-val">${fmtInt(sev.WARNING || 0)}</span><span class="stat-lbl">WARNING</span></div>
      <div class="stat"><span class="stat-val">${fmtInt(sev.CRITICAL || 0)}</span><span class="stat-lbl">CRITICAL</span></div>
      <div class="stat"><span class="stat-val">${fmtInt(totalAnom)}</span><span class="stat-lbl">Anomalies</span></div>
    `;

    renderSeverityChart(sev);
    renderAnomalyChart(anom);
    renderTopErrors(baseline.top_errors || []);
    renderTopServices(baseline.top_services || []);
    renderHourlyChart(baseline.hourly_events, baseline.hourly_errors);
  }

  renderPerformanceCharts(labels, times, speeds, throughputs);
}

/* ───── Severity Chart ───── */
function renderSeverityChart(sev) {
  const ctx = document.getElementById("chart-severity");
  if (chartSeverity) chartSeverity.destroy();
  chartSeverity = new Chart(ctx, {
    type: "doughnut",
    data: {
      labels: ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
      datasets: [{
        data: [sev.DEBUG||0, sev.INFO||0, sev.WARNING||0, sev.ERROR||0, sev.CRITICAL||0],
        backgroundColor: ["#6b7280","#3b82f6","#f59e0b","#ef4444","#7c3aed"],
      }]
    },
    options: { plugins: { legend: { position: "right" } } }
  });
}

/* ───── Anomaly Chart ───── */
function renderAnomalyChart(anom) {
  const ctx = document.getElementById("chart-anomalies");
  if (chartAnomalies) chartAnomalies.destroy();
  const keys = Object.keys(anom);
  const vals = Object.values(anom);
  chartAnomalies = new Chart(ctx, {
    type: "bar",
    data: {
      labels: keys,
      datasets: [{
        label: "Occurrences",
        data: vals,
        backgroundColor: "#ef4444",
      }]
    },
    options: { indexAxis: "y", plugins: { legend: { display: false } } }
  });
}

/* ───── Performance Charts ───── */
function renderPerformanceCharts(labels, times, speeds, throughputs) {
  const colors = ["#6b7280","#3b82f6","#10b981","#8b5cf6","#f59e0b"];
  const bgColors = labels.map((_, i) => colors[i % colors.length]);

  const ctxT = document.getElementById("chart-time");
  if (chartTime) chartTime.destroy();
  chartTime = new Chart(ctxT, {
    type: "bar",
    data: { labels, datasets: [{ label: "ms", data: times, backgroundColor: bgColors }] },
    options: { plugins: { legend: { display: false } } }
  });

  const ctxS = document.getElementById("chart-speedup");
  if (chartSpeed) chartSpeed.destroy();
  chartSpeed = new Chart(ctxS, {
    type: "bar",
    data: { labels, datasets: [{ label: "×", data: speeds, backgroundColor: bgColors }] },
    options: { plugins: { legend: { display: false } } }
  });

  const ctxTh = document.getElementById("chart-throughput");
  if (chartThroughput) chartThroughput.destroy();
  chartThroughput = new Chart(ctxTh, {
    type: "bar",
    data: { labels, datasets: [{ label: "MB/s", data: throughputs, backgroundColor: bgColors }] },
    options: { plugins: { legend: { display: false } } }
  });
}

/* ───── Top Errors Table ───── */
function renderTopErrors(errors) {
  const tbody = document.querySelector("#tbl-errors tbody");
  tbody.innerHTML = "";
  for (const e of errors.slice(0, 10)) {
    const tr = document.createElement("tr");
    tr.innerHTML = `<td class="small">${esc(e.msg)}</td><td class="num">${fmtInt(e.count)}</td>`;
    tbody.appendChild(tr);
  }
}

/* ───── Top Services Table ───── */
function renderTopServices(services) {
  const tbody = document.querySelector("#tbl-services tbody");
  tbody.innerHTML = "";
  for (const s of services.slice(0, 10)) {
    const tr = document.createElement("tr");
    tr.innerHTML = `<td>${esc(s.name)}</td><td class="num">${fmtInt(s.errors)}</td>`;
    tbody.appendChild(tr);
  }
}

/* ───── Hourly Distribution Chart ───── */
function renderHourlyChart(events, errors) {
  const ctx = document.getElementById("chart-hourly");
  if (chartHourly) chartHourly.destroy();
  const hours = Array.from({length: 24}, (_, i) => `${i}h`);
  chartHourly = new Chart(ctx, {
    type: "line",
    data: {
      labels: hours,
      datasets: [
        { label: "Événements", data: events || [], borderColor: "#3b82f6", fill: false, tension: 0.3 },
        { label: "Erreurs", data: errors || [], borderColor: "#ef4444", fill: false, tension: 0.3 },
      ]
    },
    options: { scales: { y: { beginAtZero: true } } }
  });
}

function esc(s) {
  return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;");
}
