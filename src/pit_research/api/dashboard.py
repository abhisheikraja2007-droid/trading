DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PiT Research &amp; Event Study Engine</title>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
  <style>
    :root {
      --bg: #0B0F17;
      --card: #111827;
      --card-elev: #162032;
      --border: #1F2937;
      --text: #F9FAFB;
      --muted: #9CA3AF;
      --cyan: #06B6D4;
      --teal: #14B8A6;
      --yellow: #EAB308;
      --danger: #EF4444;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    header {
      border-bottom: 1px solid var(--border);
      background: rgba(17, 24, 39, 0.9);
      padding: 16px 28px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .brand h1 { margin: 0; font-size: 1.15rem; font-weight: 700; letter-spacing: 0.02em; }
    .badge {
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 0.75rem;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--card-elev);
      color: var(--cyan);
    }
    .badge.warn { color: var(--yellow); border-color: rgba(234, 179, 8, 0.45); }
    .badge.ok { color: var(--teal); border-color: rgba(20, 184, 166, 0.45); }
    main { max-width: 1400px; margin: 0 auto; padding: 24px 28px; display: grid; gap: 20px; }
    .grid-4 { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; }
    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(460px, 1fr)); gap: 20px; }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 18px 20px;
    }
    .kpi-label { font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); }
    .kpi-value { font-size: 1.6rem; font-weight: 700; margin-top: 4px; color: var(--cyan); }
    .kpi-value.teal { color: var(--teal); }
    .kpi-value.yellow { color: var(--yellow); }
    .controls { display: flex; flex-wrap: wrap; gap: 12px; align-items: end; }
    label { display: flex; flex-direction: column; gap: 4px; font-size: 0.8rem; color: var(--muted); }
    select, input, button {
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 12px;
      font-size: 0.88rem;
    }
    button {
      background: linear-gradient(135deg, var(--cyan), var(--teal));
      color: #041016;
      font-weight: 700;
      border: none;
      cursor: pointer;
      padding: 9px 16px;
    }
    button.secondary {
      background: var(--card-elev);
      color: var(--yellow);
      border: 1px solid rgba(234, 179, 8, 0.4);
    }
    h2 { margin: 0 0 12px 0; font-size: 1rem; color: var(--text); }
    .chart-box { width: 100%; height: 360px; }
    table { width: 100%; border-collapse: collapse; font-size: 0.85rem; }
    th, td { text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--border); }
    th { color: var(--muted); font-weight: 600; font-size: 0.78rem; text-transform: uppercase; }
    .banner {
      display: none;
      padding: 12px 16px;
      border-radius: 10px;
      border: 1px solid rgba(234, 179, 8, 0.5);
      background: rgba(234, 179, 8, 0.1);
      color: var(--yellow);
      font-size: 0.88rem;
      font-weight: 600;
    }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <h1>PiT Financial Data Foundation &amp; Event Study Engine</h1>
      <span id="dbStatusBadge" class="badge">Checking DB...</span>
    </div>
    <div class="controls">
      <button id="loadLiveBtn">Load Live DB Studies</button>
      <button id="runSandboxBtn" class="secondary">Preview Isolated Sandbox Fixture</button>
    </div>
  </header>

  <main>
    <div id="modeBanner" class="banner"></div>

    <section class="card">
      <div class="controls">
        <label>
          Stored Study Run
          <select id="runSelect"><option value="">Select or run sandbox fixture...</option></select>
        </label>
        <label>
          PiT Universe As-Of (UTC)
          <input id="asOfInput" type="datetime-local" value="2020-06-01T12:00" />
        </label>
        <label>
          Market
          <select id="marketSelect">
            <option value="">All (US + IN)</option>
            <option value="US">US (NYSE / NASDAQ)</option>
            <option value="IN">IN (NSE / BSE)</option>
          </select>
        </label>
        <button id="queryUniverseBtn">Query As-Of Universe</button>
      </div>
    </section>

    <section class="grid-4">
      <div class="card"><div class="kpi-label">Valid Events</div><div id="kpiEvents" class="kpi-value">--</div></div>
      <div class="card"><div class="kpi-label">t=0 Mean AR</div><div id="kpiT0Ar" class="kpi-value teal">--</div></div>
      <div class="card"><div class="kpi-label">Window Mean CAR</div><div id="kpiCar" class="kpi-value">--</div></div>
      <div class="card">
        <div class="kpi-label">t=0 BMP t-Stat</div>
        <div id="kpiBmp" class="kpi-value yellow">--</div>
      </div>
    </section>

    <section class="grid-2">
      <div class="card">
        <h2>Cumulative Abnormal Return (CAR) &amp; BHAR Trajectory</h2>
        <div id="carChart" class="chart-box"></div>
      </div>
      <div class="card">
        <h2>Daily Mean Abnormal Return (AR) &amp; BMP t-Stat</h2>
        <div id="arChart" class="chart-box"></div>
      </div>
    </section>

    <section class="grid-2">
      <div class="card">
        <h2>Survivorship-Bias-Free As-Of Universe Snapshot</h2>
        <table>
          <thead><tr><th>Market</th><th>Symbol</th><th>Legal Name</th><th>Status</th><th>Exchange</th></tr></thead>
          <tbody id="universeTbody"><tr><td colspan="5">Loading snapshot...</td></tr></tbody>
        </table>
      </div>
      <div class="card">
        <h2>Automated Data-Quality Audit Log</h2>
        <table>
          <thead><tr><th>Domain</th><th>Check</th><th>Severity</th><th>Status</th></tr></thead>
          <tbody id="dqTbody"><tr><td colspan="4">No DB audit rows loaded.</td></tr></tbody>
        </table>
      </div>
    </section>
  </main>

  <script>
    const fmtPct = (v) => (v === null || v === undefined ? "--" : (v * 100).toFixed(3) + "%");
    const fmtNum = (v) => (v === null || v === undefined ? "--" : Number(v).toFixed(3));

    function renderStudy(data, isSandbox) {
      const banner = document.getElementById("modeBanner");
      if (isSandbox) {
        banner.style.display = "block";
        banner.textContent = (
          "ISOLATED SYNTHETIC TEST FIXTURE — For engine verification only; " +
          "never mixed with historical DB research records."
        );
      } else {
        banner.style.display = "none";
      }

      const s = data.summary_stats || {};
      document.getElementById("kpiEvents").textContent = s.n_events_valid ?? "--";
      document.getElementById("kpiT0Ar").textContent = fmtPct(s.t0_mean_ar);
      document.getElementById("kpiCar").textContent = fmtPct(s.window_mean_car);
      document.getElementById("kpiBmp").textContent = fmtNum(s.t0_bmp_t);

      const aggs = data.daily_aggregates || [];
      const days = aggs.map((d) => d.rel_day);
      const cars = aggs.map((d) => d.mean_car * 100);
      const bhars = aggs.map((d) => d.mean_bhar * 100);
      const ars = aggs.map((d) => d.mean_ar * 100);
      const bmps = aggs.map((d) => d.bmp_t ?? 0);

      if (window.Plotly) {
        Plotly.newPlot("carChart", [
          {
            x: days, y: cars, name: "Mean CAR (%)", type: "scatter",
            mode: "lines+markers", line: { color: "#06B6D4", width: 3 }
          },
          {
            x: days, y: bhars, name: "Mean BHAR (%)", type: "scatter",
            mode: "lines+markers", line: { color: "#14B8A6", width: 2, dash: "dot" }
          }
        ], {
          paper_bgcolor: "#111827", plot_bgcolor: "#0B0F17",
          font: { color: "#F9FAFB" }, margin: { t: 20, r: 20, b: 45, l: 55 },
          xaxis: { title: "Relative Trading Day (t=0 at Next Exec Open)", gridcolor: "#1F2937" },
          yaxis: { title: "Return (%)", gridcolor: "#1F2937" },
          shapes: [{
            type: "line", x0: 0, x1: 0, y0: 0, y1: 1, yref: "paper",
            line: { color: "#EAB308", width: 1.5, dash: "dash" }
          }]
        }, { responsive: true });

        Plotly.newPlot("arChart", [
          {
            x: days, y: ars, name: "Mean AR (%)", type: "bar",
            marker: { color: ars.map(v => v >= 0 ? "#14B8A6" : "#EF4444") }
          },
          {
            x: days, y: bmps, name: "BMP t-stat", type: "scatter", yaxis: "y2",
            mode: "lines+markers", line: { color: "#EAB308", width: 2 }
          }
        ], {
          paper_bgcolor: "#111827", plot_bgcolor: "#0B0F17",
          font: { color: "#F9FAFB" }, margin: { t: 20, r: 50, b: 45, l: 55 },
          xaxis: { title: "Relative Trading Day", gridcolor: "#1F2937" },
          yaxis: { title: "Mean AR (%)", gridcolor: "#1F2937" },
          yaxis2: { title: "BMP t-stat", overlaying: "y", side: "right", showgrid: false }
        }, { responsive: true });
      }
    }

    async function refreshHealth() {
      const res = await fetch("/health");
      const data = await res.json();
      const badge = document.getElementById("dbStatusBadge");
      if (data.database_connected) {
        badge.textContent = "LIVE POSTGRESQL + TIMESCALEDB";
        badge.className = "badge ok";
      } else {
        badge.textContent = "DB DISCONNECTED (SANDBOX SPEC MODE)";
        badge.className = "badge warn";
      }
    }

    async function queryUniverse() {
      const raw = document.getElementById("asOfInput").value;
      const market = document.getElementById("marketSelect").value;
      const asOfIso = raw ? new Date(raw + ":00Z").toISOString() : new Date().toISOString();
      const url = `/api/universe?as_of=${encodeURIComponent(asOfIso)}${market ? "&market=" + market : ""}`;
      const res = await fetch(url);
      const data = await res.json();
      const tbody = document.getElementById("universeTbody");
      tbody.innerHTML = (data.members || []).map((m) =>
        `<tr><td>${m.market}</td><td>${m.symbol}</td><td>${m.legal_name}</td><td>${m.listing_status}</td><td>${m.exchange}</td></tr>`
      ).join("") || "<tr><td colspan='5'>No members valid at timestamp.</td></tr>";
    }

    async function loadLiveStudies() {
      const res = await fetch("/api/event-studies");
      const runs = await res.json();
      const sel = document.getElementById("runSelect");
      sel.innerHTML = '<option value="">Select stored run...</option>' +
        runs.map((r) => `<option value="${r.run_id}">${r.name} (${r.market}, ${r.model_type})</option>`).join("");
      if (runs.length > 0) {
        sel.value = runs[0].run_id;
        const detail = await (await fetch(`/api/event-studies/${runs[0].run_id}`)).json();
        renderStudy(detail, false);
      }
      const dqRes = await fetch("/api/dq/audits");
      const dqRows = await dqRes.json();
      document.getElementById("dqTbody").innerHTML = dqRows.slice(0, 12).map((d) =>
        `<tr><td>${d.domain}</td><td>${d.check_name}</td><td>${d.severity}</td><td>${d.status}</td></tr>`
      ).join("") || "<tr><td colspan='4'>No DQ audit rows recorded yet.</td></tr>";
    }

    async function runSandboxDemo() {
      const res = await fetch("/api/event-studies/sandbox-demo");
      const data = await res.json();
      renderStudy(data, true);
    }

    document.getElementById("queryUniverseBtn").addEventListener("click", queryUniverse);
    document.getElementById("loadLiveBtn").addEventListener("click", loadLiveStudies);
    document.getElementById("runSandboxBtn").addEventListener("click", runSandboxDemo);
    document.getElementById("runSelect").addEventListener("change", async (e) => {
      if (!e.target.value) return;
      const detail = await (await fetch(`/api/event-studies/${e.target.value}`)).json();
      renderStudy(detail, false);
    });

    refreshHealth();
    queryUniverse();
    runSandboxDemo();
  </script>
</body>
</html>
"""
