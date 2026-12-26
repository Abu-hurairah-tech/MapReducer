(function (global) {
  "use strict";

  function esc(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function niceTicks(maxVal, count) {
    if (maxVal <= 0) return [0, 1];
    const rough = maxVal / count;
    const exp = Math.pow(10, Math.floor(Math.log10(rough)));
    const frac = rough / exp;
    let niceStep;
    if (frac <= 1.5) niceStep = 1 * exp;
    else if (frac <= 3) niceStep = 2 * exp;
    else if (frac <= 7) niceStep = 5 * exp;
    else niceStep = 10 * exp;

    const top = Math.ceil(maxVal / niceStep) * niceStep;
    const ticks = [];
    for (let v = 0; v <= top + niceStep * 0.01; v += niceStep) {
      ticks.push(Number(v.toFixed(6)));
    }
    return ticks;
  }

  function shortLabel(run) {
    if (run.engine === "sequential") return "Seq (T1)";
    if (run.fault_injected) return `${run.workers}W (Fault)`;
    return `MPI ${run.workers}W`;
  }

  function renderExecutionBarChart(container, runs) {
    if (!runs || runs.length === 0) {
      container.innerHTML = `<div class="empty-state">Run an experiment to see phase timings.</div>`;
      return;
    }

    const W = 560;
    const H = 260;
    const pad = { top: 34, right: 16, bottom: 44, left: 52 };
    const plotW = W - pad.left - pad.right;
    const plotH = H - pad.top - pad.bottom;

    const maxTotal = Math.max(...runs.map((r) => Number(r.total_seconds || 0)), 0.05);
    const ticks = niceTicks(maxTotal, 4);
    const yMax = ticks[ticks.length - 1] || 1;
    const yScale = (val) => pad.top + plotH - (val / yMax) * plotH;

    const slotW = plotW / runs.length;
    const barW = Math.min(54, slotW * 0.56);

    let svg = `<svg class="svg-chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Execution time comparison chart">`;

    // Legend
    const legend = [
      { name: "Map", color: "#2563eb" },
      { name: "Shuffle", color: "#d97706" },
      { name: "Reduce", color: "#0d9488" },
      { name: "IPC / Other", color: "#64748b" },
    ];
    let lx = pad.left;
    legend.forEach((item) => {
      svg += `<rect x="${lx}" y="8" width="10" height="10" rx="2" fill="${item.color}" />`;
      svg += `<text x="${lx + 14}" y="17" font-size="11" fill="#334155" font-weight="600">${item.name}</text>`;
      lx += item.name.length * 7 + 30;
    });

    // Gridlines
    ticks.forEach((t) => {
      const y = yScale(t);
      svg += `<line x1="${pad.left}" y1="${y}" x2="${W - pad.right}" y2="${y}" stroke="#e2e8f0" stroke-width="1" />`;
      svg += `<text x="${pad.left - 8}" y="${y + 4}" text-anchor="end" font-size="11" fill="#475569">${t.toFixed(t < 1 ? 2 : 1)}s</text>`;
    });

    // Axes
    svg += `<line x1="${pad.left}" y1="${pad.top}" x2="${pad.left}" y2="${pad.top + plotH}" stroke="#94a3b8" stroke-width="1.2" />`;
    svg += `<line x1="${pad.left}" y1="${pad.top + plotH}" x2="${W - pad.right}" y2="${pad.top + plotH}" stroke="#94a3b8" stroke-width="1.2" />`;

    // Bars
    runs.forEach((r, idx) => {
      const total = Number(r.total_seconds || 0);
      const mapS = Number(r.map_seconds || 0);
      const shufS = Number(r.shuffle_seconds || 0);
      const redS = Number(r.reduce_seconds || 0);
      const otherS = Math.max(0, total - (mapS + shufS + redS));

      const x = pad.left + idx * slotW + (slotW - barW) / 2;
      const parts = [
        { label: "Map", val: mapS, color: "#2563eb" },
        { label: "Shuffle", val: shufS, color: "#d97706" },
        { label: "Reduce", val: redS, color: "#0d9488" },
        { label: "IPC/Other", val: otherS, color: "#64748b" },
      ];

      let cursorY = pad.top + plotH;
      parts.forEach((p) => {
        if (p.val <= 0) return;
        const h = (p.val / yMax) * plotH;
        const y = cursorY - h;
        svg += `<rect x="${x}" y="${y}" width="${barW}" height="${Math.max(1, h)}" fill="${p.color}">`;
        svg += `<title>${esc(shortLabel(r))} — ${p.label}: ${p.val.toFixed(4)}s</title></rect>`;
        cursorY = y;
      });

      svg += `<text x="${x + barW / 2}" y="${Math.max(pad.top - 4, cursorY - 5)}" text-anchor="middle" font-size="11" font-weight="700" fill="#0f172a">${total.toFixed(2)}s</text>`;
      svg += `<text x="${x + barW / 2}" y="${pad.top + plotH + 16}" text-anchor="middle" font-size="11" font-weight="600" fill="${r.fault_injected ? "#b91c1c" : "#1e293b"}">${esc(shortLabel(r))}</text>`;
      if (r.speedup_sp != null && r.engine === "mpi") {
        svg += `<text x="${x + barW / 2}" y="${pad.top + plotH + 30}" text-anchor="middle" font-size="10" fill="#475569">${Number(r.speedup_sp).toFixed(2)}x</text>`;
      }
    });

    svg += `</svg>`;
    container.innerHTML = svg;
  }

  function fitKarpFlattSerial(mpiRuns) {
    const es = [];
    mpiRuns.forEach((r) => {
      const p = Number(r.workers);
      const sp = Number(r.speedup_sp);
      if (p > 1 && sp > 0) {
        const e = (1 / sp - 1 / p) / (1 - 1 / p);
        if (Number.isFinite(e)) es.push(e);
      }
    });
    if (!es.length) return null;
    es.sort((a, b) => a - b);
    const mid = Math.floor(es.length / 2);
    const medianE = es.length % 2 === 1 ? es[mid] : (es[mid - 1] + es[mid]) / 2;
    return Math.min(0.95, Math.max(0.01, medianE));
  }

  function renderScalingChart(container, runs, metric) {
    const mpiRuns = (runs || []).filter((r) => r.engine === "mpi" && r.speedup_sp != null);
    if (mpiRuns.length === 0) {
      container.innerHTML = `<div class="empty-state">Run Compare or Sweep to plot scaling &amp; Amdahl's Law.</div>`;
      return;
    }

    const healthy = mpiRuns.filter((r) => !r.fault_injected).sort((a, b) => a.workers - b.workers);
    const faulty = mpiRuns.filter((r) => r.fault_injected);
    const maxW = Math.max(4, ...mpiRuns.map((r) => Number(r.workers)));

    const W = 560;
    const H = 260;
    const pad = { top: 34, right: 20, bottom: 42, left: 52 };
    const plotW = W - pad.left - pad.right;
    const plotH = H - pad.top - pad.bottom;

    const isEff = metric === "efficiency";
    const vals = mpiRuns.map((r) => (isEff ? Number(r.efficiency_ep) * 100 : Number(r.speedup_sp)));
    const yDataMax = isEff ? Math.max(120, ...vals) : Math.max(maxW, ...vals);
    const ticks = niceTicks(yDataMax, 4);
    const yMax = ticks[ticks.length - 1] || (isEff ? 120 : maxW);

    const xScale = (w) => pad.left + ((w - 1) / Math.max(1, maxW - 1)) * plotW;
    const yScale = (v) => pad.top + plotH - (v / yMax) * plotH;

    let svg = `<svg class="svg-chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Scaling chart">`;

    const fittedE = fitKarpFlattSerial(healthy);

    // Legend
    svg += `<line x1="${pad.left}" y1="13" x2="${pad.left + 18}" y2="13" stroke="#94a3b8" stroke-width="2" stroke-dasharray="4 3" />`;
    svg += `<text x="${pad.left + 22}" y="17" font-size="11" fill="#475569">Ideal</text>`;

    svg += `<line x1="${pad.left + 68}" y1="13" x2="${pad.left + 86}" y2="13" stroke="#2563eb" stroke-width="2.5" />`;
    svg += `<text x="${pad.left + 90}" y="17" font-size="11" fill="#1e3a8a" font-weight="600">Measured MPI</text>`;

    if (fittedE !== null) {
      svg += `<line x1="${pad.left + 186}" y1="13" x2="${pad.left + 204}" y2="13" stroke="#0d9488" stroke-width="2" stroke-dasharray="6 3" />`;
      svg += `<text x="${pad.left + 208}" y="17" font-size="11" fill="#0f766e" font-weight="600">Amdahl (e=${fittedE.toFixed(3)})</text>`;
    }

    // Gridlines
    ticks.forEach((t) => {
      const y = yScale(t);
      svg += `<line x1="${pad.left}" y1="${y}" x2="${W - pad.right}" y2="${y}" stroke="#e2e8f0" stroke-width="1" />`;
      svg += `<text x="${pad.left - 8}" y="${y + 4}" text-anchor="end" font-size="11" fill="#475569">${isEff ? `${t.toFixed(0)}%` : `${t.toFixed(1)}x`}</text>`;
    });

    // Axes
    svg += `<line x1="${pad.left}" y1="${pad.top}" x2="${pad.left}" y2="${pad.top + plotH}" stroke="#94a3b8" stroke-width="1.2" />`;
    svg += `<line x1="${pad.left}" y1="${pad.top + plotH}" x2="${W - pad.right}" y2="${pad.top + plotH}" stroke="#94a3b8" stroke-width="1.2" />`;

    // X ticks (1, 2, 4, 8)
    [1, 2, 4, 8].filter((w) => w <= maxW).forEach((w) => {
      const x = xScale(w);
      svg += `<line x1="${x}" y1="${pad.top + plotH}" x2="${x}" y2="${pad.top + plotH + 4}" stroke="#94a3b8" />`;
      svg += `<text x="${x}" y="${pad.top + plotH + 18}" text-anchor="middle" font-size="11" fill="#334155" font-weight="600">${w}W</text>`;
    });
    svg += `<text x="${pad.left + plotW / 2}" y="${H - 6}" text-anchor="middle" font-size="11" fill="#475569">MPI Worker Processes (p)</text>`;

    // Ideal curve
    if (isEff) {
      const y100 = yScale(100);
      svg += `<line x1="${xScale(1)}" y1="${y100}" x2="${xScale(maxW)}" y2="${y100}" stroke="#94a3b8" stroke-width="1.8" stroke-dasharray="5 4" />`;
    } else {
      svg += `<line x1="${xScale(1)}" y1="${yScale(1)}" x2="${xScale(maxW)}" y2="${yScale(maxW)}" stroke="#94a3b8" stroke-width="1.8" stroke-dasharray="5 4" />`;
    }

    // Amdahl's Law fitted curve
    if (fittedE !== null) {
      const pts = [];
      for (let p = 1; p <= maxW; p += 0.25) {
        const sp = 1 / (fittedE + (1 - fittedE) / p);
        const val = isEff ? (sp / p) * 100 : sp;
        pts.push(`${xScale(p).toFixed(1)},${yScale(val).toFixed(1)}`);
      }
      svg += `<polyline fill="none" stroke="#0d9488" stroke-width="2" stroke-dasharray="6 3" points="${pts.join(" ")}" />`;
    }

    // Measured healthy line & points
    if (healthy.length > 0) {
      const pts = healthy.map((r) => {
        const val = isEff ? Number(r.efficiency_ep) * 100 : Number(r.speedup_sp);
        return `${xScale(r.workers).toFixed(1)},${yScale(val).toFixed(1)}`;
      });
      if (healthy.length > 1) {
        svg += `<polyline fill="none" stroke="#2563eb" stroke-width="2.5" points="${pts.join(" ")}" />`;
      }
      healthy.forEach((r) => {
        const val = isEff ? Number(r.efficiency_ep) * 100 : Number(r.speedup_sp);
        const cx = xScale(r.workers);
        const cy = yScale(val);
        svg += `<circle cx="${cx}" cy="${cy}" r="5" fill="#2563eb" stroke="#ffffff" stroke-width="1.5">`;
        svg += `<title>${r.workers} Workers: ${isEff ? val.toFixed(1) + "%" : val.toFixed(2) + "x"} (${Number(r.total_seconds).toFixed(3)}s)</title></circle>`;
        svg += `<text x="${cx}" y="${Math.max(pad.top + 10, cy - 9)}" text-anchor="middle" font-size="10.5" font-weight="700" fill="#1e3a8a">${isEff ? val.toFixed(0) + "%" : val.toFixed(2) + "x"}</text>`;
      });
    }

    // Fault-injected markers
    faulty.forEach((r) => {
      const val = isEff ? Number(r.efficiency_ep) * 100 : Number(r.speedup_sp);
      const cx = xScale(r.workers);
      const cy = yScale(val);
      svg += `<polygon points="${cx},${cy - 6} ${cx + 6},${cy} ${cx},${cy + 6} ${cx - 6},${cy}" fill="#dc2626" stroke="#ffffff" stroke-width="1.2">`;
      svg += `<title>Fault-Injected (${r.workers}W): ${isEff ? val.toFixed(1) + "%" : val.toFixed(2) + "x"}</title></polygon>`;
    });

    svg += `</svg>`;
    container.innerHTML = svg;
  }

  function renderCommCompChart(container, runs) {
    const mpiRuns = (runs || []).filter((r) => r.engine === "mpi");
    if (mpiRuns.length === 0) {
      container.innerHTML = "";
      return;
    }

    let html = `<div style="display:flex;flex-direction:column;gap:8px;">`;
    mpiRuns.forEach((r) => {
      const comp = Number(r.comp_seconds || 0);
      const comm = Number(r.comm_seconds || 0);
      const sum = Math.max(1e-9, comp + comm);
      const compPct = (comp / sum) * 100;
      const commPct = (comm / sum) * 100;
      const ratio = comp > 0 ? comm / comp : 0;
      html += `
        <div style="display:grid;grid-template-columns:120px 1fr 170px;align-items:center;gap:10px;font-size:0.78rem;">
          <strong style="color:${r.fault_injected ? "#b91c1c" : "#0f172a"}">${esc(shortLabel(r))}</strong>
          <div style="display:flex;height:14px;border-radius:999px;overflow:hidden;background:#e2e8f0;" title="Compute: ${comp.toFixed(3)}s | Comm: ${comm.toFixed(3)}s">
            <div style="width:${compPct.toFixed(2)}%;background:#2563eb;"></div>
            <div style="width:${commPct.toFixed(2)}%;background:#d97706;"></div>
          </div>
          <span style="font-family:var(--mono);color:#475569;text-align:right;">Tcomm/Tcomp = ${ratio.toFixed(4)}</span>
        </div>`;
    });
    html += `</div>`;
    container.innerHTML = html;
  }

  function renderTopResultsChart(container, topItems) {
    if (!topItems || topItems.length === 0) {
      container.innerHTML = `<div class="empty-state">No emitted keys to plot.</div>`;
      return;
    }

    const rowH = 26;
    const padTop = 10;
    const padLeft = 128;
    const padRight = 56;
    const W = 440;
    const H = padTop + topItems.length * rowH + 10;
    const plotW = W - padLeft - padRight;
    const maxScore = Math.max(...topItems.map((i) => Number(i.score || 0)), 1);

    let svg = `<svg class="svg-chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Top emitted keys chart">`;
    topItems.forEach((item, idx) => {
      const y = padTop + idx * rowH;
      const score = Number(item.score || 0);
      const w = Math.max(3, (score / maxScore) * plotW);
      const label = item.key.length > 15 ? item.key.slice(0, 14) + "…" : item.key;

      svg += `<text x="${padLeft - 8}" y="${y + 15}" text-anchor="end" font-size="11.5" font-weight="600" fill="#0f172a">${esc(label)}</text>`;
      svg += `<rect x="${padLeft}" y="${y + 4}" width="${w}" height="15" rx="3" fill="#2563eb">`;
      svg += `<title>${esc(item.key)}: ${esc(item.value)}</title></rect>`;
      svg += `<text x="${padLeft + w + 6}" y="${y + 15}" font-size="11" font-weight="700" fill="#334155">${score.toLocaleString()}</text>`;
    });
    svg += `</svg>`;
    container.innerHTML = svg;
  }

  global.MRCharts = {
    renderExecutionBarChart,
    renderScalingChart,
    renderCommCompChart,
    renderTopResultsChart,
  };
})(window);
