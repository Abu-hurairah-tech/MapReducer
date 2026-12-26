(function () {
  "use strict";

  const SAMPLE_ARTICLES = [
    {
      name: "parallel_computing.txt",
      content:
        "Parallel and distributed computing splits large workloads across multiple MPI processes.\n" +
        "Unlike Python threads limited by the GIL, independent OS processes achieve true multi-core parallelism.\n" +
        "Each worker executes the Map phase locally, applies a combiner to tame Zipfian key skew, and participates in Alltoallv shuffle.\n",
    },
    {
      name: "mapreduce_paper.txt",
      content:
        "MapReduce simplifies distributed data processing into two user primitives: Map and Reduce.\n" +
        "A master rank assigns line-aligned byte splits from a dynamic queue and monitors worker heartbeats.\n" +
        "If a worker stops responding past timeout tau, the master re-dispatches its unacknowledged tasks to surviving workers.\n",
    },
    {
      name: "mpi_collectives.txt",
      content:
        "Deterministic CRC32 hash partitioning routes every occurrence of a key to the same reducer partition.\n" +
        "Surviving ranks build a clean sub-communicator with Comm.Create_group before running Alltoallv and Gather.\n" +
        "Final output is sorted by key so parallel MPI execution is byte-identical to the sequential baseline.\n",
    },
  ];

  const SAMPLE_NASA_LOGS = [
    {
      name: "access_node_a.log",
      content:
        '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245\n' +
        'unicomp6.unicomp.net - - [01/Jul/1995:00:00:06 -0400] "GET /shuttle/countdown/ HTTP/1.0" 200 3985\n' +
        '199.120.110.21 - - [01/Jul/1995:00:00:09 -0400] "GET /shuttle/missions/sts-73/mission-sts-73.html HTTP/1.0" 200 4085\n' +
        'burger.letters.com - - [01/Jul/1995:00:00:11 -0400] "GET /shuttle/countdown/liftoff.html HTTP/1.0" 304 0\n' +
        '199.72.81.55 - - [01/Jul/1995:00:00:15 -0400] "GET /history/apollo/apollo-11/apollo-11.html HTTP/1.0" 200 12840\n',
    },
    {
      name: "access_node_b.log",
      content:
        'titan.ksc.nasa.gov - - [02/Jul/1995:01:12:04 -0400] "GET /shuttle/missions/sts-71/mission-sts-71.html HTTP/1.0" 200 18392\n' +
        'voyager.jpl.nasa.gov - - [02/Jul/1995:01:12:18 -0400] "GET /history/apollo/apollo-11/apollo-11.html HTTP/1.0" 200 12840\n' +
        'apollo.msfc.nasa.gov - - [02/Jul/1995:01:12:44 -0400] "GET /images/ksclogo-medium.gif HTTP/1.0" 404 295\n' +
        'titan.ksc.nasa.gov - - [02/Jul/1995:01:13:02 -0400] "GET /shuttle/countdown/ HTTP/1.0" 200 3985\n',
    },
  ];

  const state = {
    mode: "compare",
    job: "wordfreq",
    inputMode: "synthetic",
    workers: 4,
    scalingMetric: "speedup",
    pasteDocs: [],
    stagedPasteDir: null,
    stagedUploadDir: null,
    activeRunId: null,
    activeEventSource: null,
    runs: [],
    verifications: [],
    commands: [],
    logLines: [],
    latestMetrics: null,
    outputPath: null,
    outputPage: 1,
    outputSearch: "",
    outputSort: "value_desc",
    activeTestRunId: null,
    activeTestEs: null,
    testLogLines: [],
    testCasesByMod: { test_splitter: [], test_jobs: [], test_mpi: [] },
    benchmarksLoaded: false,
  };

  function esc(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function formatBytes(bytes) {
    const b = Number(bytes || 0);
    if (b >= 1024 * 1024) return `${(b / (1024 * 1024)).toFixed(2)} MiB`;
    if (b >= 1024) return `${(b / 1024).toFixed(1)} KiB`;
    return `${b} B`;
  }

  // -------------------- Top-Level Navigation --------------------
  function initTabs() {
    document.querySelectorAll(".nav-tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = btn.dataset.tab;
        document.querySelectorAll(".nav-tab").forEach((b) => {
          const active = b === btn;
          b.classList.toggle("active", active);
          b.setAttribute("aria-selected", active ? "true" : "false");
        });
        document.querySelectorAll(".tab-panel").forEach((panel) => {
          panel.classList.toggle("active", panel.id === `tab-${target}`);
        });
        if (target === "benchmarks" && !state.benchmarksLoaded) {
          loadBenchmarks();
        }
      });
    });
  }

  // -------------------- System Info & Datasets --------------------
  async function loadSystemInfo() {
    const badge = document.getElementById("system-badge");
    const badgeText = document.getElementById("system-badge-text");
    try {
      const resp = await fetch("/api/system");
      const data = await resp.json();
      const dot = badge.querySelector(".dot");
      dot.classList.toggle("dot-ok", Boolean(data.mpi_ready));
      dot.classList.toggle("dot-err", !data.mpi_ready);
      const shortCpu = (data.cpu || "CPU").replace(/\(R\)|\(TM\)|13th Gen /g, "").trim();
      badgeText.textContent = `${shortCpu} (${data.logical_cores} threads) · mpi4py ${data.mpi4py || "missing"}`;
      populateDatasetsDropdown(data.datasets || []);
    } catch (err) {
      badgeText.textContent = "Runtime check failed";
    }
  }

  function populateDatasetsDropdown(datasets) {
    const sel = document.getElementById("inp-existing-dir");
    const prev = sel.value;
    if (!datasets.length) {
      sel.innerHTML = `<option value="">No folders in data/ or uploads yet</option>`;
      return;
    }
    sel.innerHTML = datasets
      .map((d) => `<option value="${esc(d.path)}">${esc(d.label)}</option>`)
      .join("");
    if (prev && datasets.some((d) => d.path === prev)) {
      sel.value = prev;
    }
  }

  // -------------------- Paste Text & File Upload --------------------
  function renderPasteDocs() {
    const host = document.getElementById("paste-docs-list");
    host.innerHTML = state.pasteDocs
      .map(
        (doc, idx) => `
      <div class="paste-doc-card" data-doc-idx="${idx}">
        <div class="paste-doc-head">
          <input type="text" class="input input-sm paste-name" value="${esc(doc.name)}" placeholder="doc_${idx + 1}.txt" style="flex:1" />
          <button type="button" class="btn btn-sm btn-outline paste-remove" ${state.pasteDocs.length <= 1 ? "disabled" : ""}>✕</button>
        </div>
        <textarea class="paste-doc-text" placeholder="Paste any text, article, or server log lines here…">${esc(doc.content)}</textarea>
      </div>
    `
      )
      .join("");

    host.querySelectorAll(".paste-doc-card").forEach((card) => {
      const idx = Number(card.dataset.docIdx);
      card.querySelector(".paste-name").addEventListener("input", (e) => {
        state.pasteDocs[idx].name = e.target.value;
        state.stagedPasteDir = null;
        document.getElementById("paste-staged-badge").classList.add("hidden");
      });
      card.querySelector(".paste-doc-text").addEventListener("input", (e) => {
        state.pasteDocs[idx].content = e.target.value;
        state.stagedPasteDir = null;
        document.getElementById("paste-staged-badge").classList.add("hidden");
      });
      const rem = card.querySelector(".paste-remove");
      rem.addEventListener("click", () => {
        if (state.pasteDocs.length > 1) {
          state.pasteDocs.splice(idx, 1);
          state.stagedPasteDir = null;
          renderPasteDocs();
        }
      });
    });
  }

  async function stagePastedDocs() {
    const nonEmpty = state.pasteDocs.filter((d) => d.content && d.content.trim().length > 0);
    if (!nonEmpty.length) {
      throw new Error("Please enter text in at least one document before running.");
    }
    const resp = await fetch("/api/datasets/paste", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ docs: nonEmpty }),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || "Failed to stage pasted text.");
    state.stagedPasteDir = data.rel_dir;
    const badge = document.getElementById("paste-staged-badge");
    badge.textContent = `Staged ${data.files} file(s) (${formatBytes(data.total_bytes)}) → ${data.rel_dir}`;
    badge.classList.remove("hidden");
    loadSystemInfo();
    updateCliPreview();
    return data.rel_dir;
  }

  async function uploadSelectedFiles(fileList) {
    if (!fileList || fileList.length === 0) return;
    const form = new FormData();
    Array.from(fileList).forEach((f) => form.append("files", f));
    const badge = document.getElementById("upload-staged-badge");
    badge.textContent = "Uploading files…";
    badge.classList.remove("hidden");

    const resp = await fetch("/api/datasets/upload", { method: "POST", body: form });
    const data = await resp.json();
    if (!resp.ok) {
      badge.classList.add("hidden");
      alert(data.detail || "Upload failed");
      return;
    }
    state.stagedUploadDir = data.rel_dir;
    badge.textContent = `Uploaded ${data.files} file(s) (${formatBytes(data.total_bytes)}) → ${data.rel_dir}`;
    badge.classList.remove("hidden");
    loadSystemInfo();
    updateCliPreview();
  }

  // -------------------- Control Panel Wiring --------------------
  function syncControlsUI() {
    const isSeq = state.mode === "sequential";
    const isSweep = state.mode === "sweep";
    const faultOn = document.getElementById("inp-fault-enabled").checked;

    document.querySelectorAll("#worker-selector .pill-btn").forEach((btn) => {
      const w = Number(btn.dataset.workers);
      btn.disabled = isSeq || isSweep;
      btn.classList.toggle("active", w === state.workers);
    });

    const topo = document.getElementById("topo-badge");
    if (isSeq) topo.textContent = "1 process (Sequential)";
    else if (isSweep) topo.textContent = "Sweeps -n {2, 3, 5, 9}";
    else topo.textContent = `mpiexec -n ${state.workers + 1} (1M + ${state.workers}W)`;

    const faultCheckbox = document.getElementById("inp-fault-enabled");
    faultCheckbox.disabled = isSeq || isSweep;
    document.getElementById("fault-controls").classList.toggle("hidden", !faultOn || isSeq || isSweep);

    // Populate fail rank options 1..workers
    const failSel = document.getElementById("inp-fail-rank");
    const prevRank = Number(failSel.value || 1);
    const maxR = Math.max(1, state.workers);
    failSel.innerHTML = Array.from({ length: maxR }, (_, i) => {
      const r = i + 1;
      return `<option value="${r}">Worker Rank ${r}</option>`;
    }).join("");
    failSel.value = String(Math.min(prevRank, maxR));

    const combOn = document.getElementById("inp-combiner").checked;
    document.getElementById("lbl-combiner").textContent = combOn ? "Enabled (Skew)" : "Disabled (--no-combiner)";

    updateCliPreview();
  }

  function getActiveInputPreview() {
    if (state.inputMode === "synthetic") return "output/gui_runs/<id>/corpus";
    if (state.inputMode === "paste") return state.stagedPasteDir || "output/gui_uploads/paste_<id>";
    if (state.inputMode === "upload") return state.stagedUploadDir || "output/gui_uploads/upload_<id>";
    return document.getElementById("inp-existing-dir").value || "data/samples";
  }

  function updateCliPreview() {
    const inp = getActiveInputPreview();
    const splitVal = document.getElementById("inp-split-size").value;
    const splitArg = splitVal === "auto" ? "<auto>" : splitVal;
    const comb = document.getElementById("inp-combiner").checked;
    const faultOn = document.getElementById("inp-fault-enabled").checked;
    const failRank = document.getElementById("inp-fail-rank").value || "1";
    const failAfter = document.getElementById("inp-fail-after").value || "1";
    const timeout = document.getElementById("inp-timeout").value || "2.0";

    const seqCmd = `python baseline/run_sequential.py --job ${state.job} --input ${inp} --output out_seq.tsv --split-size ${splitArg}${comb ? " --use-combiner" : ""}`;
    const faultFlags = faultOn ? ` --fail-rank ${failRank} --fail-after ${failAfter} --timeout ${timeout}` : "";
    const mpiCmd = `mpiexec -n ${state.workers + 1} python mr_driver.py --job ${state.job} --input ${inp} --output out_mpi.tsv --split-size ${splitArg}${comb ? "" : " --no-combiner"}${faultFlags}`;

    const el = document.getElementById("cli-preview");
    if (state.mode === "sequential") el.textContent = seqCmd;
    else if (state.mode === "mpi") el.textContent = mpiCmd;
    else if (state.mode === "compare") el.textContent = `${seqCmd}  &&  ${mpiCmd}`;
    else el.textContent = `${seqCmd}  &&  mpiexec -n {2,3,5,9} python mr_driver.py --job ${state.job} ...`;
  }

  function initControls() {
    document.querySelectorAll("#mode-selector .seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.mode = btn.dataset.mode;
        document.querySelectorAll("#mode-selector .seg-btn").forEach((b) => b.classList.toggle("active", b === btn));
        syncControlsUI();
      });
    });

    document.querySelectorAll("#job-selector .seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.job = btn.dataset.job;
        document.querySelectorAll("#job-selector .seg-btn").forEach((b) => b.classList.toggle("active", b === btn));
        updateCliPreview();
      });
    });

    document.querySelectorAll("#input-mode-tabs .subtab").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.inputMode = btn.dataset.inputMode;
        document.querySelectorAll("#input-mode-tabs .subtab").forEach((b) => b.classList.toggle("active", b === btn));
        document.querySelectorAll(".input-pane").forEach((p) => {
          p.classList.toggle("active", p.id === `input-pane-${state.inputMode}`);
        });
        updateCliPreview();
      });
    });

    document.querySelectorAll("#worker-selector .pill-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.workers = Number(btn.dataset.workers);
        if (document.getElementById("inp-fault-enabled").checked && state.workers < 2) {
          state.workers = 2;
        }
        syncControlsUI();
      });
    });

    document.getElementById("inp-size-mb").addEventListener("input", (e) => {
      document.getElementById("val-size-mb").textContent = `${e.target.value} MiB`;
    });

    document.getElementById("inp-timeout").addEventListener("input", (e) => {
      document.getElementById("val-timeout").textContent = `${Number(e.target.value).toFixed(1)} s`;
      updateCliPreview();
    });

    document.getElementById("inp-fault-enabled").addEventListener("change", (e) => {
      if (e.target.checked && state.workers < 2) {
        state.workers = 4;
      }
      syncControlsUI();
    });

    ["inp-split-size", "inp-combiner", "inp-fail-rank", "inp-fail-after", "inp-existing-dir"].forEach((id) => {
      document.getElementById(id).addEventListener("change", syncControlsUI);
    });

    // Paste docs defaults
    state.pasteDocs = SAMPLE_ARTICLES.map((d) => ({ ...d }));
    renderPasteDocs();

    document.getElementById("btn-sample-articles").addEventListener("click", () => {
      state.pasteDocs = SAMPLE_ARTICLES.map((d) => ({ ...d }));
      state.stagedPasteDir = null;
      document.getElementById("paste-staged-badge").classList.add("hidden");
      renderPasteDocs();
    });

    document.getElementById("btn-sample-nasa").addEventListener("click", () => {
      state.pasteDocs = SAMPLE_NASA_LOGS.map((d) => ({ ...d }));
      state.stagedPasteDir = null;
      document.getElementById("paste-staged-badge").classList.add("hidden");
      renderPasteDocs();
    });

    document.getElementById("btn-add-paste-doc").addEventListener("click", () => {
      state.pasteDocs.push({ name: `doc_${state.pasteDocs.length + 1}.txt`, content: "" });
      state.stagedPasteDir = null;
      renderPasteDocs();
    });

    document.getElementById("btn-stage-paste").addEventListener("click", async () => {
      try {
        await stagePastedDocs();
      } catch (err) {
        alert(err.message);
      }
    });

    // Upload drag-and-drop + picker
    const dropzone = document.getElementById("upload-dropzone");
    const fileInput = document.getElementById("inp-file-upload");
    fileInput.addEventListener("change", (e) => uploadSelectedFiles(e.target.files));
    dropzone.addEventListener("dragover", (e) => {
      e.preventDefault();
      dropzone.classList.add("dragover");
    });
    dropzone.addEventListener("dragleave", () => dropzone.classList.remove("dragover"));
    dropzone.addEventListener("drop", (e) => {
      e.preventDefault();
      dropzone.classList.remove("dragover");
      uploadSelectedFiles(e.dataTransfer.files);
    });

    document.getElementById("btn-refresh-datasets").addEventListener("click", loadSystemInfo);
    document.getElementById("btn-fetch-dataset").addEventListener("click", startDatasetFetch);

    // Scaling chart metric toggle
    document.querySelectorAll("#scaling-metric-toggle .seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.scalingMetric = btn.dataset.metric;
        document.querySelectorAll("#scaling-metric-toggle .seg-btn").forEach((b) => b.classList.toggle("active", b === btn));
        document.getElementById("scaling-chart-title").textContent =
          state.scalingMetric === "speedup"
            ? "Speedup Sₚ vs. Worker Count"
            : "Parallel Efficiency Eₚ (%) vs. Worker Count";
        window.MRCharts.renderScalingChart(document.getElementById("chart-scaling"), state.runs, state.scalingMetric);
      });
    });

    // Primary buttons
    document.getElementById("btn-prof-demo").addEventListener("click", () => launchRun(true));
    document.getElementById("btn-run").addEventListener("click", () => launchRun(false));
    document.getElementById("btn-stop").addEventListener("click", stopActiveRun);
    document.getElementById("btn-reset").addEventListener("click", resetDashboard);

    document.getElementById("btn-copy-logs").addEventListener("click", () => {
      const txt = `${document.getElementById("raw-commands").textContent}\n\n${document.getElementById("raw-console").textContent}`;
      navigator.clipboard?.writeText(txt);
    });

    syncControlsUI();
  }

  // -------------------- Run Execution & Live Dashboard --------------------
  function setRunningUI(running) {
    document.getElementById("btn-run").classList.toggle("hidden", running);
    document.getElementById("btn-stop").classList.toggle("hidden", !running);
    document.getElementById("btn-prof-demo").disabled = running;
    document.getElementById("btn-fetch-dataset").disabled = running;
  }

  function setPhaseBanner(pillClass, pillText, message) {
    const pill = document.getElementById("phase-pill");
    pill.className = `phase-pill ${pillClass}`;
    pill.textContent = pillText;
    document.getElementById("status-message").textContent = message;
  }

  function resetDashboard() {
    if (state.activeEventSource) {
      state.activeEventSource.close();
      state.activeEventSource = null;
    }
    state.runs = [];
    state.verifications = [];
    state.commands = [];
    state.logLines = [];
    state.latestMetrics = null;
    state.outputPath = null;
    state.outputPage = 1;

    setPhaseBanner("phase-idle", "Idle", 'Configure parameters or click "Run Full Professor Demo" to begin.');
    const vb = document.getElementById("verify-badge");
    vb.className = "verify-badge verify-neutral";
    vb.textContent = "Equivalence: Not checked yet";

    document.getElementById("kpi-speedup").textContent = "—";
    document.getElementById("kpi-speedup-sub").textContent = "Run Compare or Sweep";
    document.getElementById("kpi-efficiency").textContent = "—";
    document.getElementById("kpi-efficiency-sub").textContent = "Sₚ / worker count p";
    document.getElementById("kpi-comm-ratio").textContent = "—";
    document.getElementById("kpi-comm-sub").textContent = "T_comm / T_comp across workers";
    document.getElementById("kpi-fault").textContent = "—";
    document.getElementById("kpi-fault-sub").textContent = "Heartbeat timeout & re-dispatch";
    document.getElementById("corpus-info-tag").textContent = "No active corpus";

    renderDashboardVisuals();
    resetOutputExplorer();
    updateRawLogsDrawer();
  }

  function resetOutputExplorer() {
    document.getElementById("output-summary-line").textContent =
      "Run any job to inspect and search the final emitted key–value pairs.";
    document.getElementById("out-search").value = "";
    document.getElementById("out-search").disabled = true;
    document.getElementById("out-sort").disabled = true;
    document.getElementById("btn-out-prev").disabled = true;
    document.getElementById("btn-out-next").disabled = true;
    document.getElementById("out-page-info").textContent = "Page 1 / 1";
    const dl = document.getElementById("btn-download-tsv");
    dl.classList.add("disabled");
    dl.setAttribute("href", "#");
    document.getElementById("chart-top-results").innerHTML = `<div class="empty-state">Waiting for output TSV…</div>`;
    document.querySelector("#output-tsv-table tbody").innerHTML =
      `<tr><td colspan="3" class="muted-cell">No output loaded.</td></tr>`;
  }

  function updateRawLogsDrawer() {
    document.getElementById("raw-commands").textContent = state.commands.length
      ? state.commands.join("\n")
      : "No commands executed yet.";
    document.getElementById("raw-console").textContent = state.logLines.length
      ? state.logLines.join("\n")
      : "Waiting for run…";
    document.getElementById("log-count-badge").textContent = `${state.logLines.length} lines`;
    document.getElementById("raw-json").textContent = state.latestMetrics
      ? JSON.stringify(state.latestMetrics, null, 2)
      : "{}";
  }

  function updateKpisAndTable() {
    const mpiRuns = state.runs.filter((r) => r.engine === "mpi");
    const healthyMpi = mpiRuns.filter((r) => !r.fault_injected);
    const bestMpi = healthyMpi.length ? healthyMpi[healthyMpi.length - 1] : mpiRuns[mpiRuns.length - 1];
    const faultRun = [...mpiRuns].reverse().find((r) => r.fault_injected || (r.failed_ranks && r.failed_ranks.length > 0));

    if (bestMpi && bestMpi.speedup_sp != null) {
      document.getElementById("kpi-speedup").textContent = `${Number(bestMpi.speedup_sp).toFixed(2)}×`;
      document.getElementById("kpi-speedup-sub").textContent = `${bestMpi.workers}W (${Number(bestMpi.total_seconds).toFixed(3)}s)`;
      document.getElementById("kpi-efficiency").textContent = `${(Number(bestMpi.efficiency_ep) * 100).toFixed(1)}%`;
      document.getElementById("kpi-efficiency-sub").textContent = `At ${bestMpi.workers} MPI worker${bestMpi.workers > 1 ? "s" : ""}`;
    } else if (state.runs.length === 1) {
      const r = state.runs[0];
      document.getElementById("kpi-speedup").textContent = `${Number(r.total_seconds).toFixed(3)}s`;
      document.getElementById("kpi-speedup-sub").textContent = `${r.engine.toUpperCase()} (${r.workers}W)`;
    }

    if (bestMpi) {
      document.getElementById("kpi-comm-ratio").textContent = Number(bestMpi.comm_comp_ratio || 0).toFixed(4);
      document.getElementById("kpi-comm-sub").textContent =
        `Comp ${Number(bestMpi.comp_seconds).toFixed(2)}s · Comm ${Number(bestMpi.comm_seconds).toFixed(3)}s`;
    }

    if (faultRun) {
      const ranks = faultRun.failed_ranks && faultRun.failed_ranks.length ? faultRun.failed_ranks.join(", ") : "None";
      document.getElementById("kpi-fault").textContent = `Recovered`;
      document.getElementById("kpi-fault-sub").textContent =
        `Failed Rank [${ranks}] · ${faultRun.redispatched_tasks} re-dispatched (${Number(faultRun.recovery_seconds).toFixed(3)}s)`;
    } else if (mpiRuns.length) {
      document.getElementById("kpi-fault").textContent = "Healthy";
      document.getElementById("kpi-fault-sub").textContent = "0 failed ranks · 0 re-dispatches";
    }

    const tbody = document.querySelector("#session-runs-table tbody");
    if (!state.runs.length) {
      tbody.innerHTML = `<tr><td colspan="10" class="muted-cell">No runs recorded yet.</td></tr>`;
      return;
    }

    tbody.innerHTML = state.runs
      .map((r) => {
        const sp = r.speedup_sp != null ? `${Number(r.speedup_sp).toFixed(2)}×` : "—";
        const ep = r.efficiency_ep != null ? `${(Number(r.efficiency_ep) * 100).toFixed(1)}%` : "—";
        const ratio = r.engine === "mpi" ? Number(r.comm_comp_ratio || 0).toFixed(4) : "0.0000";
        return `
          <tr>
            <td><strong>${esc(r.label || r.engine)}</strong></td>
            <td>${r.workers}</td>
            <td>${r.num_splits}</td>
            <td><strong>${Number(r.total_seconds).toFixed(4)}</strong></td>
            <td>${Number(r.map_seconds).toFixed(4)}</td>
            <td>${Number(r.shuffle_seconds).toFixed(4)}</td>
            <td>${Number(r.reduce_seconds).toFixed(4)}</td>
            <td>${sp}</td>
            <td>${ep}</td>
            <td><code>${ratio}</code></td>
          </tr>`;
      })
      .join("");
  }

  function renderDashboardVisuals() {
    window.MRCharts.renderExecutionBarChart(document.getElementById("chart-exec-time"), state.runs);
    window.MRCharts.renderScalingChart(document.getElementById("chart-scaling"), state.runs, state.scalingMetric);
    window.MRCharts.renderCommCompChart(document.getElementById("chart-comm-comp"), state.runs);
    updateKpisAndTable();
  }

  async function launchRun(isProfessorDemo) {
    if (state.activeRunId) return;

    let inputMode = isProfessorDemo ? "synthetic" : state.inputMode;
    let inputDir = null;

    try {
      if (!isProfessorDemo) {
        if (inputMode === "paste") {
          inputDir = state.stagedPasteDir || (await stagePastedDocs());
        } else if (inputMode === "upload") {
          if (!state.stagedUploadDir) throw new Error("Please upload files first.");
          inputDir = state.stagedUploadDir;
        } else if (inputMode === "existing") {
          inputDir = document.getElementById("inp-existing-dir").value;
          if (!inputDir) throw new Error("Please select an existing dataset folder.");
        }
      }
    } catch (err) {
      alert(err.message);
      return;
    }

    resetDashboard();
    setRunningUI(true);
    setPhaseBanner("phase-running", "Starting", isProfessorDemo ? "Launching Full Professor Demo…" : "Launching experiment…");

    const splitVal = document.getElementById("inp-split-size").value;
    const payload = isProfessorDemo
      ? {
          mode: "demo",
          job: state.job,
          input_mode: "synthetic",
          size_mb: Number(document.getElementById("inp-size-mb").value || 6),
          num_docs: Number(document.getElementById("inp-num-docs").value || 16),
          seed: Number(document.getElementById("inp-seed").value || 42),
          workers: 4,
          split_size: splitVal,
          use_combiner: document.getElementById("inp-combiner").checked,
          fault_injection: true,
          fail_rank: 1,
          fail_after: 1,
          timeout: 2.0,
        }
      : {
          mode: state.mode,
          job: state.job,
          input_mode: inputMode,
          input_dir: inputDir,
          size_mb: Number(document.getElementById("inp-size-mb").value || 6),
          num_docs: Number(document.getElementById("inp-num-docs").value || 16),
          seed: Number(document.getElementById("inp-seed").value || 42),
          workers: state.workers,
          split_size: splitVal,
          use_combiner: document.getElementById("inp-combiner").checked,
          fault_injection: document.getElementById("inp-fault-enabled").checked,
          fail_rank: Number(document.getElementById("inp-fail-rank").value || 1),
          fail_after: Number(document.getElementById("inp-fail-after").value || 1),
          timeout: Number(document.getElementById("inp-timeout").value || 2.0),
        };

    try {
      const resp = await fetch("/api/runs/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data.detail || "Failed to start run");
      state.activeRunId = data.run_id;
      subscribeRunEvents(data.run_id);
    } catch (err) {
      setRunningUI(false);
      setPhaseBanner("phase-err", "Error", err.message);
    }
  }

  function subscribeRunEvents(runId, onDatasetReady) {
    const es = new EventSource(`/api/runs/${encodeURIComponent(runId)}/events`);
    state.activeEventSource = es;

    es.addEventListener("phase", (ev) => {
      const d = JSON.parse(ev.data);
      setPhaseBanner("phase-running", d.phase, d.message);
    });

    es.addEventListener("input_ready", (ev) => {
      const d = JSON.parse(ev.data);
      document.getElementById("corpus-info-tag").textContent =
        `${d.files} file(s) · ${formatBytes(d.total_bytes)} · split ${formatBytes(d.split_size)}`;
    });

    es.addEventListener("command", (ev) => {
      const d = JSON.parse(ev.data);
      state.commands.push(`[${d.label}] ${d.cmd}`);
      updateRawLogsDrawer();
    });

    es.addEventListener("log", (ev) => {
      const d = JSON.parse(ev.data);
      state.logLines.push(`[${d.label}] ${d.line}`);
      updateRawLogsDrawer();
    });

    es.addEventListener("run_result", (ev) => {
      const d = JSON.parse(ev.data);
      state.runs.push(d.result);
      state.latestMetrics = d.result;
      renderDashboardVisuals();
      updateRawLogsDrawer();
    });

    es.addEventListener("verification", (ev) => {
      const d = JSON.parse(ev.data);
      state.verifications.push(d);
      const vb = document.getElementById("verify-badge");
      const allOk = state.verifications.every((v) => v.ok);
      if (allOk) {
        vb.className = "verify-badge verify-pass";
        vb.textContent = `Equivalence: [PASS] Byte-Identical (${state.verifications.length} checked)`;
      } else {
        vb.className = "verify-badge verify-fail";
        vb.textContent = `Equivalence: [FAIL] Mismatch detected`;
      }
    });

    es.addEventListener("output_ready", (ev) => {
      const d = JSON.parse(ev.data);
      state.outputPath = d.path;
      state.outputPage = 1;
      queryOutputExplorer();
    });

    es.addEventListener("dataset_ready", (ev) => {
      const d = JSON.parse(ev.data);
      if (d.datasets) populateDatasetsDropdown(d.datasets);
      const sel = document.getElementById("inp-existing-dir");
      if (d.path) sel.value = d.path;
      if (onDatasetReady) onDatasetReady(d);
    });

    es.addEventListener("error", (ev) => {
      if (ev.data) {
        const d = JSON.parse(ev.data);
        setPhaseBanner("phase-err", "Failed", d.message || "Execution failed.");
      }
    });

    es.addEventListener("done", (ev) => {
      const d = JSON.parse(ev.data);
      es.close();
      state.activeEventSource = null;
      state.activeRunId = null;
      setRunningUI(false);
      if (d.status === "completed") {
        setPhaseBanner("phase-ok", "Completed", "Execution and verification finished cleanly.");
      } else if (d.status === "stopped") {
        setPhaseBanner("phase-idle", "Stopped", "Run stopped by user.");
      }
    });
  }

  async function stopActiveRun() {
    if (!state.activeRunId) return;
    await fetch(`/api/runs/${encodeURIComponent(state.activeRunId)}/stop`, { method: "POST" });
  }

  async function startDatasetFetch() {
    if (state.activeRunId) return;
    const source = document.getElementById("fetch-source").value;
    const sizeMb = Number(document.getElementById("fetch-size-mb").value || 20);

    resetDashboard();
    setRunningUI(true);
    setPhaseBanner("phase-running", "Dataset", `Preparing ${source} dataset (${sizeMb} MiB)…`);

    try {
      const resp = await fetch("/api/datasets/fetch", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ source, size_mb: sizeMb, num_docs: 32, seed: 42 }),
      });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data.detail || "Dataset fetch failed");
      state.activeRunId = data.run_id;
      subscribeRunEvents(data.run_id, (ds) => {
        setPhaseBanner("phase-ok", "Dataset Ready", `Prepared ${ds.files} files (${formatBytes(ds.total_bytes)}) in ${ds.path}`);
      });
    } catch (err) {
      setRunningUI(false);
      setPhaseBanner("phase-err", "Failed", err.message);
    }
  }

  // -------------------- Output Explorer --------------------
  async function queryOutputExplorer() {
    if (!state.outputPath) return;
    const searchEl = document.getElementById("out-search");
    const sortEl = document.getElementById("out-sort");
    searchEl.disabled = false;
    sortEl.disabled = false;

    const dl = document.getElementById("btn-download-tsv");
    dl.classList.remove("disabled");
    dl.setAttribute("href", `/api/outputs/download?path=${encodeURIComponent(state.outputPath)}`);

    const qs = new URLSearchParams({
      path: state.outputPath,
      search: state.outputSearch,
      sort: state.outputSort,
      page: String(state.outputPage),
      page_size: "15",
    });

    const resp = await fetch(`/api/outputs/query?${qs.toString()}`);
    if (!resp.ok) return;
    const data = await resp.json();

    const unitLabel = data.is_numeric_count ? "total token occurrences" : "total doc postings";
    document.getElementById("output-summary-line").textContent =
      `${data.total_keys.toLocaleString()} unique keys · ${data.total_score.toLocaleString()} ${unitLabel} (${data.path})`;

    window.MRCharts.renderTopResultsChart(document.getElementById("chart-top-results"), data.top_items);

    const tbody = document.querySelector("#output-tsv-table tbody");
    if (!data.rows.length) {
      tbody.innerHTML = `<tr><td colspan="3" class="muted-cell">No matching keys found.</td></tr>`;
    } else {
      const startRank = (data.page - 1) * data.page_size + 1;
      tbody.innerHTML = data.rows
        .map(
          (row, idx) => `
          <tr>
            <td>${startRank + idx}</td>
            <td><code>${esc(row.key)}</code></td>
            <td><code style="word-break:break-all">${esc(row.value)}</code></td>
          </tr>`
        )
        .join("");
    }

    document.getElementById("out-page-info").textContent =
      `Page ${data.page} / ${data.total_pages} (${data.filtered_keys.toLocaleString()} matching)`;
    document.getElementById("btn-out-prev").disabled = data.page <= 1;
    document.getElementById("btn-out-next").disabled = data.page >= data.total_pages;
  }

  function initOutputExplorer() {
    let timer = null;
    document.getElementById("out-search").addEventListener("input", (e) => {
      state.outputSearch = e.target.value;
      state.outputPage = 1;
      clearTimeout(timer);
      timer = setTimeout(queryOutputExplorer, 180);
    });
    document.getElementById("out-sort").addEventListener("change", (e) => {
      state.outputSort = e.target.value;
      state.outputPage = 1;
      queryOutputExplorer();
    });
    document.getElementById("btn-out-prev").addEventListener("click", () => {
      if (state.outputPage > 1) {
        state.outputPage -= 1;
        queryOutputExplorer();
      }
    });
    document.getElementById("btn-out-next").addEventListener("click", () => {
      state.outputPage += 1;
      queryOutputExplorer();
    });
  }

  // -------------------- Automated Test Suite Tab --------------------
  function renderTestLists() {
    ["test_splitter", "test_jobs", "test_mpi"].forEach((mod) => {
      const ul = document.getElementById(`tests-list-${mod}`);
      const items = state.testCasesByMod[mod] || [];
      if (!items.length) {
        ul.innerHTML = `<li class="muted-text">${state.activeTestRunId ? "Running…" : 'Click "Run All 14 Tests" to execute.'}</li>`;
        return;
      }
      ul.innerHTML = items
        .map((t) => {
          const badgeCls = t.status === "passed" ? "badge-ok" : t.status === "skipped" ? "badge-wait" : "badge-fail";
          return `<li class="test-item"><span class="test-name">${esc(t.name)}</span><span class="badge ${badgeCls}">${esc(t.status)}</span></li>`;
        })
        .join("");
    });
  }

  async function startTestSuite() {
    if (state.activeTestRunId) return;
    state.testLogLines = [];
    state.testCasesByMod = { test_splitter: [], test_jobs: [], test_mpi: [] };
    document.getElementById("test-kpi-status").textContent = "Running…";
    document.getElementById("test-kpi-passed").textContent = "0";
    document.getElementById("test-kpi-failed").textContent = "0";
    document.getElementById("test-kpi-time").textContent = "…";
    document.getElementById("test-raw-console").textContent = "Starting unittest discovery…";
    document.getElementById("test-log-count").textContent = "0 lines";
    document.getElementById("btn-run-tests").classList.add("hidden");
    document.getElementById("btn-stop-tests").classList.remove("hidden");

    const resp = await fetch("/api/tests/start", { method: "POST" });
    const data = await resp.json();
    state.activeTestRunId = data.test_run_id;
    renderTestLists();

    const es = new EventSource(`/api/tests/${encodeURIComponent(data.test_run_id)}/events`);
    state.activeTestEs = es;
    let passedCount = 0;
    let failedCount = 0;

    es.addEventListener("log", (ev) => {
      const d = JSON.parse(ev.data);
      state.testLogLines.push(d.line);
      document.getElementById("test-raw-console").textContent = state.testLogLines.join("\n");
      document.getElementById("test-log-count").textContent = `${state.testLogLines.length} lines`;
    });

    es.addEventListener("test_case", (ev) => {
      const d = JSON.parse(ev.data);
      if (state.testCasesByMod[d.module]) {
        state.testCasesByMod[d.module].push(d);
      }
      if (d.status === "passed") passedCount += 1;
      else if (d.status === "failed" || d.status === "error") failedCount += 1;
      document.getElementById("test-kpi-passed").textContent = String(passedCount);
      document.getElementById("test-kpi-failed").textContent = String(failedCount);
      renderTestLists();
    });

    es.addEventListener("test_summary", (ev) => {
      const d = JSON.parse(ev.data);
      const statusEl = document.getElementById("test-kpi-status");
      statusEl.textContent = d.ok ? `PASS (${d.passed}/${d.total})` : `FAIL (${d.failed + d.errors})`;
      statusEl.className = `kpi-value ${d.ok ? "text-ok" : "text-err"}`;
      document.getElementById("test-kpi-passed").textContent = String(d.passed);
      document.getElementById("test-kpi-failed").textContent = String(d.failed + d.errors);
      document.getElementById("test-kpi-time").textContent = `${Number(d.duration_seconds).toFixed(2)}s`;
    });

    es.addEventListener("done", (ev) => {
      const d = JSON.parse(ev.data);
      es.close();
      state.activeTestEs = null;
      state.activeTestRunId = null;
      document.getElementById("btn-run-tests").classList.remove("hidden");
      document.getElementById("btn-stop-tests").classList.add("hidden");
      if (d.status === "stopped") {
        document.getElementById("test-kpi-status").textContent = "Stopped";
      }
    });
  }

  function initTestTab() {
    document.getElementById("btn-run-tests").addEventListener("click", startTestSuite);
    document.getElementById("btn-stop-tests").addEventListener("click", async () => {
      if (state.activeTestRunId) {
        await fetch(`/api/tests/${encodeURIComponent(state.activeTestRunId)}/stop`, { method: "POST" });
      }
    });
  }

  // -------------------- Saved Benchmarks Tab --------------------
  function buildHtmlTable(rows, columns) {
    if (!rows || !rows.length) return `<div class="empty-state">No rows found.</div>`;
    const thead = columns.map((c) => `<th>${esc(c.label)}</th>`).join("");
    const tbody = rows
      .map(
        (r) =>
          `<tr>${columns
            .map((c) => {
              const raw = r[c.key] ?? "";
              const val = c.fmt ? c.fmt(raw, r) : raw;
              return `<td>${esc(val)}</td>`;
            })
            .join("")}</tr>`
      )
      .join("");
    return `<div class="table-wrap"><table class="data-table"><thead><tr>${thead}</tr></thead><tbody>${tbody}</tbody></table></div>`;
  }

  function fmtNum(digits) {
    return (v) => {
      if (v === "" || v == null) return "—";
      const n = Number(v);
      return Number.isFinite(n) ? n.toFixed(digits) : v;
    };
  }

  async function loadBenchmarks() {
    try {
      const resp = await fetch("/api/benchmarks/summary");
      const data = await resp.json();
      state.benchmarksLoaded = true;

      document.getElementById("bench-content-strong").innerHTML = buildHtmlTable(data.strong, [
        { key: "job", label: "Job" },
        { key: "engine", label: "Engine" },
        { key: "mpi_procs", label: "-n" },
        { key: "workers", label: "Workers p" },
        { key: "num_splits", label: "Splits" },
        { key: "total_seconds", label: "Total (s)", fmt: fmtNum(4) },
        { key: "map_seconds", label: "Map (s)", fmt: fmtNum(4) },
        { key: "shuffle_seconds", label: "Shuffle (s)", fmt: fmtNum(4) },
        { key: "reduce_seconds", label: "Reduce (s)", fmt: fmtNum(4) },
        { key: "speedup_sp", label: "Speedup Sp", fmt: (v) => `${Number(v).toFixed(3)}x` },
        { key: "efficiency_ep", label: "Efficiency Ep", fmt: (v) => `${(Number(v) * 100).toFixed(1)}%` },
        { key: "comm_comp_ratio", label: "Tcomm / Tcomp", fmt: fmtNum(4) },
        { key: "karp_flatt_e", label: "Karp-Flatt e", fmt: fmtNum(4) },
      ]);

      document.getElementById("bench-content-weak").innerHTML = buildHtmlTable(data.weak, [
        { key: "job", label: "Job" },
        { key: "engine", label: "Engine" },
        { key: "workers", label: "Workers p" },
        { key: "target_size_mb", label: "Size (MiB)" },
        { key: "num_splits", label: "Splits" },
        { key: "total_seconds", label: "Total (s)", fmt: fmtNum(4) },
        { key: "weak_efficiency_mpi", label: "Weak Eff (vs MPI 1W)", fmt: (v) => `${(Number(v) * 100).toFixed(1)}%` },
        { key: "scaled_speedup_mpi", label: "Gustafson Speedup", fmt: (v) => `${Number(v).toFixed(3)}x` },
        { key: "throughput_mb_s", label: "Throughput (MiB/s)", fmt: fmtNum(2) },
        { key: "comm_comp_ratio", label: "Tcomm / Tcomp", fmt: fmtNum(4) },
      ]);

      document.getElementById("bench-content-fault").innerHTML = buildHtmlTable(data.fault, [
        { key: "job", label: "Job" },
        { key: "workers", label: "Initial Workers" },
        { key: "mode", label: "Mode" },
        { key: "failed_ranks_str", label: "Failed Rank(s)", fmt: (v) => v || "None" },
        { key: "redispatched_tasks", label: "Re-dispatched" },
        { key: "total_seconds", label: "Total (s)", fmt: fmtNum(4) },
        { key: "recovery_seconds", label: "Re-dispatch (s)", fmt: fmtNum(4) },
        { key: "overhead_seconds", label: "Wall ΔT (s)", fmt: fmtNum(4) },
        { key: "overhead_pct", label: "Overhead %", fmt: (v) => `${Number(v).toFixed(1)}%` },
      ]);

      document.getElementById("bench-content-profile").innerHTML = buildHtmlTable((data.profile || []).slice(0, 45), [
        { key: "job", label: "Job" },
        { key: "role", label: "Role" },
        { key: "rank", label: "Rank" },
        { key: "func_rank", label: "#" },
        { key: "module", label: "Module" },
        { key: "function", label: "Function" },
        { key: "ncalls", label: "Calls" },
        { key: "tottime", label: "TotTime (s)", fmt: fmtNum(4) },
        { key: "pct_tottime", label: "% Time", fmt: (v) => `${Number(v).toFixed(1)}%` },
      ]);

      const plotsEl = document.getElementById("bench-content-plots");
      plotsEl.innerHTML = `<div class="plots-grid">${(data.plots || [])
        .map(
          (p) => `
          <div class="plot-card" data-url="${esc(p.url)}" data-title="${esc(p.title)}">
            <div class="plot-card-title">${esc(p.title)}</div>
            <img src="${esc(p.url)}" alt="${esc(p.title)}" loading="lazy" />
          </div>`
        )
        .join("")}</div>`;

      plotsEl.querySelectorAll(".plot-card").forEach((card) => {
        card.addEventListener("click", () => {
          document.getElementById("modal-title").textContent = card.dataset.title;
          document.getElementById("modal-img").src = card.dataset.url;
          document.getElementById("plot-modal").classList.remove("hidden");
        });
      });
    } catch (err) {
      document.getElementById("bench-content-strong").innerHTML =
        `<div class="empty-state">Failed to load saved benchmarks: ${esc(err.message)}</div>`;
    }
  }

  function initBenchmarksTab() {
    document.querySelectorAll("#bench-subtabs .subtab").forEach((btn) => {
      btn.addEventListener("click", () => {
        const sub = btn.dataset.benchTab;
        document.querySelectorAll("#bench-subtabs .subtab").forEach((b) => b.classList.toggle("active", b === btn));
        document.querySelectorAll(".bench-pane").forEach((p) => {
          p.classList.toggle("active", p.id === `bench-content-${sub}`);
        });
      });
    });

    const modal = document.getElementById("plot-modal");
    document.getElementById("modal-close-btn").addEventListener("click", () => modal.classList.add("hidden"));
    document.getElementById("modal-close-bg").addEventListener("click", () => modal.classList.add("hidden"));
  }

  // -------------------- Boot --------------------
  document.addEventListener("DOMContentLoaded", () => {
    initTabs();
    initControls();
    initOutputExplorer();
    initTestTab();
    initBenchmarksTab();
    window.MRExplainer.initExplainer();
    loadSystemInfo();
  });
})();
