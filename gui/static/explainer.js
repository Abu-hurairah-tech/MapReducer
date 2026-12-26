(function (global) {
  "use strict";

  const STEPS = [
    {
      num: 1,
      title: "Zero-Copy Line Splitting",
      shortFile: "mapreduce/splitter.py",
      file: "mapreduce/splitter.py",
      start: 47,
      end: 95,
      summary:
        "Before any worker runs, the framework slices input files into line-aligned byte ranges [start, end) without copying or loading the 500 MB–2 GB corpus into one memory buffer.",
      when: "Executed once at job startup on Rank 0 (Master) in make_splits(), then lazily streamed on each Worker inside read_split().",
      why: "Prevents splitting a word or line across two workers and keeps memory overhead near zero during planning.",
      design:
        "If start > 0, read_split seeks to start - 1 and discards one partial readline(). Every line whose first byte is in [start, end) belongs strictly to that split—guaranteeing every line is read exactly once.",
    },
    {
      num: 2,
      title: "Master Queue & Non-Blocking Dispatch",
      shortFile: "mapreduce/master.py",
      file: "mapreduce/master.py",
      start: 131,
      end: 183,
      summary:
        "MPI Rank 0 acts as the Master coordinator. It holds all InputSplits in a dynamic work queue and sends tasks asynchronously to idle workers using MPI non-blocking isend().",
      when: "Runs throughout Master.run_map_phase() until every split ID is recorded in the completed ledger.",
      why: "Dynamic scheduling prevents stragglers (like slower E-cores or uneven lines) from leaving fast workers idle, while Iprobe polling keeps Rank 0 responsive without threads.",
      design:
        "Rank 0 tracks two ledgers—in_flight (assigned tasks) and completed (acknowledged tasks)—and loops over _dispatch_available(), _poll_messages(), and _check_timeouts().",
    },
    {
      num: 3,
      title: "Parallel Map & Skew Combiner",
      shortFile: "mapreduce/worker.py",
      file: "mapreduce/worker.py",
      start: 96,
      end: 151,
      summary:
        "Worker OS processes (Ranks 1..N−1) tokenize their assigned splits in parallel (bypassing Python's GIL) and optionally pre-aggregate local pairs using a map-side Combiner.",
      when: "Runs on each Worker inside Worker.execute_map_task() as soon as a MapTask message arrives on TAG_TASK.",
      why: "Handles Zipfian word-frequency skew (e.g. 'the', 'of') locally on each worker before network/IPC shuffle, drastically shrinking Alltoallv payload sizes.",
      design:
        "Results are stored in worker RAM keyed by task_id (self.task_outputs[task.task_id]) so a worker only ships accepted tasks during Shuffle.",
    },
    {
      num: 4,
      title: "Heartbeat & Dual-Ledger Fault Recovery",
      shortFile: "mapreduce/master.py",
      file: "mapreduce/master.py",
      start: 184,
      end: 227,
      summary:
        "Workers emit periodic Heartbeat messages during Map. If a worker goes silent past timeout τ, the Master excludes it and re-dispatches its tasks to surviving ranks.",
      when: "Workers call _maybe_send_heartbeat() every 1,024 records (0.5s interval); Master runs _check_timeouts() each poll iteration.",
      why: "Standard MPI aborts the whole communicator if a process crashes, so fail-silent fault injection (--fail-rank / --fail-after) validates resilience cleanly.",
      design:
        "Crucial insight: because intermediate Map outputs live in volatile worker RAM, _handle_worker_failure() re-queues BOTH in-flight AND previously completed tasks of the failed rank, and ShufflePlan.accepted prevents duplicate counting.",
    },
    {
      num: 5,
      title: "Hash-Partitioned Alltoallv Shuffle",
      shortFile: "mapreduce/worker.py",
      file: "mapreduce/worker.py",
      start: 179,
      end: 237,
      summary:
        "Survivors form a clean sub-communicator via comm.Create_group(), bucket intermediate keys using deterministic CRC32 hash(key) % R, and exchange byte buffers with MPI Alltoallv.",
      when: "Triggered after Master.run_map_phase() finishes and broadcasts ShufflePlan(alive, accepted) on TAG_CONTROL.",
      why: "Python's built-in hash() uses a random per-process PYTHONHASHSEED, so different MPI processes would route the same key to different reducers; zlib.crc32() guarantees agreement.",
      design:
        "Using MPI.Comm.Create_group() over [MASTER] + alive ranks guarantees collective Alltoall / Alltoallv never deadlocks waiting on a failed silent rank.",
    },
    {
      num: 6,
      title: "Reduce, Gather & Baseline Verification",
      shortFile: "mapreduce/master.py",
      file: "mapreduce/master.py",
      start: 287,
      end: 324,
      summary:
        "Each surviving worker runs its Reducer over its received key partition, gathers final (key, value) pairs + timing stats to Rank 0, and writes sorted TSV output identical to the sequential baseline.",
      when: "Runs at the end of run_shuffle_and_reduce(), followed by shutdown_workers() and write_output() (plus verify_output.py validation).",
      why: "Sorting keys on write ensures parallel MPI output is byte-for-byte identical to single-process sequential execution regardless of worker count or fault recovery.",
      design:
        "Workers measure user computation (comp_seconds) separately from MPI serialization/transport (comm_seconds) so the GUI can display exact T_comm / T_comp ratios.",
    },
  ];

  let activeIndex = 0;

  function renderPipeline(container) {
    container.innerHTML = STEPS.map(
      (s, i) => `
      <button type="button" class="pipe-node ${i === activeIndex ? "active" : ""}" data-step-idx="${i}">
        <div class="pipe-num">Step ${s.num}</div>
        <div class="pipe-title">${s.title}</div>
        <div class="pipe-file">${s.shortFile}</div>
      </button>
    `
    ).join("");

    container.querySelectorAll(".pipe-node").forEach((btn) => {
      btn.addEventListener("click", () => {
        selectStep(Number(btn.dataset.stepIdx));
      });
    });
  }

  async function selectStep(idx) {
    activeIndex = Math.max(0, Math.min(STEPS.length - 1, idx));
    const step = STEPS[activeIndex];

    const diagram = document.getElementById("pipeline-diagram");
    if (diagram) {
      diagram.querySelectorAll(".pipe-node").forEach((el, i) => {
        el.classList.toggle("active", i === activeIndex);
      });
    }

    document.getElementById("step-counter").textContent = `Step ${step.num} of ${STEPS.length}`;
    document.getElementById("exp-step-num").textContent = `Step ${step.num}`;
    document.getElementById("exp-step-file").textContent = step.file;
    document.getElementById("exp-step-title").textContent = step.title;
    document.getElementById("exp-step-summary").textContent = step.summary;
    document.getElementById("exp-step-when").textContent = step.when;
    document.getElementById("exp-step-why").textContent = step.why;
    document.getElementById("exp-step-design").textContent = step.design;

    document.getElementById("btn-step-prev").disabled = activeIndex === 0;
    document.getElementById("btn-step-next").disabled = activeIndex === STEPS.length - 1;

    const codeBox = document.getElementById("exp-code-box");
    const caption = document.getElementById("exp-code-caption");
    const linesTag = document.getElementById("exp-code-lines");
    caption.textContent = step.file;
    linesTag.textContent = `Lines ${step.start}–${step.end}`;
    codeBox.textContent = "Loading source excerpt…";

    try {
      const qs = new URLSearchParams({
        path: step.file,
        start: String(step.start),
        end: String(step.end),
      });
      const resp = await fetch(`/api/source-snippet?${qs.toString()}`);
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const data = await resp.json();
      codeBox.textContent = data.code;
      linesTag.textContent = `Lines ${data.start_line}–${data.end_line} of ${data.total_lines}`;
    } catch (err) {
      codeBox.textContent = `Could not load source snippet: ${err.message}`;
    }
  }

  function initExplainer() {
    const diagram = document.getElementById("pipeline-diagram");
    if (!diagram) return;
    renderPipeline(diagram);
    selectStep(0);

    document.getElementById("btn-step-prev").addEventListener("click", () => selectStep(activeIndex - 1));
    document.getElementById("btn-step-next").addEventListener("click", () => selectStep(activeIndex + 1));

    document.addEventListener("keydown", (e) => {
      const panel = document.getElementById("tab-explainer");
      if (!panel || !panel.classList.contains("active")) return;
      if (e.key === "ArrowLeft") selectStep(activeIndex - 1);
      if (e.key === "ArrowRight") selectStep(activeIndex + 1);
    });
  }

  global.MRExplainer = { initExplainer };
})(window);
