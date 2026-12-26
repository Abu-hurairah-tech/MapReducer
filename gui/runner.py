"""Backend subprocess runner, dataset manager, test runner, and output explorer for the Web GUI."""
from __future__ import annotations

import csv
import importlib.metadata
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parent.parent
VENV_PYTHON = ROOT / ".venv" / "Scripts" / "python.exe"
VENV_MPIEXEC = ROOT / ".venv" / "Library" / "bin" / "mpiexec.exe"
GUI_RUNS_DIR = ROOT / "output" / "gui_runs"
GUI_UPLOADS_DIR = ROOT / "output" / "gui_uploads"
BENCH_RESULTS_DIR = ROOT / "benchmarks" / "results"

MAX_UPLOAD_BYTES = 200 * 1024 * 1024  # 200 MiB safety limit
ALLOWED_UPLOAD_EXTS = {".txt", ".log", ".md", ".csv", ".tsv", ""}

ALLOWED_SOURCE_FILES = {
    "mapreduce/api.py",
    "mapreduce/protocol.py",
    "mapreduce/splitter.py",
    "mapreduce/master.py",
    "mapreduce/worker.py",
    "jobs/word_frequency.py",
    "jobs/inverted_index.py",
    "baseline/run_sequential.py",
    "baseline/verify_output.py",
    "mr_driver.py",
}

_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_TEST_FULL_LINE_RE = re.compile(
    r"^(test_\S+)\s+\(([^)]+)\)\s+\.\.\.\s+(ok|FAIL|ERROR|skipped.*)$"
)
_TEST_HEAD_LINE_RE = re.compile(r"^(test_\S+)\s+\(([^)]+)\)\s+\.\.\.\s*$")
_TEST_RAN_RE = re.compile(r"^Ran\s+(\d+)\s+tests?\s+in\s+([0-9.]+)s")


def get_python_exe() -> str:
    return str(VENV_PYTHON) if VENV_PYTHON.is_file() else sys.executable


def get_mpiexec_exe() -> Optional[str]:
    if VENV_MPIEXEC.is_file():
        return str(VENV_MPIEXEC)
    return shutil.which("mpiexec") or shutil.which("mpirun")


def _detect_cpu_name() -> str:
    if os.name == "nt":
        try:
            import winreg

            key_path = r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path) as key:
                val, _ = winreg.QueryValueEx(key, "ProcessorNameString")
                if val:
                    return str(val).strip()
        except OSError:
            pass
    return platform.processor() or platform.machine() or "Unknown CPU"


def _ensure_within(target: Path, allowed_roots: Sequence[Path]) -> Path:
    resolved = target.resolve()
    for root in allowed_roots:
        root_resolved = root.resolve()
        if resolved == root_resolved or resolved.is_relative_to(root_resolved):
            return resolved
    raise ValueError(f"Path outside allowed directories: {target}")


def _dir_stats(directory: Path) -> Tuple[int, int]:
    files = 0
    total_bytes = 0
    for entry in directory.iterdir():
        if entry.is_file() and not entry.name.startswith("."):
            files += 1
            total_bytes += entry.stat().st_size
    return files, total_bytes


def scan_existing_datasets() -> List[Dict[str, Any]]:
    """Discover non-empty dataset directories under data/ and output/gui_uploads/."""
    candidates: List[Path] = []
    for base in (ROOT / "data" / "samples", ROOT / "data" / "raw", GUI_UPLOADS_DIR):
        if not base.is_dir():
            continue
        files_here, bytes_here = _dir_stats(base)
        if files_here > 0 and bytes_here > 0:
            candidates.append(base)
        for sub in sorted(base.iterdir()):
            if sub.is_dir() and not sub.name.startswith("."):
                f_cnt, b_cnt = _dir_stats(sub)
                if f_cnt > 0 and b_cnt > 0:
                    candidates.append(sub)

    datasets: List[Dict[str, Any]] = []
    seen: set[Path] = set()
    for path in candidates:
        resolved = path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        f_cnt, b_cnt = _dir_stats(resolved)
        rel = resolved.relative_to(ROOT).as_posix()
        datasets.append(
            {
                "path": rel,
                "label": f"{rel} ({f_cnt} files, {b_cnt / (1024 * 1024):.2f} MiB)"
                if b_cnt >= 1024 * 100
                else f"{rel} ({f_cnt} files, {b_cnt:,} B)",
                "files": f_cnt,
                "total_bytes": b_cnt,
            }
        )
    return datasets


def get_system_info() -> Dict[str, Any]:
    mpi4py_ver = None
    try:
        mpi4py_ver = importlib.metadata.version("mpi4py")
    except importlib.metadata.PackageNotFoundError:
        pass
    mpiexec = get_mpiexec_exe()
    return {
        "cpu": _detect_cpu_name(),
        "logical_cores": os.cpu_count() or 1,
        "os": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
        "mpi4py": mpi4py_ver,
        "mpiexec": mpiexec,
        "mpi_ready": bool(mpiexec and mpi4py_ver),
        "datasets": scan_existing_datasets(),
    }


def _sanitize_doc_name(raw_name: str, fallback: str, require_txt: bool = False) -> str:
    base = Path(raw_name.strip() or fallback).name
    cleaned = _SAFE_NAME_RE.sub("_", base).strip("._")
    if not cleaned:
        cleaned = fallback
    if require_txt and "." not in cleaned:
        cleaned = f"{cleaned}.txt"
    return cleaned


def save_pasted_documents(docs: Sequence[Dict[str, str]]) -> Dict[str, Any]:
    """Persist user-pasted documents into output/gui_uploads/paste_<id>/."""
    if not docs:
        raise ValueError("Provide at least one document.")

    target_dir = GUI_UPLOADS_DIR / f"paste_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    target_dir.mkdir(parents=True, exist_ok=True)

    used_names: set[str] = set()
    total_bytes = 0
    files_written = 0
    for idx, doc in enumerate(docs, start=1):
        content = doc.get("content", "")
        if not isinstance(content, str) or not content.strip():
            continue
        name = _sanitize_doc_name(str(doc.get("name", "")), f"doc_{idx}.txt", require_txt=True)
        stem, suffix = os.path.splitext(name)
        candidate = name
        dup = 2
        while candidate in used_names:
            candidate = f"{stem}_{dup}{suffix}"
            dup += 1
        used_names.add(candidate)

        payload = content.replace("\r\n", "\n")
        if not payload.endswith("\n"):
            payload += "\n"
        encoded = payload.encode("utf-8")
        total_bytes += len(encoded)
        if total_bytes > MAX_UPLOAD_BYTES:
            shutil.rmtree(target_dir, ignore_errors=True)
            raise ValueError("Pasted corpus exceeds 200 MiB limit.")

        (target_dir / candidate).write_bytes(encoded)
        files_written += 1

    if files_written == 0 or total_bytes == 0:
        shutil.rmtree(target_dir, ignore_errors=True)
        raise ValueError("All pasted documents were empty.")

    return {
        "input_dir": str(target_dir),
        "rel_dir": target_dir.relative_to(ROOT).as_posix(),
        "files": files_written,
        "total_bytes": total_bytes,
    }


def save_uploaded_files(file_tuples: Sequence[Tuple[str, bytes]]) -> Dict[str, Any]:
    """Persist uploaded text/log files into output/gui_uploads/upload_<id>/."""
    if not file_tuples:
        raise ValueError("Select at least one file to upload.")

    target_dir = GUI_UPLOADS_DIR / f"upload_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    target_dir.mkdir(parents=True, exist_ok=True)

    used_names: set[str] = set()
    total_bytes = 0
    files_written = 0
    for idx, (raw_name, raw_bytes) in enumerate(file_tuples, start=1):
        ext = os.path.splitext(raw_name)[1].lower()
        if ext not in ALLOWED_UPLOAD_EXTS:
            shutil.rmtree(target_dir, ignore_errors=True)
            raise ValueError(f"Unsupported file type '{ext}' for '{raw_name}'. Allowed: .txt, .log, .md, .csv, .tsv")
        if not raw_bytes:
            continue
        total_bytes += len(raw_bytes)
        if total_bytes > MAX_UPLOAD_BYTES:
            shutil.rmtree(target_dir, ignore_errors=True)
            raise ValueError("Total uploaded files exceed 200 MiB limit.")

        name = _sanitize_doc_name(raw_name, f"upload_{idx}.txt", require_txt=False)
        stem, suffix = os.path.splitext(name)
        candidate = name
        dup = 2
        while candidate in used_names:
            candidate = f"{stem}_{dup}{suffix}"
            dup += 1
        used_names.add(candidate)

        (target_dir / candidate).write_bytes(raw_bytes)
        files_written += 1

    if files_written == 0 or total_bytes == 0:
        shutil.rmtree(target_dir, ignore_errors=True)
        raise ValueError("Uploaded files were all empty.")

    return {
        "input_dir": str(target_dir),
        "rel_dir": target_dir.relative_to(ROOT).as_posix(),
        "files": files_written,
        "total_bytes": total_bytes,
    }


def compute_auto_split_size(input_dir: Path, workers: int) -> int:
    """Choose a split size that distributes even small real-problem inputs across all workers."""
    _, total_bytes = _dir_stats(input_dir)
    if total_bytes <= 0:
        raise ValueError(f"Input directory has no non-empty files: {input_dir}")
    target_splits = max(workers * 4, 8)
    return max(256, min(1024 * 1024, total_bytes // target_splits))


def _format_cmd(cmd: Sequence[str]) -> str:
    if os.name == "nt":
        return subprocess.list2cmdline(list(cmd))
    return " ".join(cmd)


def _terminate_process_tree(proc: Optional[subprocess.Popen]) -> None:
    if proc is None or proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
    else:
        proc.terminate()


@dataclass
class RunRecord:
    run_id: str
    mode: str
    status: str = "running"
    events: List[Dict[str, Any]] = field(default_factory=list)
    cond: threading.Condition = field(default_factory=threading.Condition)
    stop_requested: bool = False
    active_proc: Optional[subprocess.Popen] = None
    created_at: float = field(default_factory=time.time)
    latest_output_path: Optional[str] = None
    latest_job: Optional[str] = None

    def emit(self, event_type: str, **payload: Any) -> None:
        with self.cond:
            evt = {
                "seq": len(self.events),
                "type": event_type,
                "ts": round(time.time() - self.created_at, 3),
                **payload,
            }
            self.events.append(evt)
            self.cond.notify_all()


class _StopRequested(Exception):
    """Internal signal raised when the user clicks Stop."""


class RunManager:
    """Manages live MapReduce experiment runs and dataset fetch tasks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._runs: Dict[str, RunRecord] = {}

    def get(self, run_id: str) -> Optional[RunRecord]:
        with self._lock:
            return self._runs.get(run_id)

    def stop(self, run_id: str) -> bool:
        rec = self.get(run_id)
        if rec is None:
            return False
        with rec.cond:
            rec.stop_requested = True
            proc = rec.active_proc
        _terminate_process_tree(proc)
        return True

    def _run_subprocess(
        self, rec: RunRecord, cmd: Sequence[str], label: str
    ) -> int:
        if rec.stop_requested:
            raise _StopRequested()

        rec.emit("command", label=label, cmd=_format_cmd(cmd))
        env = os.environ.copy()
        env["I_MPI_PIN"] = "0"
        env["PYTHONUNBUFFERED"] = "1"

        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
        proc = subprocess.Popen(
            list(cmd),
            cwd=str(ROOT),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=creationflags,
        )
        with rec.cond:
            rec.active_proc = proc

        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                stripped = line.rstrip("\r\n")
                if stripped:
                    rec.emit("log", label=label, line=stripped)
                if rec.stop_requested:
                    _terminate_process_tree(proc)
                    raise _StopRequested()
            code = proc.wait()
        finally:
            with rec.cond:
                rec.active_proc = None

        if rec.stop_requested:
            raise _StopRequested()
        return code

    def start_dataset_fetch(
        self, source: str, size_mb: float, num_docs: int, seed: int
    ) -> str:
        if source not in ("synthetic", "gutenberg", "nasa"):
            raise ValueError("source must be synthetic, gutenberg, or nasa")
        if size_mb <= 0 or size_mb > 2048:
            raise ValueError("size_mb must be between 0 and 2048")
        if num_docs <= 0 or num_docs > 256:
            raise ValueError("num_docs must be between 1 and 256")

        run_id = f"data_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        rec = RunRecord(run_id=run_id, mode="fetch_dataset")
        with self._lock:
            self._runs[run_id] = rec

        out_dir = ROOT / "data" / "raw" / source

        def worker() -> None:
            try:
                rec.emit("phase", phase="dataset", message=f"Preparing {source} dataset ({size_mb} MiB)...")
                cmd = [
                    get_python_exe(),
                    "data/prepare_datasets.py",
                    "--source",
                    source,
                    "--size-mb",
                    str(size_mb),
                    "--num-docs",
                    str(num_docs),
                    "--seed",
                    str(seed),
                    "--out",
                    str(out_dir),
                ]
                rc = self._run_subprocess(rec, cmd, "Prepare Dataset")
                if rc != 0:
                    rec.status = "failed"
                    rec.emit("error", message=f"Dataset preparation failed (exit code {rc}).")
                    rec.emit("done", status="failed")
                    return

                rel_dir = out_dir.relative_to(ROOT).as_posix()
                files, total_bytes = _dir_stats(out_dir)
                rec.status = "completed"
                rec.emit(
                    "dataset_ready",
                    path=rel_dir,
                    files=files,
                    total_bytes=total_bytes,
                    datasets=scan_existing_datasets(),
                )
                rec.emit("done", status="completed")
            except _StopRequested:
                rec.status = "stopped"
                rec.emit("done", status="stopped")
            except Exception as exc:  # pragma: no cover
                rec.status = "failed"
                rec.emit("error", message=str(exc))
                rec.emit("done", status="failed")

        threading.Thread(target=worker, daemon=True).start()
        return run_id

    def start_run(self, config: Dict[str, Any]) -> str:
        mode = str(config.get("mode", "compare"))
        if mode not in ("compare", "sweep", "demo", "mpi", "sequential"):
            raise ValueError(f"Unsupported execution mode: {mode}")

        job = str(config.get("job", "wordfreq"))
        if job not in ("wordfreq", "invindex"):
            raise ValueError(f"Unsupported job: {job}")

        workers = int(config.get("workers", 4))
        if workers < 1 or workers > 8:
            raise ValueError("workers must be between 1 and 8")

        input_mode = str(config.get("input_mode", "synthetic"))
        if input_mode not in ("synthetic", "existing", "upload", "paste"):
            raise ValueError(f"Unsupported input_mode: {input_mode}")

        size_mb = float(config.get("size_mb", 6.0))
        num_docs = int(config.get("num_docs", 16))
        seed = int(config.get("seed", 42))
        if input_mode == "synthetic" and (size_mb <= 0 or size_mb > 512):
            raise ValueError("Synthetic size_mb must be between 0.1 and 512")

        use_combiner = bool(config.get("use_combiner", True))
        fault_injection = bool(config.get("fault_injection", False))
        fail_rank = int(config.get("fail_rank", 1))
        fail_after = int(config.get("fail_after", 1))
        timeout_sec = float(config.get("timeout", 2.0))

        if fault_injection and mode in ("compare", "mpi"):
            if workers < 2:
                raise ValueError("Fault injection requires at least 2 workers so a survivor rank can complete the job.")
            if fail_rank < 1 or fail_rank > workers:
                raise ValueError(f"fail_rank must be between 1 and {workers}.")
            if fail_after < 0:
                raise ValueError("fail_after must be >= 0.")
            if timeout_sec <= 0.1:
                raise ValueError("timeout must be > 0.1 seconds.")

        existing_path: Optional[Path] = None
        if input_mode in ("existing", "upload", "paste"):
            raw_dir = str(config.get("input_dir", "")).strip()
            if not raw_dir:
                raise ValueError("Please provide or select an input dataset first.")
            candidate = Path(raw_dir)
            if not candidate.is_absolute():
                candidate = ROOT / candidate
            existing_path = _ensure_within(candidate, [ROOT / "data", GUI_UPLOADS_DIR])
            if not existing_path.is_dir():
                raise ValueError(f"Input directory does not exist: {raw_dir}")
            f_cnt, b_cnt = _dir_stats(existing_path)
            if f_cnt == 0 or b_cnt == 0:
                raise ValueError(f"Input directory contains no non-empty files: {raw_dir}")

        raw_split = config.get("split_size", "auto")
        if raw_split in (None, "", "auto", 0, "0"):
            split_size_req: Optional[int] = None
        else:
            split_size_req = int(raw_split)
            if split_size_req < 256:
                raise ValueError("split_size must be at least 256 bytes.")

        if mode in ("compare", "sweep", "demo", "mpi") and not get_mpiexec_exe():
            raise RuntimeError("mpiexec executable not found in .venv or PATH.")

        run_id = f"run_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        run_dir = GUI_RUNS_DIR / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        rec = RunRecord(run_id=run_id, mode=mode, latest_job=job)
        with self._lock:
            self._runs[run_id] = rec

        def execute() -> None:
            py = get_python_exe()
            mpiexec = get_mpiexec_exe() or "mpiexec"
            try:
                # 1. Resolve / prepare input directory
                if input_mode == "synthetic":
                    demo_mb = size_mb
                    corpus_dir = run_dir / "corpus"
                    rec.emit("phase", phase="dataset", message=f"Generating {demo_mb:g} MiB synthetic corpus ({num_docs} docs)...")
                    rc = self._run_subprocess(
                        rec,
                        [
                            py,
                            "data/prepare_datasets.py",
                            "--source",
                            "synthetic",
                            "--size-mb",
                            str(demo_mb),
                            "--num-docs",
                            str(num_docs),
                            "--seed",
                            str(seed),
                            "--out",
                            str(corpus_dir),
                        ],
                        "Generate Corpus",
                    )
                    if rc != 0:
                        raise RuntimeError(f"Corpus generation failed with exit code {rc}")
                    input_dir = corpus_dir
                else:
                    assert existing_path is not None
                    input_dir = existing_path

                f_cnt, total_bytes = _dir_stats(input_dir)
                workers_for_split = 8 if mode in ("sweep", "demo") else workers
                split_size = split_size_req or compute_auto_split_size(input_dir, workers_for_split)
                rec.emit(
                    "input_ready",
                    path=input_dir.relative_to(ROOT).as_posix(),
                    files=f_cnt,
                    total_bytes=total_bytes,
                    split_size=split_size,
                )

                seq_out = run_dir / f"seq_{job}.tsv"
                seq_json = run_dir / f"seq_{job}.json"
                t1_seq: Optional[float] = None

                def run_seq() -> Dict[str, Any]:
                    nonlocal t1_seq
                    rec.emit("phase", phase="sequential", message=f"Running single-process sequential baseline ({job})...")
                    cmd = [
                        py,
                        "baseline/run_sequential.py",
                        "--job",
                        job,
                        "--input",
                        str(input_dir),
                        "--output",
                        str(seq_out),
                        "--split-size",
                        str(split_size),
                        "--metrics-json",
                        str(seq_json),
                    ]
                    if use_combiner:
                        cmd.append("--use-combiner")
                    rc = self._run_subprocess(rec, cmd, "Sequential Baseline (T1)")
                    if rc != 0:
                        raise RuntimeError(f"Sequential baseline failed (exit code {rc})")
                    metrics = json.loads(seq_json.read_text(encoding="utf-8"))
                    t1_seq = float(metrics["total_seconds"])
                    metrics["speedup_sp"] = 1.0
                    metrics["efficiency_ep"] = 1.0
                    metrics["comm_comp_ratio"] = 0.0
                    metrics["label"] = "Sequential (T1)"
                    rec.latest_output_path = seq_out.relative_to(ROOT).as_posix()
                    rec.emit("run_result", result=metrics)
                    return metrics

                def run_mpi_once(
                    w: int,
                    *,
                    inject_fault: bool = False,
                    f_rank: int = 1,
                    f_after: int = 1,
                    f_timeout: float = 2.0,
                    tag: str = "",
                    verify_against_seq: bool = False,
                ) -> Dict[str, Any]:
                    suffix = f"_p{w}" + (f"_{tag}" if tag else "")
                    mpi_out = run_dir / f"mpi_{job}{suffix}.tsv"
                    mpi_json = run_dir / f"mpi_{job}{suffix}.json"
                    label = (
                        f"MPI -n {w + 1} ({w}W, fail rank {f_rank})"
                        if inject_fault
                        else f"MPI -n {w + 1} ({w} worker{'s' if w > 1 else ''})"
                    )
                    rec.emit("phase", phase="mpi", message=f"Running {label}...")
                    cmd = [
                        mpiexec,
                        "-n",
                        str(w + 1),
                        py,
                        "mr_driver.py",
                        "--job",
                        job,
                        "--input",
                        str(input_dir),
                        "--output",
                        str(mpi_out),
                        "--split-size",
                        str(split_size),
                        "--metrics-json",
                        str(mpi_json),
                    ]
                    if not use_combiner:
                        cmd.append("--no-combiner")
                    if inject_fault:
                        cmd.extend(
                            [
                                "--fail-rank",
                                str(f_rank),
                                "--fail-after",
                                str(f_after),
                                "--timeout",
                                str(f_timeout),
                            ]
                        )
                    rc = self._run_subprocess(rec, cmd, label)
                    if rc != 0:
                        raise RuntimeError(f"{label} failed (exit code {rc})")

                    metrics = json.loads(mpi_json.read_text(encoding="utf-8"))
                    tp = float(metrics["total_seconds"])
                    comp = float(metrics["comp_seconds"])
                    comm = float(metrics["comm_seconds"])
                    sp = (t1_seq / tp) if (t1_seq and tp > 0) else None
                    ep = (sp / w) if (sp is not None and w > 0) else None
                    metrics["speedup_sp"] = round(sp, 4) if sp is not None else None
                    metrics["efficiency_ep"] = round(ep, 4) if ep is not None else None
                    metrics["comm_comp_ratio"] = round(comm / comp, 6) if comp > 0 else 0.0
                    metrics["fault_injected"] = inject_fault
                    metrics["label"] = label
                    rec.latest_output_path = mpi_out.relative_to(ROOT).as_posix()
                    rec.emit("run_result", result=metrics)

                    if verify_against_seq and seq_out.is_file():
                        v_rc = self._run_subprocess(
                            rec,
                            [py, "baseline/verify_output.py", str(seq_out), str(mpi_out)],
                            f"Verify Equivalence ({label})",
                        )
                        rec.emit(
                            "verification",
                            label=label,
                            workers=w,
                            fault_injected=inject_fault,
                            ok=(v_rc == 0),
                        )
                        if v_rc != 0:
                            raise RuntimeError(f"Output mismatch detected for {label}")
                    return metrics

                if mode == "sequential":
                    run_seq()
                elif mode == "mpi":
                    run_mpi_once(
                        workers,
                        inject_fault=fault_injection,
                        f_rank=fail_rank,
                        f_after=fail_after,
                        f_timeout=timeout_sec,
                    )
                elif mode == "compare":
                    run_seq()
                    run_mpi_once(
                        workers,
                        inject_fault=fault_injection,
                        f_rank=fail_rank,
                        f_after=fail_after,
                        f_timeout=timeout_sec,
                        verify_against_seq=True,
                    )
                elif mode == "sweep":
                    run_seq()
                    for w in (1, 2, 4, 8):
                        run_mpi_once(w, verify_against_seq=True)
                elif mode == "demo":
                    run_seq()
                    for w in (1, 2, 4, 8):
                        run_mpi_once(w, verify_against_seq=True)
                    run_mpi_once(
                        4,
                        inject_fault=True,
                        f_rank=1,
                        f_after=1,
                        f_timeout=2.0,
                        tag="fault",
                        verify_against_seq=True,
                    )

                if rec.latest_output_path:
                    rec.emit(
                        "output_ready",
                        path=rec.latest_output_path,
                        job=job,
                    )
                rec.status = "completed"
                rec.emit("done", status="completed")
            except _StopRequested:
                rec.status = "stopped"
                rec.emit("done", status="stopped")
            except Exception as exc:
                rec.status = "failed"
                rec.emit("error", message=str(exc))
                rec.emit("done", status="failed")

        threading.Thread(target=execute, daemon=True).start()
        return run_id


class TestManager:
    """Runs the repository unittest suite and streams structured per-test progress."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._runs: Dict[str, RunRecord] = {}

    def get(self, run_id: str) -> Optional[RunRecord]:
        with self._lock:
            return self._runs.get(run_id)

    def stop(self, run_id: str) -> bool:
        rec = self.get(run_id)
        if rec is None:
            return False
        with rec.cond:
            rec.stop_requested = True
            proc = rec.active_proc
        _terminate_process_tree(proc)
        return True

    def start_tests(self) -> str:
        run_id = f"test_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        rec = RunRecord(run_id=run_id, mode="tests")
        with self._lock:
            self._runs[run_id] = rec

        def worker() -> None:
            py = get_python_exe()
            cmd = [py, "-m", "unittest", "discover", "-s", "tests", "-t", ".", "-v"]
            rec.emit("command", label="Run Test Suite", cmd=_format_cmd(cmd))
            env = os.environ.copy()
            env["I_MPI_PIN"] = "0"
            env["PYTHONUNBUFFERED"] = "1"
            creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0

            passed = 0
            failed = 0
            errors = 0
            total = 0
            duration_sec = 0.0
            pending_header: Optional[Tuple[str, str]] = None

            try:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(ROOT),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    creationflags=creationflags,
                )
                with rec.cond:
                    rec.active_proc = proc

                assert proc.stdout is not None
                for raw_line in proc.stdout:
                    line = raw_line.rstrip("\r\n")
                    if line:
                        rec.emit("log", label="unittest", line=line)

                    m_full = _TEST_FULL_LINE_RE.match(line.strip())
                    if m_full:
                        name, full_name, status_raw = m_full.groups()
                        status = status_raw.split()[0].lower()
                        if status == "ok":
                            passed += 1
                            norm_status = "passed"
                        elif status == "fail":
                            failed += 1
                            norm_status = "failed"
                        elif status == "error":
                            errors += 1
                            norm_status = "error"
                        else:
                            norm_status = "skipped"
                        module = full_name.split(".")[1] if "." in full_name else "tests"
                        rec.emit(
                            "test_case",
                            name=name,
                            full_name=full_name,
                            module=module,
                            status=norm_status,
                        )
                        pending_header = None
                    else:
                        m_head = _TEST_HEAD_LINE_RE.match(line.strip())
                        if m_head:
                            pending_header = (m_head.group(1), m_head.group(2))
                        elif pending_header and line.strip() in ("ok", "FAIL", "ERROR"):
                            name, full_name = pending_header
                            st = line.strip()
                            if st == "ok":
                                passed += 1
                                norm_status = "passed"
                            elif st == "FAIL":
                                failed += 1
                                norm_status = "failed"
                            else:
                                errors += 1
                                norm_status = "error"
                            module = full_name.split(".")[1] if "." in full_name else "tests"
                            rec.emit(
                                "test_case",
                                name=name,
                                full_name=full_name,
                                module=module,
                                status=norm_status,
                            )
                            pending_header = None

                    m_ran = _TEST_RAN_RE.match(line.strip())
                    if m_ran:
                        total = int(m_ran.group(1))
                        duration_sec = float(m_ran.group(2))

                    if rec.stop_requested:
                        _terminate_process_tree(proc)
                        raise _StopRequested()

                rc = proc.wait()
                with rec.cond:
                    rec.active_proc = None

                ok = rc == 0 and failed == 0 and errors == 0
                if total == 0:
                    total = passed + failed + errors
                rec.status = "completed" if ok else "failed"
                rec.emit(
                    "test_summary",
                    passed=passed,
                    failed=failed,
                    errors=errors,
                    total=total,
                    duration_seconds=duration_sec,
                    ok=ok,
                )
                rec.emit("done", status=rec.status)
            except _StopRequested:
                rec.status = "stopped"
                rec.emit("done", status="stopped")
            except Exception as exc:
                rec.status = "failed"
                rec.emit("error", message=str(exc))
                rec.emit("done", status="failed")
            finally:
                with rec.cond:
                    rec.active_proc = None

        threading.Thread(target=worker, daemon=True).start()
        return run_id


def query_output_tsv(
    rel_path: str,
    search: str = "",
    sort: str = "value_desc",
    page: int = 1,
    page_size: int = 25,
) -> Dict[str, Any]:
    """Read and query a MapReduce output TSV file under output/."""
    target = _ensure_within(ROOT / rel_path, [ROOT / "output"])
    if not target.is_file():
        raise FileNotFoundError(f"Output file not found: {rel_path}")

    needle = search.strip().lower()
    all_rows: List[Tuple[str, str, int]] = []
    is_numeric_count = True
    total_score = 0

    with open(target, "r", encoding="utf-8", errors="replace") as f:
        for raw in f:
            line = raw.rstrip("\r\n")
            if not line:
                continue
            key, sep, val = line.partition("\t")
            if not sep:
                val = ""
            if val.isdigit():
                score = int(val)
            else:
                is_numeric_count = False
                score = len([item for item in val.split(",") if item]) if val else 0
            total_score += score
            all_rows.append((key, val, score))

    top_items = [
        {"key": k, "value": v, "score": s}
        for k, v, s in sorted(all_rows, key=lambda r: (-r[2], r[0]))[:10]
    ]

    if needle:
        filtered = [r for r in all_rows if needle in r[0].lower() or needle in r[1].lower()]
    else:
        filtered = all_rows

    if sort == "key_asc":
        filtered.sort(key=lambda r: r[0])
    elif sort == "key_desc":
        filtered.sort(key=lambda r: r[0], reverse=True)
    elif sort == "value_asc":
        filtered.sort(key=lambda r: (r[2], r[0]))
    else:
        filtered.sort(key=lambda r: (-r[2], r[0]))

    page_size = max(1, min(200, int(page_size)))
    total_pages = max(1, (len(filtered) + page_size - 1) // page_size)
    page = max(1, min(total_pages, int(page)))
    start = (page - 1) * page_size
    page_rows = [
        {"key": k, "value": v, "score": s}
        for k, v, s in filtered[start : start + page_size]
    ]

    return {
        "path": target.relative_to(ROOT).as_posix(),
        "total_keys": len(all_rows),
        "filtered_keys": len(filtered),
        "total_score": total_score,
        "is_numeric_count": is_numeric_count,
        "top_items": top_items,
        "rows": page_rows,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


def _read_csv_rows(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with open(path, "r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def load_saved_benchmarks() -> Dict[str, Any]:
    """Load pre-computed Stage 4 CSV summaries and list PNG plots."""
    plots = []
    if BENCH_RESULTS_DIR.is_dir():
        for png in sorted(BENCH_RESULTS_DIR.glob("*.png")):
            plots.append(
                {
                    "filename": png.name,
                    "url": f"/benchmark-assets/{png.name}",
                    "title": png.stem.replace("_", " ").title(),
                }
            )
    return {
        "strong": _read_csv_rows(BENCH_RESULTS_DIR / "derived_strong_metrics.csv"),
        "weak": _read_csv_rows(BENCH_RESULTS_DIR / "derived_weak_metrics.csv"),
        "fault": _read_csv_rows(BENCH_RESULTS_DIR / "derived_fault_metrics.csv"),
        "profile": _read_csv_rows(BENCH_RESULTS_DIR / "profile_summary.csv"),
        "plots": plots,
    }


def read_source_snippet(rel_path: str, start_line: int = 1, end_line: int = 80) -> Dict[str, Any]:
    """Read a line-numbered code excerpt from an allowlisted project file."""
    norm = rel_path.replace("\\", "/").lstrip("/")
    if norm not in ALLOWED_SOURCE_FILES:
        raise ValueError(f"File not allowlisted: {rel_path}")
    target = ROOT / norm
    if not target.is_file():
        raise FileNotFoundError(norm)

    lines = target.read_text(encoding="utf-8", errors="replace").splitlines()
    start = max(1, int(start_line))
    end = min(len(lines), max(start, int(end_line)))
    excerpt = "\n".join(f"{idx:>4} | {lines[idx - 1]}" for idx in range(start, end + 1))
    return {
        "path": norm,
        "start_line": start,
        "end_line": end,
        "total_lines": len(lines),
        "code": excerpt,
    }


def resolve_download_output(rel_path: str) -> Path:
    target = _ensure_within(ROOT / rel_path, [ROOT / "output"])
    if not target.is_file():
        raise FileNotFoundError(rel_path)
    return target
