"""FastAPI web server for the Lightweight MPI MapReduce presentation GUI."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import anyio
from fastapi import FastAPI, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import runner

STATIC_DIR = Path(__file__).resolve().parent / "static"

app = FastAPI(title="MPI MapReduce Studio", version="1.0.0")
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

run_manager = runner.RunManager()
test_manager = runner.TestManager()


class PasteDoc(BaseModel):
    name: str = "document.txt"
    content: str


class PasteRequest(BaseModel):
    docs: List[PasteDoc] = Field(min_length=1)


class FetchDatasetRequest(BaseModel):
    source: str = "synthetic"
    size_mb: float = 10.0
    num_docs: int = 16
    seed: int = 42


class StartRunRequest(BaseModel):
    mode: str = "compare"
    job: str = "wordfreq"
    input_mode: str = "synthetic"
    input_dir: Optional[str] = None
    size_mb: float = 6.0
    num_docs: int = 16
    seed: int = 42
    workers: int = 4
    split_size: Optional[Any] = "auto"
    use_combiner: bool = True
    fault_injection: bool = False
    fail_rank: int = 1
    fail_after: int = 1
    timeout: float = 2.0


def _wait_for_events(rec: runner.RunRecord, cursor: int, timeout: float = 1.0) -> tuple[List[Dict[str, Any]], bool]:
    with rec.cond:
        if cursor >= len(rec.events) and rec.status == "running":
            rec.cond.wait(timeout=timeout)
        batch = list(rec.events[cursor:])
        finished = (cursor + len(batch) >= len(rec.events)) and (rec.status != "running")
        return batch, finished


async def _sse_stream(request: Request, rec: runner.RunRecord):
    cursor = 0
    last_ping = 0
    while True:
        if await request.is_disconnected():
            break
        batch, finished = await anyio.to_thread.run_sync(_wait_for_events, rec, cursor, 1.0)
        for evt in batch:
            cursor = evt["seq"] + 1
            yield f"id: {evt['seq']}\nevent: {evt['type']}\ndata: {json.dumps(evt)}\n\n"
        if finished:
            break
        if not batch:
            last_ping += 1
            if last_ping >= 10:
                last_ping = 0
                yield ": ping\n\n"


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/benchmark-assets/{filename}")
async def benchmark_asset(filename: str) -> FileResponse:
    if "/" in filename or "\\" in filename or not filename.endswith(".png"):
        raise HTTPException(status_code=400, detail="Invalid asset name.")
    target = (runner.BENCH_RESULTS_DIR / filename).resolve()
    if not target.is_relative_to(runner.BENCH_RESULTS_DIR.resolve()) or not target.is_file():
        raise HTTPException(status_code=404, detail="Benchmark plot not found.")
    return FileResponse(target, media_type="image/png")


@app.get("/api/health")
async def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/api/system")
async def system_info() -> Dict[str, Any]:
    return await anyio.to_thread.run_sync(runner.get_system_info)


@app.post("/api/datasets/paste")
async def paste_dataset(req: PasteRequest) -> Dict[str, Any]:
    try:
        docs = [{"name": d.name, "content": d.content} for d in req.docs]
        return await anyio.to_thread.run_sync(runner.save_pasted_documents, docs)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/datasets/upload")
async def upload_dataset(files: List[UploadFile] = File(...)) -> Dict[str, Any]:
    try:
        file_tuples = []
        for f in files:
            content = await f.read()
            file_tuples.append((f.filename or "upload.txt", content))
        return await anyio.to_thread.run_sync(runner.save_uploaded_files, file_tuples)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/datasets/fetch")
async def fetch_dataset(req: FetchDatasetRequest) -> Dict[str, str]:
    try:
        run_id = run_manager.start_dataset_fetch(
            source=req.source,
            size_mb=req.size_mb,
            num_docs=req.num_docs,
            seed=req.seed,
        )
        return {"run_id": run_id}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/runs/start")
async def start_run(req: StartRunRequest) -> Dict[str, str]:
    try:
        run_id = run_manager.start_run(req.model_dump())
        return {"run_id": run_id}
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/runs/{run_id}/events")
async def stream_run_events(run_id: str, request: Request) -> StreamingResponse:
    rec = run_manager.get(run_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="Run not found.")
    return StreamingResponse(
        _sse_stream(request, rec),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/runs/{run_id}/stop")
async def stop_run(run_id: str) -> Dict[str, bool]:
    ok = run_manager.stop(run_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Run not found.")
    return {"stopped": True}


@app.get("/api/outputs/query")
async def query_output(
    path: str = Query(...),
    search: str = Query(""),
    sort: str = Query("value_desc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=200),
) -> Dict[str, Any]:
    try:
        return await anyio.to_thread.run_sync(
            runner.query_output_tsv, path, search, sort, page, page_size
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/outputs/download")
async def download_output(path: str = Query(...)) -> FileResponse:
    try:
        target = await anyio.to_thread.run_sync(runner.resolve_download_output, path)
        return FileResponse(target, media_type="text/tab-separated-values", filename=target.name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/api/tests/start")
async def start_tests() -> Dict[str, str]:
    run_id = test_manager.start_tests()
    return {"test_run_id": run_id}


@app.get("/api/tests/{test_run_id}/events")
async def stream_test_events(test_run_id: str, request: Request) -> StreamingResponse:
    rec = test_manager.get(test_run_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="Test run not found.")
    return StreamingResponse(
        _sse_stream(request, rec),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/tests/{test_run_id}/stop")
async def stop_tests(test_run_id: str) -> Dict[str, bool]:
    ok = test_manager.stop(test_run_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Test run not found.")
    return {"stopped": True}


@app.get("/api/benchmarks/summary")
async def benchmarks_summary() -> JSONResponse:
    data = await anyio.to_thread.run_sync(runner.load_saved_benchmarks)
    return JSONResponse(data)


@app.get("/api/source-snippet")
async def source_snippet(
    path: str = Query(...),
    start: int = Query(1, ge=1),
    end: int = Query(80, ge=1),
) -> Dict[str, Any]:
    try:
        return await anyio.to_thread.run_sync(runner.read_source_snippet, path, start, end)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
