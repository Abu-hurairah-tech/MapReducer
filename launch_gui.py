"""One-command launcher for the MPI MapReduce Studio interactive web GUI.

Usage:
    python launch_gui.py
    python launch_gui.py --port 8010 --no-browser
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
VENV_PYTHON = ROOT / ".venv" / "Scripts" / "python.exe"


def _maybe_reexec_in_venv() -> None:
    if os.environ.get("MR_GUI_IN_VENV") == "1":
        return
    if not VENV_PYTHON.is_file():
        return
    try:
        current = Path(sys.executable).resolve()
        target = VENV_PYTHON.resolve()
    except OSError:
        return
    if current != target:
        env = os.environ.copy()
        env["MR_GUI_IN_VENV"] = "1"
        rc = subprocess.call([str(target), str(Path(__file__).resolve()), *sys.argv[1:]], env=env)
        raise SystemExit(rc)


def _open_browser_when_ready(url: str) -> None:
    health_url = f"{url}/api/health"
    for _ in range(40):
        try:
            with urllib.request.urlopen(health_url, timeout=0.5) as resp:
                if resp.status == 200:
                    webbrowser.open(url)
                    return
        except Exception:
            time.sleep(0.25)


def main() -> int:
    _maybe_reexec_in_venv()

    parser = argparse.ArgumentParser(description="Launch the MPI MapReduce Studio web GUI.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000).")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open the web browser.")
    args = parser.parse_args()

    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))

    import uvicorn

    url = f"http://{args.host}:{args.port}"
    print(f"Starting MPI MapReduce Studio at {url}", flush=True)
    if not args.no_browser:
        threading.Thread(target=_open_browser_when_ready, args=(url,), daemon=True).start()

    uvicorn.run("gui.server:app", host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
