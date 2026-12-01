"""
Single-container demo launcher for RaftKV.

- Wipes the data directory on start
- Starts 3 RaftKV node servers on 127.0.0.1:8001, :8002, :8003
- Starts the public aiohttp gateway on 0.0.0.0:$PORT (default 8080)
- Handles SIGTERM/SIGINT cleanly
- Periodically resets cluster data every DEMO_RESET_HOURS (default 4h)
"""

import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request

DATA_DIR = os.environ.get("DATA_DIR", "/tmp/raftkv_demo_data")
RESET_HOURS = float(os.environ.get("DEMO_RESET_HOURS", "4"))

NODES = {
    "n1": 8001,
    "n2": 8002,
    "n3": 8003,
}


def start_nodes(data_dir: str) -> list[subprocess.Popen]:
    shutil.rmtree(data_dir, ignore_errors=True)
    os.makedirs(data_dir, exist_ok=True)
    procs = []
    for nid, port in NODES.items():
        peers = ",".join(f"{o}=http://127.0.0.1:{p}" for o, p in NODES.items() if o != nid)
        procs.append(subprocess.Popen([
            sys.executable, "-m", "raftkv.server",
            "--id", nid, "--host", "127.0.0.1", "--port", str(port),
            "--peers", peers, "--data-dir", data_dir,
        ]))
    return procs


def stop_procs(procs: list[subprocess.Popen]):
    for p in procs:
        if p.poll() is None:
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()


def wait_for_leader(timeout: float = 15.0):
    """Wait until at least one internal node is elected leader before starting gateway."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for port in NODES.values():
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/status", timeout=0.6) as r:
                    if r.status == 200:
                        st = json.loads(r.read())
                        if st.get("role") == "leader" and not st.get("down"):
                            return
            except Exception:
                pass
        time.sleep(0.15)


def main():
    os.environ.setdefault("DEMO_MODE", "1")
    port = os.environ.get("PORT", "8080")
    lock = threading.Lock()
    node_procs = start_nodes(DATA_DIR)
    wait_for_leader()
    gw_proc = subprocess.Popen([sys.executable, "-m", "raftkv.gateway"])

    stopping = threading.Event()

    def shutdown(*_):
        stopping.set()
        with lock:
            stop_procs([gw_proc] + node_procs)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    def reset_loop():
        interval = max(60.0, RESET_HOURS * 3600.0)
        while not stopping.wait(interval):
            with lock:
                if stopping.is_set():
                    break
                stop_procs(node_procs)
                node_procs[:] = start_nodes(DATA_DIR)

    threading.Thread(target=reset_loop, daemon=True).start()
    print(f"RaftKV demo running on 0.0.0.0:{port} (reset every {RESET_HOURS}h)", flush=True)

    try:
        while not stopping.is_set():
            if gw_proc.poll() is not None:
                break
            time.sleep(0.5)
    finally:
        shutdown()


if __name__ == "__main__":
    main()
