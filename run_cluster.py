"""Launch a local N-node RaftKV cluster. Ctrl+C stops everything."""
import argparse
import subprocess
import sys

ap = argparse.ArgumentParser()
ap.add_argument("--nodes", type=int, default=3)
ap.add_argument("--base-port", type=int, default=8000)
ap.add_argument("--data-dir", default="data")
ap.add_argument("--snapshot-threshold", type=int, default=100)
a = ap.parse_args()

ports = {f"n{i}": a.base_port + i for i in range(1, a.nodes + 1)}
procs = []
for nid, port in ports.items():
    peers = ",".join(f"{o}=http://127.0.0.1:{p}" for o, p in ports.items() if o != nid)
    procs.append(subprocess.Popen([sys.executable, "-m", "raftkv.server", "--id", nid,
                                   "--port", str(port), "--peers", peers,
                                   "--data-dir", a.data_dir,
                                   "--snapshot-threshold", str(a.snapshot_threshold)]))
print("Cluster up. Dashboard: " + ", ".join(f"http://127.0.0.1:{p}" for p in ports.values()))
try:
    for p in procs:
        p.wait()
except KeyboardInterrupt:
    pass
finally:
    for p in procs:
        p.terminate()
