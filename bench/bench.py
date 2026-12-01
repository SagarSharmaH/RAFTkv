"""
Phase 6: Comprehensive RaftKV Benchmarks.

Measures:
  1. LSM-tree storage engine throughput with sync_wal=True (safe default) vs
     sync_wal=False (unsafe, clearly labelled).
  2. 3-node HTTP Raft cluster write throughput & p50/p95/p99 latency at
     1, 8, 32, and 128 concurrent clients (with group commit + append-only log).
  3. HTTP read latency (p50/p95/p99) for linearizable ReadIndex GET vs ?stale=1.
  4. Leader crash failover time repeated 20 times (median, p95) at 0, 50, 100 ms
     injected network latency.

Writes real measured results to bench/RESULTS.md.
"""

import asyncio
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time

import aiohttp

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from raftkv.storage import LSMTree


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(p * len(sorted_vals)))
    return sorted_vals[idx]


def bench_lsm(n_ops: int, sync_wal: bool) -> dict:
    with tempfile.TemporaryDirectory() as d:
        db = LSMTree(d, sync_wal=sync_wal)
        t0 = time.perf_counter()
        for i in range(n_ops):
            db.put(f"k{i:05d}", f"val-{i}", applied_index=i + 1)
        write_s = time.perf_counter() - t0

        t1 = time.perf_counter()
        for i in range(n_ops):
            assert db.get(f"k{i:05d}") == f"val-{i}"
        read_s = time.perf_counter() - t1
        db.close()
    return {
        "ops": n_ops,
        "sync_wal": sync_wal,
        "write_ops_sec": n_ops / write_s,
        "read_ops_sec": n_ops / read_s,
    }


async def http_json(session, method, url, body=None, timeout=10.0):
    async with session.request(
        method, url, json=body, timeout=aiohttp.ClientTimeout(total=timeout)
    ) as r:
        return r.status, await r.json()


async def get_leader(session, urls, exclude=()):
    for u in urls:
        if u in exclude:
            continue
        try:
            code, s = await http_json(session, "GET", f"{u}/status", timeout=0.8)
            if code == 200 and s.get("role") == "leader" and not s.get("down"):
                return u
        except Exception:
            pass
    return None


async def bench_cluster_async():
    base = 9500
    ports = {f"n{i}": base + i for i in range(1, 4)}
    urls = [f"http://127.0.0.1:{p}" for p in ports.values()]
    d = tempfile.mkdtemp(prefix="raftkv_bench_")
    procs = []
    for nid, port in ports.items():
        peers = ",".join(f"{o}=http://127.0.0.1:{p}" for o, p in ports.items() if o != nid)
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "raftkv.server", "--id", nid,
             "--port", str(port), "--peers", peers, "--data-dir", d],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))

    try:
        conn = aiohttp.TCPConnector(limit=256)
        async with aiohttp.ClientSession(connector=conn) as session:
            leader = None
            for _ in range(100):
                leader = await get_leader(session, urls)
                if leader:
                    break
                await asyncio.sleep(0.1)
            assert leader is not None

            # 1. Write throughput & latency at 1, 8, 32, 128 concurrent clients.
            write_results = []
            for clients in (1, 8, 32, 128):
                ops_per_client = max(2, 128 // clients) if clients >= 32 else (10 if clients == 8 else 60)
                total_ops = clients * ops_per_client
                lat_ms = []

                async def worker(cid: int):
                    for j in range(ops_per_client):
                        t0 = time.perf_counter()
                        code, _ = await http_json(
                            session, "PUT", f"{leader}/kv/c{cid}_{j}", {"value": j}
                        )
                        assert code == 200
                        lat_ms.append((time.perf_counter() - t0) * 1000.0)

                t_start = time.perf_counter()
                await asyncio.gather(*(worker(c) for c in range(clients)))
                elapsed = time.perf_counter() - t_start
                lat_ms.sort()
                write_results.append({
                    "clients": clients,
                    "ops": total_ops,
                    "ops_sec": total_ops / elapsed,
                    "p50": statistics.median(lat_ms),
                    "p95": pct(lat_ms, 0.95),
                    "p99": pct(lat_ms, 0.99),
                })

            # 2. HTTP Read latency: linearizable ReadIndex vs ?stale=1.
            await http_json(session, "PUT", f"{leader}/kv/read_bench", {"value": "ok"})
            follower = next(u for u in urls if u != leader)
            read_results = {}
            for label, target_url in [
                ("Linearizable GET (leader ReadIndex)", f"{leader}/kv/read_bench"),
                ("Stale GET (follower ?stale=1)", f"{follower}/kv/read_bench?stale=1"),
            ]:
                r_lat = []
                for _ in range(100):
                    t0 = time.perf_counter()
                    code, _ = await http_json(session, "GET", target_url)
                    assert code == 200
                    r_lat.append((time.perf_counter() - t0) * 1000.0)
                r_lat.sort()
                read_results[label] = {
                    "p50": statistics.median(r_lat),
                    "p95": pct(r_lat, 0.95),
                    "p99": pct(r_lat, 0.99),
                }

            # 3. Leader failover time repeated 20 times at 0, 50, 100 ms latency.
            failover_results = []
            for lat in (0, 50, 100):
                for u in urls:
                    await http_json(session, "POST", f"{u}/admin/latency", {"ms": lat})
                samples = []
                for _ in range(20):
                    cur = None
                    for _ in range(100):
                        cur = await get_leader(session, urls)
                        if cur:
                            break
                        await asyncio.sleep(0.05)
                    assert cur is not None
                    ft0 = time.perf_counter()
                    await http_json(session, "POST", f"{cur}/admin/crash")
                    nxt = None
                    while time.perf_counter() < ft0 + 10.0:
                        nxt = await get_leader(session, urls, exclude=(cur,))
                        if nxt:
                            break
                        await asyncio.sleep(0.02)
                    assert nxt is not None
                    samples.append((time.perf_counter() - ft0) * 1000.0)
                    await http_json(session, "POST", f"{cur}/admin/recover")
                    await asyncio.sleep(0.15)
                samples.sort()
                failover_results.append({
                    "latency_ms": lat,
                    "runs": len(samples),
                    "median_ms": statistics.median(samples),
                    "p95_ms": pct(samples, 0.95),
                })

            return write_results, read_results, failover_results
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()


def main():
    lsm_safe = bench_lsm(n_ops=200, sync_wal=True)
    lsm_nosync = bench_lsm(n_ops=2000, sync_wal=False)
    write_res, read_res, failover_res = asyncio.run(bench_cluster_async())

    specs = (
        f"- **OS:** {platform.platform()}\n"
        f"- **Python:** {platform.python_version()}\n"
        f"- **CPU cores (logical):** {os.cpu_count()}\n"
        f"- **Machine:** {platform.machine()}"
    )

    write_rows = "\n".join(
        f"| {r['clients']} | {r['ops']} | {r['ops_sec']:.1f} ops/s | {r['p50']:.1f} ms | {r['p95']:.1f} ms | {r['p99']:.1f} ms |"
        for r in write_res
    )
    read_rows = "\n".join(
        f"| {k} | {v['p50']:.1f} ms | {v['p95']:.1f} ms | {v['p99']:.1f} ms |"
        for k, v in read_res.items()
    )
    failover_rows = "\n".join(
        f"| {r['latency_ms']} ms | {r['runs']} | {r['median_ms']:.1f} ms | {r['p95_ms']:.1f} ms |"
        for r in failover_res
    )

    md = f"""# RaftKV Benchmark Results

## Machine Specs
{specs}

## 1. LSM-Tree Storage Engine (`raftkv/storage/lsm.py`)
| Mode | Ops | Write Throughput | Read Throughput |
|---|---:|---:|---:|
| **`sync_wal=True` (safe default, fsync per write)** | {lsm_safe['ops']} | {lsm_safe['write_ops_sec']:.1f} ops/s | {lsm_safe['read_ops_sec']:.1f} ops/s |
| **`sync_wal=False` (no WAL fsync, unsafe on power loss)** | {lsm_nosync['ops']} | {lsm_nosync['write_ops_sec']:.1f} ops/s | {lsm_nosync['read_ops_sec']:.1f} ops/s |

## 2. 3-Node Local Raft Cluster — Write Scaling (`sync_wal=True`, append-only `raft.log` + group commit)
| Concurrent Clients | Total Ops | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|
{write_rows}

## 3. HTTP Read Latency (100 sequential GETs, 0 ms injected latency)
| Read Mode | p50 | p95 | p99 |
|---|---:|---:|---:|
{read_rows}

## 4. Leader Crash Failover Time (20 trials per latency level)
| Injected Latency | Trials | Median Failover | p95 Failover |
|---:|---:|---:|---:|
{failover_rows}
"""
    out = os.path.join(ROOT, "bench", "RESULTS.md")
    with open(out, "w") as f:
        f.write(md)
    print(md)


if __name__ == "__main__":
    main()
