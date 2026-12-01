"""
Standalone CLI linearizability checker & nemesis for RaftKV.

Runs N concurrent clients issuing linearizable PUT/DELETE/GET operations
(no ?stale=1) against a live cluster while a nemesis randomly injects crashes,
recoveries, network partitions, and latency. Records every operation with
monotonic timestamps, saves the history to JSON, and verifies per-key
linearizability using raftkv.checker.check_key_history().

Usage:
  python tools/checker.py --duration 300 --clients 3 --seed 1 --snapshot-threshold 20
"""

import argparse
import asyncio
import json
import os
import random
import subprocess
import sys
import tempfile
import time

import aiohttp

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from raftkv.checker import OpEvent, check_key_history, classify_outcome


async def http_json(session, method, url, body=None, timeout=2.5):
    try:
        async with session.request(
            method, url, json=body,
            timeout=aiohttp.ClientTimeout(total=timeout),
        ) as r:
            try:
                data = await r.json()
            except Exception:
                data = {}
            return r.status, data
    except Exception:
        return None, None


async def run_checker(args):
    rng = random.Random(args.seed)
    procs = []
    tmpdir = None

    if args.nodes:
        node_urls = [u.strip().rstrip("/") for u in args.nodes.split(",") if u.strip()]
    else:
        tmpdir = tempfile.mkdtemp(prefix="raftkv_chk_")
        base = 9400
        ports = {f"n{i}": base + i for i in range(1, 4)}
        node_urls = [f"http://127.0.0.1:{p}" for p in ports.values()]
        for nid, port in ports.items():
            peers = ",".join(f"{o}=http://127.0.0.1:{p}" for o, p in ports.items() if o != nid)
            procs.append(subprocess.Popen(
                [sys.executable, "-m", "raftkv.server", "--id", nid,
                 "--port", str(port), "--peers", peers, "--data-dir", tmpdir,
                 "--snapshot-threshold", str(args.snapshot_threshold)],
                cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            ))

    history: list[OpEvent] = []
    outcomes = {"ok": 0, "not_found": 0, "rejected": 0, "indeterminate": 0}
    faults = {"crashes": 0, "recovers": 0, "partitions": 0, "heals": 0, "latency_changes": 0}
    seq = 0
    epoch = 0

    try:
        async with aiohttp.ClientSession() as session:
            # Wait for cluster to come up and elect a leader.
            up_deadline = time.monotonic() + 15.0
            while time.monotonic() < up_deadline:
                st = await asyncio.gather(*(http_json(session, "GET", f"{u}/status", timeout=1.0) for u in node_urls))
                if all(code == 200 for code, _ in st) and any(b.get("role") == "leader" for _, b in st if b):
                    break
                await asyncio.sleep(0.15)

            t_start = time.monotonic()
            t_end = t_start + args.duration
            stop_clients = asyncio.Event()
            known_leader = [node_urls[0]]

            async def client_worker(cid: int):
                nonlocal seq
                while not stop_clients.is_set():
                    key = f"e{epoch}-k{rng.randrange(4)}"
                    op = rng.choices(["put", "delete", "get"], weights=[50, 15, 35])[0]
                    target = known_leader[0] if rng.random() < 0.85 else rng.choice(node_urls)
                    t0 = time.monotonic() - t_start
                    if op == "put":
                        seq += 1
                        val = f"c{cid}-{seq}"
                        code, body = await http_json(session, "PUT", f"{target}/kv/{key}", {"value": val})
                        t1 = time.monotonic() - t_start
                        out = classify_outcome("put", code, body)
                        history.append(OpEvent("put", key, val, t0, t1, out))
                    elif op == "delete":
                        code, body = await http_json(session, "DELETE", f"{target}/kv/{key}")
                        t1 = time.monotonic() - t_start
                        out = classify_outcome("delete", code, body)
                        history.append(OpEvent("delete", key, None, t0, t1, out))
                    else:
                        # Linearizable GET only (never ?stale=1).
                        code, body = await http_json(session, "GET", f"{target}/kv/{key}")
                        t1 = time.monotonic() - t_start
                        out = classify_outcome("get", code, body)
                        val = body.get("value") if (out == "ok" and body) else None
                        history.append(OpEvent("get", key, val, t0, t1, out))
                    outcomes[out] += 1

                    # Update leader hint if redirected or refresh occasionally.
                    if code == 409 and body and body.get("leader"):
                        for u in node_urls:
                            st_c, st_b = await http_json(session, "GET", f"{u}/status", timeout=0.6)
                            if st_c == 200 and st_b and st_b.get("role") == "leader" and not st_b.get("down"):
                                known_leader[0] = u
                                break
                    await asyncio.sleep(rng.uniform(0.05, 0.15))

            async def nemesis_worker():
                nonlocal epoch
                crashed = set()
                partitioned = set()
                next_epoch = t_start + 15.0
                while time.monotonic() < t_end - 3.0:
                    await asyncio.sleep(rng.uniform(1.5, 3.0))
                    if time.monotonic() >= t_end - 3.0:
                        break
                    now = time.monotonic()
                    if now >= next_epoch:
                        epoch += 1
                        next_epoch = now + 15.0

                    # Keep majority healthy often enough to make progress.
                    if len(crashed | partitioned) >= (len(node_urls) + 1) // 2:
                        for u in list(crashed):
                            await http_json(session, "POST", f"{u}/admin/recover")
                            crashed.discard(u)
                            faults["recovers"] += 1
                        for u in list(partitioned):
                            await http_json(session, "POST", f"{u}/admin/partition", {"isolate": False})
                            partitioned.discard(u)
                            faults["heals"] += 1
                        continue

                    action = rng.choices(["crash", "recover", "partition", "heal", "latency"],
                                         weights=[25, 25, 20, 20, 10])[0]
                    u = rng.choice(node_urls)
                    if action == "crash" and u not in crashed:
                        await http_json(session, "POST", f"{u}/admin/crash")
                        crashed.add(u)
                        faults["crashes"] += 1
                    elif action == "recover" and crashed:
                        ru = rng.choice(list(crashed))
                        await http_json(session, "POST", f"{ru}/admin/recover")
                        crashed.discard(ru)
                        faults["recovers"] += 1
                    elif action == "partition" and u not in partitioned:
                        await http_json(session, "POST", f"{u}/admin/partition", {"isolate": True})
                        partitioned.add(u)
                        faults["partitions"] += 1
                    elif action == "heal" and partitioned:
                        pu = rng.choice(list(partitioned))
                        await http_json(session, "POST", f"{pu}/admin/partition", {"isolate": False})
                        partitioned.discard(pu)
                        faults["heals"] += 1
                    elif action == "latency":
                        ms = rng.choice([0, 25, 50, 100])
                        await http_json(session, "POST", f"{u}/admin/latency", {"ms": ms})
                        faults["latency_changes"] += 1

            clients = [asyncio.create_task(client_worker(i)) for i in range(args.clients)]
            nemesis = asyncio.create_task(nemesis_worker())
            await nemesis
            stop_clients.set()
            await asyncio.gather(*clients)

            # Heal all nodes & clear latency for final read check.
            for u in node_urls:
                await http_json(session, "POST", f"{u}/admin/recover")
                await http_json(session, "POST", f"{u}/admin/partition", {"isolate": False})
                await http_json(session, "POST", f"{u}/admin/latency", {"ms": 0})
            await asyncio.sleep(0.5)

            elapsed = time.monotonic() - t_start

        # Save JSON history.
        out_path = args.out or os.path.join(tmpdir or ".", "checker-history.json")
        with open(out_path, "w") as f:
            json.dump([e.__dict__ for e in history], f, indent=2)

        # Group by key and verify.
        by_key: dict[str, list[OpEvent]] = {}
        for e in history:
            by_key.setdefault(e.key, []).append(e)

        overall = "PASS"
        failures = []
        inconclusive = []
        for k in sorted(by_key):
            st, info = check_key_history(by_key[k])
            if st == "FAIL":
                overall = "FAIL"
                failures.append((k, info))
            elif st == "INCONCLUSIVE":
                if overall == "PASS":
                    overall = "INCONCLUSIVE"
                inconclusive.append((k, info))

        lines = [
            f"RaftKV Linearizability Checker Report: {overall}",
            f"Duration: {elapsed:.2f}s | Clients: {args.clients} | Seed: {args.seed} | Snapshot threshold: {args.snapshot_threshold}",
            f"Total ops: {len(history)} | Outcomes: {json.dumps(outcomes)}",
            f"Faults injected: {json.dumps(faults)}",
            f"Keys checked: {len(by_key)} | History saved: {out_path}",
        ]
        if failures:
            lines.append("Counterexamples:")
            for k, info in failures:
                lines.append(f"  - [{k}] {info}")
        if inconclusive:
            lines.append("Inconclusive keys:")
            for k, info in inconclusive:
                lines.append(f"  - [{k}] {info}")

        report = "\n".join(lines)
        print(report)
        return 0 if overall == "PASS" else 1
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()


def main():
    ap = argparse.ArgumentParser(description="Standalone RaftKV linearizability checker")
    ap.add_argument("--duration", type=float, default=30.0)
    ap.add_argument("--clients", type=int, default=3)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--snapshot-threshold", type=int, default=20)
    ap.add_argument("--nodes", default="", help="Comma-separated node URLs (optional)")
    ap.add_argument("--out", default="", help="Path to write JSON history")
    args = ap.parse_args()
    sys.exit(asyncio.run(run_checker(args)))


if __name__ == "__main__":
    main()
