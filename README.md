# RaftKV

Live demo: https://raftkv-664s.onrender.com/ (free tier, may take about a minute to wake)
A fault-tolerant distributed key-value store built from scratch in Python (`asyncio` + `aiohttp`). Implements **Raft consensus** (leader election, log replication, majority commit §5.4.2, §6.4 `ReadIndex` linearizable reads, §7 snapshots & `InstallSnapshot`), an **append-only Raft log (`raft.log`) + group commit**, an **LSM-tree storage engine** (WAL, sorted memtable, immutable SSTables with sparse index & Bloom filters, compaction), a **live visual dashboard**, and a **per-key linearizability checker**.

## Run Locally
```bash
pip install -r requirements.txt
python run_cluster.py                          # starts 3 nodes on :8001 :8002 :8003
# python run_cluster.py --snapshot-threshold 5 # frequent log compaction
# open http://127.0.0.1:8001 in your browser
```

## Run with Docker Compose
```bash
docker compose up --build
# open http://127.0.0.1:8001 in your browser
```

## Try It
```bash
curl -X PUT localhost:8001/kv/name -H "Content-Type: application/json" -d '{"value":"Sagar"}'
curl localhost:8001/kv/name                 # linearizable ReadIndex read (leader only)
curl "localhost:8002/kv/name?stale=1"       # explicitly stale follower read
```

## Tests (CI vs Nightly)
- **Fast suite (runs on every PR/push in `.github/workflows/ci.yml`):**
  ```bash
  pytest -q -m "not slow" tests
  ```
- **Nightly / Slow suite (runs on schedule in CI):**
  ```bash
  pytest -q -m slow tests
  python tools/checker.py --duration 300 --clients 3 --seed 1 --snapshot-threshold 20
  ```

## Architecture
- `raftkv/node.py` & `raftkv/raft_log.py`: Raft state machine with append-only `raft.log`, atomic `meta.json`, group commit, ReadIndex §6.4, and snapshots / `InstallSnapshot` §7
- `raftkv/storage/`: LSM-tree storage engine (`wal.log`, sorted memtable, immutable SSTables with sparse index & double-hashing Bloom filter, compaction, durable `applied_index` in `MANIFEST`)
- `raftkv/server.py`: HTTP API (client KV, Raft RPCs, `/admin/crash`, `/admin/recover`, `/admin/partition`, `/admin/latency`, `/cluster`)
- `raftkv/checker.py` & `tools/checker.py`: Bounded Wing & Gong per-key linearizability checker & standalone nemesis CLI ([`docs/CHECKER.md`](docs/CHECKER.md))
- `dashboard/index.html`: Live cluster view with animated SVG RPCs, side-by-side replicated logs, fault injection, and Chaos Autopilot
- `docs/BUGS-FOUND.md` & `docs/PERFORMANCE.md`: Audit findings, regression tests, and write-path profiling

## Benchmarks (from `bench/RESULTS.md`)
Measured on `Windows-11-10.0.26200-SP0` (`AMD64`, 12 logical cores, Python `3.14.5`) via `python bench/bench.py`:
- **LSM-tree (`sync_wal=True`, safe default):** `2473.0 ops/s` writes, `1493649.7 ops/s` reads (200 ops)
- **LSM-tree (`sync_wal=False`, unsafe):** `88955.3 ops/s` writes, `1679825.3 ops/s` reads (2,000 ops)
- **3-Node HTTP Cluster Write Scaling (`sync_wal=True`, append-only `raft.log` + group commit):**
  - `1` client: `265.4 ops/s` (`3.2 ms` p50 / `8.4 ms` p95 / `10.4 ms` p99)
  - `8` clients: `657.3 ops/s` (`11.1 ms` p50 / `15.8 ms` p95 / `20.3 ms` p99)
  - `32` clients: `861.0 ops/s` (`34.4 ms` p50 / `38.8 ms` p95 / `47.8 ms` p99)
  - `128` clients: `1075.7 ops/s` (`106.0 ms` p50 / `119.1 ms` p95 / `119.8 ms` p99)
- **HTTP Read Latency (100 GETs, 0 ms latency):**
  - Linearizable (`ReadIndex`): `1.0 ms` p50 / `2.0 ms` p95 / `2.8 ms` p99
  - Stale (`?stale=1`): `0.2 ms` p50 / `0.5 ms` p95 / `0.6 ms` p99
- **Leader Failover (20 trials each):** `1051.8 ms` median (`1410.5 ms` p95) at 0 ms; `1024.0 ms` median (`1887.5 ms` p95) at 50 ms; `1181.5 ms` median (`2688.2 ms` p95) at 100 ms
- **5-Minute Chaos Checker (`--clients 3 --snapshot-threshold 20`):**
  - Seed 1 (`docs/checker-report-seed1.txt`): **PASS** (`297.68s`, `5091` ops, `111` faults, `76` keys)
  - Seed 42 (`docs/checker-report-seed42.txt`): **PASS** (`298.25s`, `6225` ops, `98` faults, `76` keys)
