# RaftKV Benchmark Results

## Machine Specs
- **OS:** Windows-11-10.0.26200-SP0
- **Python:** 3.14.5
- **CPU cores (logical):** 12
- **Machine:** AMD64

## 1. LSM-Tree Storage Engine (`raftkv/storage/lsm.py`)
| Mode | Ops | Write Throughput | Read Throughput |
|---|---:|---:|---:|
| **`sync_wal=True` (safe default, fsync per write)** | 200 | 2473.0 ops/s | 1493649.7 ops/s |
| **`sync_wal=False` (no WAL fsync, unsafe on power loss)** | 2000 | 88955.3 ops/s | 1679825.3 ops/s |

## 2. 3-Node Local Raft Cluster — Write Scaling (`sync_wal=True`, append-only `raft.log` + group commit)
| Concurrent Clients | Total Ops | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|
| 1 | 60 | 265.4 ops/s | 3.2 ms | 8.4 ms | 10.4 ms |
| 8 | 80 | 657.3 ops/s | 11.1 ms | 15.8 ms | 20.3 ms |
| 32 | 128 | 861.0 ops/s | 34.4 ms | 38.8 ms | 47.8 ms |
| 128 | 256 | 1075.7 ops/s | 106.0 ms | 119.1 ms | 119.8 ms |

## 3. HTTP Read Latency (100 sequential GETs, 0 ms injected latency)
| Read Mode | p50 | p95 | p99 |
|---|---:|---:|---:|
| Linearizable GET (leader ReadIndex) | 1.0 ms | 2.0 ms | 2.8 ms |
| Stale GET (follower ?stale=1) | 0.2 ms | 0.5 ms | 0.6 ms |

## 4. Leader Crash Failover Time (20 trials per latency level)
| Injected Latency | Trials | Median Failover | p95 Failover |
|---:|---:|---:|---:|
| 0 ms | 20 | 1051.8 ms | 1410.5 ms |
| 50 ms | 20 | 1024.0 ms | 1887.5 ms |
| 100 ms | 20 | 1181.5 ms | 2688.2 ms |
