# RaftKV Write-Path Profile & Persistence Optimization

Measured on the same machine (`Windows-11-10.0.26200-SP0`, `AMD64`, 12 logical cores, Python `3.14.5`) with `sync_wal=True` (safe default).

## 1. Write-Path Profile (Before vs After)

### Before (`state.json` full-rewrite persistence)
- **Fsyncs per single write (3-node cluster): 9 fsyncs**
  1. Leader `submit()`: 1× `state.json` rewrite + `fsync`
  2. Followers `on_append_entries()` (×2): 2× `state.json` rewrite + `fsync`
  3. Leader `_advance_commit()`: 1× `state.json` rewrite + `fsync` (persisting `commit_index`) + 1× LSM `wal.log` `fsync`
  4. Followers `on_append_entries()` commit advance (×2): 2× `state.json` rewrite + `fsync` + 2× LSM `wal.log` `fsync`
- **Log persistence cost:** O(N) rewrite of the entire `state.json` on every append.
- **Replication:** Immediate `_broadcast()`, but no group commit or per-peer replication coalescing.

### After (Append-only `raft.log` + `meta.json` + Group Commit)
- **Fsyncs per write batch (3-node cluster):**
  - `commit_index` is volatile (Raft Figure 2); `meta.json` is only written on `term`, `voted_for`, or snapshot changes (0 `meta.json` fsyncs during normal writes).
  - Concurrent `submit()` calls share **1** `raft.log` `append_batch` `fsync` on the leader, **1** `AppendEntries` round (coalesced via `_replicating` / `_need_replicate`), and **1** `raft.log` `append_batch` `fsync` per follower, plus LSM `wal.log` `fsync` on `_apply()`.
- **Log persistence cost:** O(1) append per batch.

## 2. Persistence Micro-Benchmark (`fsync` per append)
| Log Size | Before (`state.json` rewrite) | After (`raft.log` append) | Speedup |
|---|---:|---:|---:|
| 10 entries | 1.51 ms/fsync | 0.71 ms/fsync | 2.1× |
| 200 entries | 2.40 ms/fsync | 0.67 ms/fsync | 3.6× |
| 1,000 entries | 5.89 ms/fsync | 0.62 ms/fsync | 9.5× |

## 3. End-to-End 3-Node Cluster Throughput (`sync_wal=True`)
| Workload | Before | After | Speedup |
|---|---:|---:|---:|
| 1 client sequential writes | 30.6 ops/s (32.8 ms p50) | 265.4 ops/s (3.2 ms p50) | **8.7×** |
| 8 concurrent clients | — | 657.3 ops/s (11.1 ms p50) | — |
| 32 concurrent clients | — | 861.0 ops/s (34.4 ms p50) | — |
| 128 concurrent clients (group commit) | — | 1075.7 ops/s (106.0 ms p50) | **35.2×** vs 1-client before |
