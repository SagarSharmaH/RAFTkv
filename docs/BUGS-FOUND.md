# Bugs Found & Fixed During Audit (Phases 2–5)

Each bug below was discovered during the audit and hardened with a regression test. Reproducing the old code causes the corresponding test to fail as documented.

## 1. ReadIndex Missing Current-Term Commit Barrier (Phase 2 / Raft §6.4)
- **Location:** `raftkv/node.py` (`RaftNode.read_index`)
- **Bug:** `read_index()` snapshotted `self.commit_index` and sent a heartbeat round immediately after leader election, without first waiting for an entry from `self.term` (the leader no-op) to commit. A newly elected leader could have a `commit_index` that had not yet advanced to include all prior-term committed entries.
- **Fix:** Added a barrier in `read_index()` waiting until `self._log_term(self.commit_index) == self.term` (triggering `_broadcast()` if needed) before snapshotting `read_idx` and probing quorum.
- **Regression test:** `tests/test_node_unit.py::TestReadIndexAndDurableApply::test_read_index_waits_for_current_term_noop_commit`
- **Failure when reverted:** Without the barrier, `await n1.read_index()` returns immediately while `n1.commit_index == 1` (`term == 1`), failing `assert n1.commit_index >= 2` and `assert n1.log[n1.commit_index]["term"] == 2`.

## 2. LSM Compaction Deleted Old SSTables Before Updating `MANIFEST` (Phase 3)
- **Location:** `raftkv/storage/lsm.py` (`LSMTree._compact`)
- **Bug:** `_compact()` unlinked `old_paths` *before* calling `self._save_manifest()`. A crash between `os.remove(p)` and `os.replace(tmp, MANIFEST)` left `MANIFEST` pointing to deleted `.sst` files, losing committed keys on reopen.
- **Fix:** Update `self._sstables = [new_reader]` and call `self._save_manifest()` (atomic `tmp` + `fsync` + `os.replace`) **before** closing and unlinking old `.sst` files.
- **Regression test:** `tests/test_lsm.py::test_lsm_crash_during_compaction_after_manifest_update`
- **Failure when reverted:** Reopening `LSMTree` after a crash during compaction with old files missing fails `assert db2.get("a") == "1"` (returns `None` when `MANIFEST` still references missing files).

## 3. LSM `get()` Ignored Tombstones in Newer SSTables (Phase 3)
- **Location:** `raftkv/storage/lsm.py` (`LSMTree.get`)
- **Bug:** `get()` iterated `sst.get(key)` and treated `None` as "not present", continuing to older SSTables even when the newer SSTable contained a tombstone for `key`. Deleted keys resurrected from older SSTables.
- **Fix:** Route SSTable lookups through `_get_with_tombstone_awareness(key)` (`_sst_get_raw`) so a tombstone in a newer SSTable immediately returns `None`.
- **Regression test:** `tests/test_lsm.py::test_lsm_flush_tombstone_and_compaction` & `test_lsm_randomized_differential`
- **Failure when reverted:** `db.get("k01")` returns `"v1"` from an older SSTable instead of `None` after deletion and flush.

## 4. LSM `_recover_wal()` Failed to Advance `_wal_seq` Past Flushed Records (Phase 3)
- **Location:** `raftkv/storage/lsm.py` (`LSMTree._recover_wal`, `_load_manifest`)
- **Bug:** When all WAL entries had `seq <= self._flushed_seq`, `_recover_wal()` skipped them via `continue` before updating `self._wal_seq`, leaving `self._wal_seq = 0`. Subsequent writes received `seq = 1 <= _flushed_seq` and were skipped on the next restart.
- **Fix:** Initialize `self._wal_seq = max(self._wal_seq, self._flushed_seq)` in `_load_manifest()` and update `self._wal_seq = max(self._wal_seq, seq)` for every valid WAL record.
- **Regression test:** `tests/test_lsm.py::test_lsm_randomized_differential` (with random `flush` + `reopen` cycles)
- **Failure when reverted:** After flushing and reopening, newly written keys disappear on the subsequent `reopen`, failing `assert db.get(k) == ref.get(k)`.

## 5. LSM Flush Filename Collision Within Same Millisecond (Phase 3)
- **Location:** `raftkv/storage/lsm.py` (`LSMTree._flush_memtable`, `_compact`)
- **Bug:** SSTable filenames used `int(time.time() * 1000)`. Two flushes in the same millisecond generated the same filename, causing `os.replace` to overwrite or fail with `PermissionError` on Windows.
- **Fix:** Added a monotonic `self._sst_seq` counter persisted in `MANIFEST`.
- **Regression test:** `tests/test_lsm.py::test_lsm_randomized_differential`
- **Failure when reverted:** Rapid flushes within 1 ms raise `PermissionError` on Windows or overwrite an active SSTable.

## 6. `on_install_snapshot` Checked `snapshot_index` Instead of `commit_index` (Phase 4 / Raft §7)
- **Location:** `raftkv/node.py` (`RaftNode.on_install_snapshot`)
- **Bug:** Checked `if idx <= self.snapshot_index:` instead of `if idx <= self.commit_index:`. A stale snapshot with `snapshot_index < idx <= commit_index` was accepted instead of ignored.
- **Fix:** Changed guard to `if idx <= self.commit_index: return {"term": self.term}`.
- **Regression test:** `tests/test_node_unit.py::TestSnapshots::test_install_snapshot_ignores_stale_snapshot`
- **Failure when reverted:** With `commit_index=5, snapshot_index=0`, an incoming snapshot at `idx=5` overwrites `n2.kv` with `"stale_overwrite"`, failing `assert n2.kv == {"keep": "yes"}`.

## 7. `LSMTree.close()` Was Not Idempotent (Phase 3 / Audit)
- **Location:** `raftkv/storage/lsm.py` (`LSMTree.close`)
- **Bug:** Calling `close()` twice raised `ValueError: flush of closed file` on `self._wal.flush()`.
- **Fix:** Guarded `close()` with `if self._wal.closed: return`.
- **Regression test:** `tests/test_node_unit.py::TestReadIndexAndDurableApply::test_restart_restores_last_applied_without_full_replay` (teardown).
