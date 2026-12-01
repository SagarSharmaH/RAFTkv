"""
LSM-Tree storage engine (Log-Structured Merge-Tree).

Architecture
------------

Write path:
  1. Append to WAL (write-ahead log) for crash safety.
  2. Insert into the in-memory *memtable* (sorted dict).
  3. When memtable reaches MEMTABLE_MAX_BYTES, flush it to a new SSTable
     (Level-0) and clear the memtable.

Read path:
  1. Check memtable first.
  2. Check SSTables newest-first (each has a Bloom filter to skip misses fast).
  3. Return the first non-tombstone match, or None.

Compaction (simple, synchronous for correctness):
  When there are more than COMPACT_THRESHOLD L0 SSTables, merge them all into
  one new SSTable, dropping overwritten keys and dead tombstones (a key whose
  latest entry is a tombstone and that also appears in no other SSTable gets
  dropped entirely).  This keeps read amplification bounded.

Crash recovery:
  On open, replay any WAL entries that belong to records not yet flushed to an
  SSTable (WAL records with seq > last_flushed_seq).

Public interface::

    db = LSMTree(directory)
    db.put("key", "value")
    db.delete("key")
    db.get("key")          # → str | None
    db.scan()              # → Iterator[(key, value)]  (live keys only)
    db.close()
"""

import json
import os
import struct
import threading
import time
from typing import Iterator, Optional

from .sstable import SSTableReader, SSTableWriter

MEMTABLE_MAX_BYTES = 1 * 1024 * 1024   # 1 MiB trigger for flush
COMPACT_THRESHOLD  = 4                   # merge when L0 SSTable count ≥ this

_TOMBSTONE = object()   # sentinel in memtable


class LSMTree:
    """Thread-safe LSM-Tree with WAL, memtable, SSTables, and compaction."""

    def __init__(self, directory: str, sync_wal: bool = True):
        os.makedirs(directory, exist_ok=True)
        self._dir = directory
        self._sync_wal = sync_wal
        self._lock = threading.Lock()

        # In-memory structures.
        self._memtable: dict[str, object] = {}  # key → value | _TOMBSTONE
        self._memtable_bytes = 0

        # On-disk SSTables, newest first.
        self._sstables: list[SSTableReader] = []

        # WAL sequence counter, last flushed seq, SSTable counter, and Raft applied_index.
        self._wal_seq = 0
        self._flushed_seq = 0
        self._sst_seq = 0
        self.applied_index = 0

        self._load_manifest()
        self._recover_wal()
        self._open_wal()
        self._maybe_compact()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def put(self, key: str, value, applied_index: Optional[int] = None):
        with self._lock:
            if applied_index is not None:
                self.applied_index = max(self.applied_index, applied_index)
            self._wal_write("put", key, value)
            self._mem_insert(key, value)
            self._maybe_flush()

    def delete(self, key: str, applied_index: Optional[int] = None):
        with self._lock:
            if applied_index is not None:
                self.applied_index = max(self.applied_index, applied_index)
            self._wal_write("del", key, None)
            self._mem_insert(key, _TOMBSTONE)
            self._maybe_flush()

    def record_applied(self, applied_index: int):
        """Durably record a Raft applied index (e.g., for no-op entries)."""
        with self._lock:
            if applied_index > self.applied_index:
                self.applied_index = applied_index
                self._wal_write("noop", "", None)

    def get(self, key: str):
        with self._lock:
            # 1. Check memtable.
            if key in self._memtable:
                v = self._memtable[key]
                return None if v is _TOMBSTONE else v

            # 2. Check SSTables newest-first with tombstone awareness.
            return self._get_with_tombstone_awareness(key)

    def scan(self) -> Iterator[tuple[str, str]]:
        """Yield live (key, value) pairs in sorted key order."""
        with self._lock:
            # Merge-sort memtable and all SSTables.
            seen: dict[str, Optional[str]] = {}
            # Oldest SSTables first so newer data overwrites.
            for sst in reversed(self._sstables):
                for k, v in sst.scan():
                    seen[k] = v
            # Memtable overwrites everything.
            for k, v in self._memtable.items():
                seen[k] = None if v is _TOMBSTONE else v
            for k in sorted(seen):
                if seen[k] is not None:
                    yield k, seen[k]

    def close(self):
        with self._lock:
            if self._wal.closed:
                return
            if self._memtable:
                self._flush_memtable()
            self._wal.flush()
            self._wal.close()
            for sst in self._sstables:
                sst.close()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_with_tombstone_awareness(self, key: str) -> Optional[str]:
        """
        Walk SSTables newest-first; return value or None (including tombstones
        that shadow older values).  Called only after memtable miss.
        """
        for sst in self._sstables:
            # We need to check if the SSTable *has* the key at all, not just
            # whether it has a live value.  Walk the data records for this key.
            result = self._sst_get_raw(sst, key)
            if result is not _TOMBSTONE and result is not None:
                return result  # live value found
            if result is _TOMBSTONE:
                return None    # tombstone — key is deleted
            # result is None → key not in this SSTable, try next
        return None

    @staticmethod
    def _sst_get_raw(sst: SSTableReader, key: str):
        """
        Return _TOMBSTONE if key is tombstoned, the value if live, or None
        if the key is not in this SSTable.
        """
        # Note: tombstones are not added to the Bloom filter, so we only skip
        # via Bloom filter if we also check or if we scan; actually tombstones
        # in SSTableReader._bloom are absent, so we must not skip via _bloom
        # when checking for tombstones unless tombstones are in _bloom.
        from .sstable import _read_record
        f = sst._f
        # Binary-search sparse index.
        idx = sst._index
        lo, hi = 0, len(idx) - 1
        start = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            if idx[mid][0] <= key:
                start = idx[mid][1]
                lo = mid + 1
            else:
                hi = mid - 1
        f.seek(start)
        while f.tell() < sst._index_offset:
            k, v, is_tombstone = _read_record(f)
            if k is None:
                break
            if k == key:
                return _TOMBSTONE if is_tombstone else v
            if k > key:
                break
        return None  # key not in this SSTable

    # --- WAL ---

    def _open_wal(self):
        self._wal_path = os.path.join(self._dir, "wal.log")
        self._wal = open(self._wal_path, "ab")

    def _wal_write(self, op: str, key: str, value):
        self._wal_seq += 1
        record = json.dumps({"seq": self._wal_seq, "op": op,
                             "key": key, "val": value,
                             "applied": self.applied_index}) + "\n"
        self._wal.write(record.encode())
        self._wal.flush()
        if self._sync_wal:
            os.fsync(self._wal.fileno())

    def _recover_wal(self):
        """Replay WAL records with seq > self._flushed_seq into memtable."""
        wal_path = os.path.join(self._dir, "wal.log")
        if not os.path.exists(wal_path):
            return
        with open(wal_path, "rb") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line.decode("utf-8"))
                    seq = int(r["seq"])
                    op = r["op"]
                except (json.JSONDecodeError, UnicodeDecodeError, KeyError, TypeError, ValueError):
                    continue  # truncated or corrupt record — safe to ignore
                self._wal_seq = max(self._wal_seq, seq)
                if "applied" in r and isinstance(r["applied"], int):
                    self.applied_index = max(self.applied_index, r["applied"])
                if seq <= self._flushed_seq:
                    continue  # already flushed to SSTable
                if op == "put":
                    self._mem_insert(r["key"], r["val"])
                elif op == "del":
                    self._mem_insert(r["key"], _TOMBSTONE)

    # --- Manifest (tracks which SSTables exist and the flushed WAL seq) ---

    def _manifest_path(self) -> str:
        return os.path.join(self._dir, "MANIFEST")

    def _load_manifest(self):
        p = self._manifest_path()
        if not os.path.exists(p):
            return
        with open(p) as f:
            m = json.load(f)
        self._flushed_seq = m.get("flushed_seq", 0)
        self._wal_seq = max(self._wal_seq, self._flushed_seq)
        self._sst_seq = m.get("sst_seq", 0)
        self.applied_index = m.get("applied_index", 0)
        for name in m.get("sstables", []):
            path = os.path.join(self._dir, name)
            if os.path.exists(path):
                self._sstables.append(SSTableReader(path))

    def _save_manifest(self):
        names = [os.path.basename(sst.path) for sst in self._sstables]
        tmp = self._manifest_path() + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"flushed_seq": self._flushed_seq,
                       "sst_seq": self._sst_seq,
                       "applied_index": self.applied_index,
                       "sstables": names}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._manifest_path())

    # --- Memtable ---

    def _mem_insert(self, key: str, value):
        old = self._memtable.get(key)
        # Update byte estimate.
        old_bytes = len(key) + (len(old) if isinstance(old, str) else 8)
        new_bytes = len(key) + (len(value) if isinstance(value, str) else 8)
        self._memtable_bytes += new_bytes - old_bytes
        self._memtable[key] = value

    def _maybe_flush(self):
        if self._memtable_bytes >= MEMTABLE_MAX_BYTES:
            self._flush_memtable()

    def _flush_memtable(self):
        """Sort memtable and write it to a new SSTable (L0)."""
        self._sst_seq += 1
        name = f"sst_{self._sst_seq:08d}.sst"
        path = os.path.join(self._dir, name)
        writer = SSTableWriter(path)
        for key in sorted(self._memtable):
            val = self._memtable[key]
            writer.add(key, None if val is _TOMBSTONE else val)
        reader = writer.finish()
        # Prepend (newest first).
        self._sstables.insert(0, reader)
        self._flushed_seq = self._wal_seq
        self._memtable.clear()
        self._memtable_bytes = 0
        self._save_manifest()
        self._maybe_compact()

    # --- Compaction ---

    def _maybe_compact(self):
        if len(self._sstables) >= COMPACT_THRESHOLD:
            self._compact()

    def _compact(self):
        """
        Merge all current SSTables into one, dropping:
          - keys whose newest entry is a tombstone (the tombstone is absorbed).
          - older versions of keys overwritten by newer SSTables.

        This is a simple "full compaction"; production systems use levelled or
        tiered strategies but the correctness guarantees are identical.
        """
        # Collect every (key, value) pair, newest SSTable wins.
        # _sstables is ordered newest-first, so iterate reversed to let
        # newer entries overwrite older ones in a dict.
        merged: dict[str, Optional[str]] = {}
        for sst in reversed(self._sstables):
            for key, val in sst.scan():
                merged[key] = val

        self._sst_seq += 1
        name = f"sst_{self._sst_seq:08d}_compact.sst"
        path = os.path.join(self._dir, name)
        writer = SSTableWriter(path, bloom_capacity=max(len(merged), 1000))
        for key in sorted(merged):
            val = merged[key]
            if val is None:
                # Tombstone — dropped because full compaction merges every SSTable.
                continue
            writer.add(key, val)

        new_reader = writer.finish()

        # Update MANIFEST durably BEFORE closing/deleting old SSTables so a crash
        # before deletion leaves MANIFEST pointing to the valid compacted file.
        old_ssts = self._sstables
        self._sstables = [new_reader]
        self._save_manifest()

        for sst in old_ssts:
            p = sst.path
            sst.close()
            try:
                os.remove(p)
            except OSError:
                pass

    def reset_from_snapshot(self, data: dict, applied_index: int):
        """Atomically replace LSM state with a Raft snapshot."""
        with self._lock:
            self._sst_seq += 1
            name = f"sst_{self._sst_seq:08d}_snap.sst"
            path = os.path.join(self._dir, name)
            writer = SSTableWriter(path, bloom_capacity=max(len(data), 1000))
            for key in sorted(data):
                writer.add(key, data[key])
            new_reader = writer.finish()

            old_ssts = self._sstables
            self._sstables = [new_reader]
            self._memtable.clear()
            self._memtable_bytes = 0
            self._flushed_seq = self._wal_seq
            self.applied_index = applied_index
            self._save_manifest()

            for sst in old_ssts:
                p = sst.path
                sst.close()
                try:
                    os.remove(p)
                except OSError:
                    pass
