"""Unit tests for the LSM-tree storage engine (WAL, memtable, SSTables, Bloom filter, compaction, crash safety)."""
import os
import random
import tempfile

from raftkv.storage import LSMTree
from raftkv.storage import lsm as lsm_mod
from raftkv.storage.bloom import BloomFilter
from raftkv.storage.sstable import SSTableWriter


def test_bloom_filter_false_negatives_and_fp_rate():
    n_items = 2000
    bf = BloomFilter(capacity=n_items, error_rate=0.01)
    inserted = [f"key-{i}" for i in range(n_items)]
    for k in inserted:
        bf.add(k)

    # Zero false negatives allowed.
    for k in inserted:
        assert k in bf

    # Measure false positive rate on 5,000 disjoint keys.
    probes = 5000
    fps = sum(1 for i in range(probes) if f"miss-{i}" in bf)
    fp_rate = fps / probes
    assert fp_rate < 0.03, f"Bloom FP rate too high: {fp_rate:.4f}"


def test_lsm_put_get_delete_scan():
    with tempfile.TemporaryDirectory() as d:
        db = LSMTree(d)
        db.put("b", 2, applied_index=1)
        db.put("a", "one", applied_index=2)
        db.put("c", {"nested": True}, applied_index=3)
        assert db.applied_index == 3
        assert db.get("a") == "one"
        assert db.get("b") == 2
        assert db.get("c") == {"nested": True}
        assert db.get("missing") is None

        db.delete("b", applied_index=4)
        assert db.applied_index == 4
        assert db.get("b") is None
        assert list(db.scan()) == [("a", "one"), ("c", {"nested": True})]
        db.close()


def test_lsm_flush_tombstone_and_compaction(monkeypatch):
    monkeypatch.setattr(lsm_mod, "MEMTABLE_MAX_BYTES", 64)
    monkeypatch.setattr(lsm_mod, "COMPACT_THRESHOLD", 3)

    with tempfile.TemporaryDirectory() as d:
        db = LSMTree(d)
        for i in range(20):
            db.put(f"k{i:02d}", f"v{i}", applied_index=i + 1)
        db.put("k00", "updated", applied_index=21)
        db.delete("k01", applied_index=22)
        db._flush_memtable()

        assert db.get("k00") == "updated"
        assert db.get("k01") is None
        assert db.get("k19") == "v19"
        assert len(db._sstables) <= 2
        db.close()

        db2 = LSMTree(d)
        assert db2.applied_index == 22
        assert db2.get("k00") == "updated"
        assert db2.get("k01") is None
        assert db2.get("k19") == "v19"
        db2.close()


def test_lsm_crash_truncated_and_corrupt_wal():
    with tempfile.TemporaryDirectory() as d:
        db = LSMTree(d, sync_wal=False)
        db.put("good1", "v1", applied_index=1)
        db.put("good2", "v2", applied_index=2)
        db._wal.close()

        # Append truncated JSON and invalid UTF-8 bytes to simulate mid-write crash.
        with open(os.path.join(d, "wal.log"), "ab") as f:
            f.write(b'{"seq": 3, "op": "put", "key": "partial"\n')
            f.write(b"\xff\xfe\xfdcorrupt\n")

        db2 = LSMTree(d)
        assert db2.get("good1") == "v1"
        assert db2.get("good2") == "v2"
        assert db2.get("partial") is None
        assert db2.applied_index == 2
        db2.close()


def test_lsm_crash_between_sstable_write_and_manifest_update():
    with tempfile.TemporaryDirectory() as d:
        db = LSMTree(d)
        db.put("k1", "v1", applied_index=1)
        db._flush_memtable()
        db.put("k2", "v2", applied_index=2)
        db.close()

        # Simulate a crash after writing an orphan SSTable before MANIFEST was updated.
        orphan_path = os.path.join(d, "sst_99999999.sst")
        w = SSTableWriter(orphan_path)
        w.add("orphan", "should_not_appear")
        r = w.finish()
        r.close()

        # Also leave a .tmp SSTable behind.
        with open(os.path.join(d, "sst_partial.sst.tmp"), "wb") as f:
            f.write(b"garbage")

        db2 = LSMTree(d)
        assert db2.get("k1") == "v1"
        assert db2.get("k2") == "v2"
        assert db2.get("orphan") is None
        db2.close()


def test_lsm_crash_during_compaction_after_manifest_update(monkeypatch):
    monkeypatch.setattr(lsm_mod, "MEMTABLE_MAX_BYTES", 32)
    monkeypatch.setattr(lsm_mod, "COMPACT_THRESHOLD", 10)  # manual compact

    with tempfile.TemporaryDirectory() as d:
        db = LSMTree(d, sync_wal=False)
        db.put("a", "1", applied_index=1)
        db._flush_memtable()
        db.put("b", "2", applied_index=2)
        db._flush_memtable()
        old_paths = [s.path for s in db._sstables]

        # Run compaction, but keep a copy of an old SSTable file on disk to simulate
        # crashing after MANIFEST was atomically replaced, before old files were unlinked.
        old_copy = old_paths[0] + ".bak"
        with open(old_paths[0], "rb") as src, open(old_copy, "wb") as dst:
            dst.write(src.read())
        db._compact()
        os.replace(old_copy, old_paths[0])
        db.close()

        db2 = LSMTree(d)
        assert db2.get("a") == "1"
        assert db2.get("b") == "2"
        assert db2.applied_index == 2
        db2.close()


def test_lsm_randomized_differential(monkeypatch):
    """Apply 6,000+ random operations across multiple seeds against a plain dict."""
    monkeypatch.setattr(lsm_mod, "MEMTABLE_MAX_BYTES", 256)
    monkeypatch.setattr(lsm_mod, "COMPACT_THRESHOLD", 3)

    keys = [f"k{i}" for i in range(40)]
    for seed in (0, 1, 42):
        rng = random.Random(seed)
        with tempfile.TemporaryDirectory() as d:
            db = LSMTree(d, sync_wal=False)
            ref = {}
            applied = 0
            for step in range(2000):
                op = rng.choices(["put", "delete", "get", "scan", "flush", "reopen"],
                                 weights=[35, 20, 25, 10, 5, 5])[0]
                k = rng.choice(keys)
                if op == "put":
                    applied += 1
                    val = rng.choice([step, f"val-{step}", {"n": step}])
                    db.put(k, val, applied_index=applied)
                    ref[k] = val
                elif op == "delete":
                    applied += 1
                    db.delete(k, applied_index=applied)
                    ref.pop(k, None)
                elif op == "get":
                    assert db.get(k) == ref.get(k)
                elif op == "scan":
                    assert list(db.scan()) == sorted(ref.items())
                elif op == "flush":
                    if db._memtable:
                        db._flush_memtable()
                elif op == "reopen":
                    db.close()
                    db = LSMTree(d, sync_wal=False)
                    assert db.applied_index == applied

            assert list(db.scan()) == sorted(ref.items())
            db.close()
