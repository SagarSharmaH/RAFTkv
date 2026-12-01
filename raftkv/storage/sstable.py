"""
SSTable (Sorted String Table) — immutable on-disk sorted key/value store.

File format
-----------
Each SSTable is a single binary file <name>.sst with three sections:

  [data blocks][index block][footer]

Data blocks:
  Sequence of records, each:
    key_len   : 4 bytes little-endian uint32
    key       : key_len bytes UTF-8
    val_len   : 4 bytes little-endian uint32  (0xFFFFFFFF = tombstone)
    val       : val_len bytes UTF-8 (absent if tombstone)

Index block (sparse — one entry every INDEX_STRIDE records):
  Sequence of index entries, each:
    key_len   : 4 bytes
    key       : UTF-8
    offset    : 8 bytes little-endian uint64  (byte offset of data record)

Footer (last 16 bytes):
    index_offset : 8 bytes little-endian uint64
    index_len    : 8 bytes little-endian uint64
"""

import io
import json
import os
import struct
from typing import Any, Iterator, Optional

from .bloom import BloomFilter

TOMBSTONE = 0xFFFF_FFFF  # sentinel val_len meaning "deleted"
INDEX_STRIDE = 32          # one index entry per N records


def _encode_str(s: str) -> bytes:
    return s.encode()


def _write_record(buf: io.RawIOBase, key: str, value: Any):
    kb = _encode_str(key)
    buf.write(struct.pack("<I", len(kb)))
    buf.write(kb)
    if value is None:  # tombstone
        buf.write(struct.pack("<I", TOMBSTONE))
    else:
        vb = json.dumps(value).encode()
        buf.write(struct.pack("<I", len(vb)))
        buf.write(vb)


def _read_record(f: io.BufferedIOBase):
    """Read one record from f; return (key, value_or_None, is_tombstone)."""
    raw = f.read(4)
    if not raw:
        return None, None, False
    key_len, = struct.unpack("<I", raw)
    key = f.read(key_len).decode()
    val_len, = struct.unpack("<I", f.read(4))
    if val_len == TOMBSTONE:
        return key, None, True
    value = json.loads(f.read(val_len).decode())
    return key, value, False


class SSTableWriter:
    """Write a sorted sequence of (key, value_or_None) pairs to an SSTable file."""

    def __init__(self, path: str, bloom_capacity: int = 50_000):
        self._path = path
        self._buf = open(path + ".tmp", "wb")
        self._bloom = BloomFilter(capacity=bloom_capacity)
        self._index: list[tuple[str, int]] = []  # (key, offset)
        self._count = 0

    def add(self, key: str, value: Optional[str]):
        """Must be called in sorted key order."""
        if self._count % INDEX_STRIDE == 0:
            self._index.append((key, self._buf.tell()))
        _write_record(self._buf, key, value)
        if value is not None:  # don't add tombstones to Bloom filter
            self._bloom.add(key)
        self._count += 1

    def finish(self) -> "SSTableReader":
        """Finalise the file and return a reader."""
        index_offset = self._buf.tell()

        # Write sparse index.
        for key, offset in self._index:
            kb = _encode_str(key)
            self._buf.write(struct.pack("<I", len(kb)))
            self._buf.write(kb)
            self._buf.write(struct.pack("<Q", offset))
        index_len = self._buf.tell() - index_offset

        # Write footer.
        self._buf.write(struct.pack("<Q", index_offset))
        self._buf.write(struct.pack("<Q", index_len))

        self._buf.flush()
        os.fsync(self._buf.fileno())
        self._buf.close()
        os.replace(self._path + ".tmp", self._path)
        return SSTableReader(self._path, bloom=self._bloom)


class SSTableReader:
    """Random-access and sequential reader for an SSTable file."""

    def __init__(self, path: str, bloom: Optional[BloomFilter] = None):
        self._path = path
        self._f = open(path, "rb")

        # Read footer.
        self._f.seek(-16, 2)
        self._index_offset, self._index_len = struct.unpack("<QQ", self._f.read(16))

        # Load sparse index into memory.
        self._index: list[tuple[str, int]] = []
        self._f.seek(self._index_offset)
        end = self._index_offset + self._index_len
        while self._f.tell() < end:
            kl, = struct.unpack("<I", self._f.read(4))
            k = self._f.read(kl).decode()
            off, = struct.unpack("<Q", self._f.read(8))
            self._index.append((k, off))

        # Bloom filter (passed in if freshly written, else rebuilt on open).
        self._bloom = bloom
        if self._bloom is None:
            self._bloom = self._rebuild_bloom()

    def _rebuild_bloom(self) -> BloomFilter:
        """Scan the whole file to rebuild the Bloom filter after a crash-open."""
        bf = BloomFilter()
        self._f.seek(0)
        while self._f.tell() < self._index_offset:
            key, val, is_tombstone = _read_record(self._f)
            if key is None:
                break
            if not is_tombstone:
                bf.add(key)
        return bf

    def get(self, key: str) -> Optional[str]:
        """Return value for key, None if not present (or tombstoned)."""
        if key not in self._bloom:
            return None  # definite miss

        # Binary-search the sparse index to find the best scan start.
        lo, hi = 0, len(self._index) - 1
        start_offset = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            if self._index[mid][0] <= key:
                start_offset = self._index[mid][1]
                lo = mid + 1
            else:
                hi = mid - 1

        # Scan forward from start_offset.
        self._f.seek(start_offset)
        while self._f.tell() < self._index_offset:
            k, v, is_tombstone = _read_record(self._f)
            if k is None:
                break
            if k == key:
                return None if is_tombstone else v
            if k > key:
                break  # sorted — key doesn't exist
        return None

    def scan(self) -> Iterator[tuple[str, Optional[str]]]:
        """Yield (key, value_or_None) for every record (including tombstones)."""
        self._f.seek(0)
        while self._f.tell() < self._index_offset:
            k, v, is_tombstone = _read_record(self._f)
            if k is None:
                break
            yield k, (None if is_tombstone else v)

    def close(self):
        self._f.close()

    @property
    def path(self) -> str:
        return self._path
