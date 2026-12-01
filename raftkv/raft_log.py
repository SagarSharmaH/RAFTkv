"""
Append-only Raft log (raft.log) + atomic metadata (meta.json).

Replaces rewriting the entire state.json on every append:
  - meta.json : small JSON file storing term, voted_for, commit_index,
                snapshot_index, snapshot_term (written atomically via
                tmp + fsync + os.replace only when metadata changes).
  - raft.log  : append-only JSON-lines file storing log entries after
                snapshot_index. Appends do a single write + flush + fsync
                per batch; conflict truncation and snapshot compaction
                atomically rewrite raft.log via tmp + fsync + os.replace.
  - Recovery  : tolerates a torn/corrupt final record in raft.log by
                ignoring it and truncating the torn tail.
"""

import json
import os
from typing import Any


class RaftLogStore:
    def __init__(self, data_dir: str):
        os.makedirs(data_dir, exist_ok=True)
        self.meta_path = os.path.join(data_dir, "meta.json")
        self.log_path = os.path.join(data_dir, "raft.log")
        self._log_f = None

    def _ensure_open(self):
        if self._log_f is None or self._log_f.closed:
            self._log_f = open(self.log_path, "ab")

    def close(self):
        if self._log_f is not None and not self._log_f.closed:
            self._log_f.flush()
            self._log_f.close()
        self._log_f = None

    def load(self) -> tuple[dict[str, Any], list[dict]]:
        """Load metadata and log entries (tolerating a torn final WAL/log line)."""
        meta = {
            "term": 0, "voted_for": None, "commit_index": 0,
            "snapshot_index": 0, "snapshot_term": 0,
        }
        if os.path.exists(self.meta_path):
            with open(self.meta_path, "r", encoding="utf-8") as f:
                meta.update(json.load(f))

        entries: list[dict] = []
        valid_end = 0
        had_torn_tail = False
        if os.path.exists(self.log_path):
            with open(self.log_path, "rb") as f:
                while True:
                    pos = f.tell()
                    raw = f.readline()
                    if not raw:
                        break
                    line = raw.strip()
                    if not line:
                        valid_end = f.tell()
                        continue
                    try:
                        rec = json.loads(line.decode("utf-8"))
                        if "term" not in rec or "cmd" not in rec:
                            raise ValueError("missing fields")
                        entries.append({"term": rec["term"], "cmd": rec["cmd"]})
                        valid_end = f.tell()
                    except (json.JSONDecodeError, UnicodeDecodeError, ValueError, TypeError):
                        # Torn final record from a crash mid-write: stop and truncate.
                        had_torn_tail = True
                        break
            if had_torn_tail:
                with open(self.log_path, "r+b") as f:
                    f.truncate(valid_end)
                    f.flush()
                    os.fsync(f.fileno())

        self._ensure_open()
        return meta, entries

    def save_meta(
        self, term: int, voted_for, commit_index: int,
        snapshot_index: int, snapshot_term: int,
    ):
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({
                "term": term, "voted_for": voted_for,
                "commit_index": commit_index,
                "snapshot_index": snapshot_index,
                "snapshot_term": snapshot_term,
            }, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.meta_path)

    def append_batch(self, entries: list[dict]):
        """Append a batch of entries with a single fsync."""
        if not entries:
            return
        self._ensure_open()
        payload = "".join(
            json.dumps({"term": e["term"], "cmd": e["cmd"]}) + "\n"
            for e in entries
        ).encode("utf-8")
        self._log_f.write(payload)
        self._log_f.flush()
        os.fsync(self._log_f.fileno())

    def rewrite_log(self, entries: list[dict]):
        """Atomically replace raft.log (used on conflict truncation and snapshot compaction)."""
        self.close()
        tmp = self.log_path + ".tmp"
        with open(tmp, "wb") as f:
            if entries:
                payload = "".join(
                    json.dumps({"term": e["term"], "cmd": e["cmd"]}) + "\n"
                    for e in entries
                ).encode("utf-8")
                f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.log_path)
        self._ensure_open()
