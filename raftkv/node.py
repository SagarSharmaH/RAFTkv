"""Raft consensus node: leader election, log replication, and a KV state machine."""
import asyncio
import json
import os
import random
import time
from collections import deque

import aiohttp

from .raft_log import RaftLogStore
from .storage import LSMTree

HEARTBEAT = 0.2
ELECTION_MIN, ELECTION_MAX = 0.8, 1.6
RPC_TIMEOUT = 0.4
COMMIT_TIMEOUT = 3.0
READ_INDEX_TIMEOUT = 2.0  # §6.4: max time to confirm leadership for linearizable reads
SNAPSHOT_THRESHOLD = 100   # §7: compact log after this many entries beyond snapshot


class NotLeader(Exception):
    def __init__(self, leader):
        self.leader = leader


class CommitFailed(Exception):
    pass


class RaftNode:
    def __init__(self, node_id, peers, data_dir, transport=None,
                 snapshot_threshold=SNAPSHOT_THRESHOLD):
        self.id = node_id
        self.peers = peers  # {peer_id: base_url}, excludes self
        self._data_dir = data_dir
        self._log_store = RaftLogStore(data_dir)
        self.meta_path = self._log_store.meta_path
        self.log_path = self._log_store.log_path
        self.snapshot_path = os.path.join(data_dir, "snapshot.json")
        self.snapshot_threshold = snapshot_threshold
        os.makedirs(data_dir, exist_ok=True)

        # Persistent state (must survive crashes)
        self.term = 0
        self.voted_for = None
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.log = [{"term": 0, "cmd": None}]  # index 0 is sentinel at snapshot_index
        self.commit_index = 0

        # Volatile state
        self.role = "follower"
        self.leader_id = None
        self.last_applied = 0
        self.kv = {}   # kept for status/dashboard; LSM is the durable store
        self.next_index = {}
        self.match_index = {}
        self.votes = 0
        self.waiters = {}  # log index -> (future, term)
        self._pending_writes = []  # group-commit queue: [(cmd, future)]
        self._batch_scheduled = False
        self._replicating = set()
        self._need_replicate = set()
        self.down = False  # simulated crash
        self.blocked_peers = set()  # peer_ids partitioned from this node
        self.latency_ms = 0  # simulated outbound network latency
        self.events = deque(maxlen=40)
        self.rpc_events = deque(maxlen=80)
        self._rpc_seq = 0
        self.deadline = self._new_deadline()
        self._next_heartbeat = 0.0
        self.session = None
        self._task = None
        self._snap_task = None
        self._snapshotting = False
        # Optional injectable transport for testing (avoids real HTTP).
        # Must implement: async send(pid, name, payload) -> dict | None
        self._transport = transport

        # LSM-tree durable storage engine (replaces plain in-memory dict).
        # The kv dict is kept in sync for dashboard/status use.
        self._lsm: LSMTree = LSMTree(os.path.join(data_dir, "lsm"))

        self._load()  # restore persistent state and replay committed log

    # ---------- lifecycle ----------
    async def start(self):
        self.session = aiohttp.ClientSession()
        self._task = asyncio.create_task(self._run())
        self.emit("node started")

    async def stop(self):
        if self._task:
            self._task.cancel()
        if self.session:
            await self.session.close()
        self._log_store.close()
        self._lsm.close()

    def emit(self, msg):
        self.events.append({"t": time.time(), "node": self.id, "msg": msg})

    # ---------- persistence ----------
    def _persist_meta(self):
        self._log_store.save_meta(
            self.term, self.voted_for, self.commit_index,
            self.snapshot_index, self.snapshot_term,
        )

    def _persist(self):
        self._persist_meta()
        self._log_store.rewrite_log(self.log[1:])

    def _save_snapshot(self, index, term, data):
        tmp = self.snapshot_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"index": index, "term": term, "data": data}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.snapshot_path)

    def _load(self):
        snap_data = None
        if os.path.exists(self.snapshot_path):
            with open(self.snapshot_path) as f:
                snap = json.load(f)
            self.snapshot_index = snap["index"]
            self.snapshot_term = snap["term"]
            snap_data = snap["data"]
        meta, entries = self._log_store.load()
        self.term = meta["term"]
        self.voted_for = meta["voted_for"]
        self.commit_index = meta.get("commit_index", 0)
        self.snapshot_index = meta.get("snapshot_index", self.snapshot_index)
        self.snapshot_term = meta.get("snapshot_term", self.snapshot_term)
        self.log = [{"term": self.snapshot_term, "cmd": None}] + entries
        # Restore commit_index at least to durable LSM applied_index if higher.
        self.commit_index = max(self.commit_index, min(self._lsm.applied_index, self.last_log_index))
        if self.commit_index < self.snapshot_index:
            self.commit_index = self.snapshot_index
        # If snapshot is ahead of LSM (crash between snapshot save and LSM reset), sync LSM.
        if snap_data is not None and self._lsm.applied_index < self.snapshot_index:
            self._lsm.reset_from_snapshot(snap_data, self.snapshot_index)
        # Rebuild the in-memory kv mirror from the durable LSM tree.
        self.kv = dict(self._lsm.scan())
        # Resume from the durable applied_index stored in LSM (idempotent replay).
        self.last_applied = max(self.snapshot_index, min(self._lsm.applied_index, self.commit_index))
        self._apply()

    # ---------- helpers ----------
    @property
    def last_log_index(self):
        return self.snapshot_index + len(self.log) - 1

    @property
    def last_log_term(self):
        return self.log[-1]["term"]

    def _log_entry(self, idx):
        return self.log[idx - self.snapshot_index]

    def _log_term(self, idx):
        if idx == self.snapshot_index:
            return self.snapshot_term
        return self.log[idx - self.snapshot_index]["term"]
    @staticmethod
    def _new_deadline():
        return time.monotonic() + random.uniform(ELECTION_MIN, ELECTION_MAX)

    @property
    def cluster_size(self):
        return len(self.peers) + 1

    def _become_follower(self, term, leader=None):
        if term > self.term:
            self.term = term
            self.voted_for = None
            self._persist_meta()
        if self.role != "follower":
            self.emit(f"stepped down to follower (term {self.term})")
            # Reject pending client writes — we are no longer the leader
            for fut, _ in self.waiters.values():
                if not fut.done():
                    fut.set_exception(CommitFailed("lost leadership"))
            self.waiters.clear()
            for _, fut in self._pending_writes:
                if not fut.done():
                    fut.set_exception(CommitFailed("lost leadership"))
            self._pending_writes.clear()
        self.role = "follower"
        if leader is not None:
            self.leader_id = leader

    def _become_leader(self):
        self.role = "leader"
        self.leader_id = self.id
        next_idx = self.last_log_index + 1
        self.next_index = {p: next_idx for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        # A no-op entry lets the new leader commit entries from earlier terms.
        noop = {"term": self.term, "cmd": None}
        self.log.append(noop)
        self._log_store.append_batch([noop])
        self.emit(f"became LEADER (term {self.term})")
        self._advance_commit()
        self._next_heartbeat = 0.0

    async def _rpc(self, pid, name, payload):  # noqa: C901
        if self.down:
            return None
        self._rpc_seq += 1
        seq_id = f"{self.id}-{self._rpc_seq}"
        is_hb = name == "append_entries" and len(payload.get("entries", [])) == 0

        if pid in self.blocked_peers:
            self.rpc_events.append({
                "id": seq_id, "t": time.time(), "from": self.id, "to": pid,
                "type": name, "status": "dropped", "hb": is_hb,
            })
            return None

        if self.latency_ms > 0:
            await asyncio.sleep(self.latency_ms / 1000.0)
            if self.down or pid in self.blocked_peers:
                return None

        # Use injected transport (for unit tests) or real HTTP.
        if self._transport is not None:
            resp = await self._transport.send(pid, name, payload)
        else:
            url = self.peers[pid]
            timeout = max(RPC_TIMEOUT, self.latency_ms / 1000.0 + 0.4)
            try:
                async with self.session.post(
                    f"{url}/raft/{name}", json=payload,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as r:
                    resp = await r.json() if r.status == 200 else None
            except Exception:
                resp = None

        if resp is None:
            status = "dropped"
        elif name == "append_entries":
            status = "ok" if resp.get("success") else "rejected"
        else:
            status = "ok" if resp.get("granted") else "rejected"
        self.rpc_events.append({
            "id": seq_id, "t": time.time(), "from": self.id, "to": pid,
            "type": name, "status": status, "hb": is_hb,
        })
        return resp

    # ---------- main loop ----------
    async def _run(self):
        while True:
            await asyncio.sleep(0.04)
            if self.down:
                continue
            now = time.monotonic()
            if self.role == "leader":
                if now >= self._next_heartbeat:
                    self._next_heartbeat = now + HEARTBEAT
                    self._broadcast()
            elif now >= self.deadline:
                self._start_election()

    def _start_election(self):
        self.term += 1
        self.role = "candidate"
        self.voted_for = self.id
        self.votes = 1
        self.leader_id = None
        self.deadline = self._new_deadline()
        self._persist_meta()
        self.emit(f"election started (term {self.term})")
        if self.votes > self.cluster_size // 2:  # single-node cluster
            self._become_leader()
            return
        for pid in self.peers:
            asyncio.create_task(self._ask_vote(pid, self.term))

    async def _ask_vote(self, pid, term):
        resp = await self._rpc(pid, "request_vote", {
            "term": term, "candidate": self.id,
            "last_log_index": self.last_log_index,
            "last_log_term": self.last_log_term,
        })
        if not resp or self.down:
            return
        if resp["term"] > self.term:
            self._become_follower(resp["term"])
            return
        if self.role == "candidate" and self.term == term and resp["granted"]:
            self.votes += 1
            if self.votes > self.cluster_size // 2:
                self._become_leader()

    # ---------- replication (leader side) ----------
    def _broadcast(self):
        for pid in self.peers:
            if pid in self._replicating:
                self._need_replicate.add(pid)
            else:
                asyncio.create_task(self._replicate(pid))

    async def _replicate(self, pid):
        """Replicate log entries (or InstallSnapshot if peer is behind) until caught up."""
        if self.role != "leader" or self.down:
            return
        self._replicating.add(pid)
        try:
            while self.role == "leader" and not self.down:
                self._need_replicate.discard(pid)
                term = self.term
                ni = self.next_index[pid]
                if ni <= self.snapshot_index:
                    # Peer needs entries we already compacted — send InstallSnapshot (§7).
                    snap_idx = self.snapshot_index
                    snap_term = self.snapshot_term
                    resp = await self._rpc(pid, "install_snapshot", {
                        "term": term, "leader": self.id,
                        "last_included_index": snap_idx,
                        "last_included_term": snap_term,
                        "data": dict(self._lsm.scan()),
                    })
                    if not resp or self.down:
                        return
                    if resp["term"] > self.term:
                        self._become_follower(resp["term"])
                        return
                    if self.role != "leader" or self.term != term:
                        return
                    self.match_index[pid] = max(self.match_index[pid], snap_idx)
                    self.next_index[pid] = self.match_index[pid] + 1
                    self._advance_commit()
                    if self.next_index[pid] > self.last_log_index and pid not in self._need_replicate:
                        return
                    continue

                prev = ni - 1
                offset = ni - self.snapshot_index
                entries = self.log[offset:offset + 200]
                resp = await self._rpc(pid, "append_entries", {
                    "term": term, "leader": self.id,
                    "prev_log_index": prev, "prev_log_term": self._log_term(prev),
                    "entries": entries, "leader_commit": self.commit_index,
                })
                if not resp or self.down:
                    return
                if resp["term"] > self.term:
                    self._become_follower(resp["term"])
                    return
                if self.role != "leader" or self.term != term:
                    return
                if resp["success"]:
                    self.match_index[pid] = max(self.match_index[pid], prev + len(entries))
                    self.next_index[pid] = self.match_index[pid] + 1
                    self._advance_commit()
                    if self.next_index[pid] > self.last_log_index and pid not in self._need_replicate:
                        return  # peer is caught up
                else:
                    hint = resp.get("hint", ni - 1)
                    self.next_index[pid] = max(1, min(ni - 1, hint))
        finally:
            self._replicating.discard(pid)

    def _advance_commit(self):
        for n in range(self.last_log_index, max(self.commit_index, self.snapshot_index), -1):
            if self._log_term(n) != self.term:
                break  # Raft only commits current-term entries by counting
            replicas = 1 + sum(1 for m in self.match_index.values() if m >= n)
            if replicas > self.cluster_size // 2:
                self.commit_index = n
                self._apply()
                break

    def _apply(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._log_entry(self.last_applied)
            cmd = entry["cmd"]
            if cmd:
                if cmd["op"] == "set":
                    # Update both LSM (durable, with applied_index) and kv mirror.
                    self._lsm.put(cmd["key"], cmd["value"], applied_index=self.last_applied)
                    self.kv[cmd["key"]] = cmd["value"]
                elif cmd["op"] == "delete":
                    self._lsm.delete(cmd["key"], applied_index=self.last_applied)
                    self.kv.pop(cmd["key"], None)
            else:
                # Record no-op index durably so restart skips already-applied entries.
                self._lsm.record_applied(self.last_applied)
            waiter = self.waiters.pop(self.last_applied, None)
            if waiter and not waiter[0].done():
                fut, term = waiter
                if entry["term"] == term:
                    fut.set_result(True)
                else:
                    fut.set_exception(CommitFailed("entry overwritten"))
        if len(self.log) - 1 >= self.snapshot_threshold and self.last_applied > self.snapshot_index:
            self._maybe_snapshot()

    def _maybe_snapshot(self):
        if self._snapshotting or self.last_applied <= self.snapshot_index:
            return
        try:
            asyncio.get_running_loop()
            self._snapshotting = True
            self._snap_task = asyncio.create_task(self._take_snapshot_async())
        except RuntimeError:
            self._take_snapshot()

    def _finish_snapshot(self, snap_idx, snap_term):
        if snap_idx > self.snapshot_index:
            tail = self.log[snap_idx - self.snapshot_index + 1:]
            self.snapshot_index = snap_idx
            self.snapshot_term = snap_term
            self.log = [{"term": snap_term, "cmd": None}] + tail
            self._log_store.rewrite_log(tail)
            self._persist_meta()
            self.emit(f"snapshot taken at index {snap_idx} (term {snap_term})")

    def _take_snapshot(self):
        """Compact committed log entries up to last_applied into snapshot.json (§7)."""
        snap_idx = self.last_applied
        snap_term = self._log_term(snap_idx)
        data = dict(self.kv)
        self._save_snapshot(snap_idx, snap_term, data)
        self._finish_snapshot(snap_idx, snap_term)

    async def _take_snapshot_async(self):
        """Offload snapshot JSON serialization + fsync off the event loop so heartbeats never stall."""
        try:
            snap_idx = self.last_applied
            snap_term = self._log_term(snap_idx)
            data = dict(self.kv)
            await asyncio.to_thread(self._save_snapshot, snap_idx, snap_term, data)
            self._finish_snapshot(snap_idx, snap_term)
        finally:
            self._snapshotting = False

    def _flush_write_batch(self):
        """Group commit: append all queued writes with one fsync and one AppendEntries round."""
        self._batch_scheduled = False
        batch = self._pending_writes
        self._pending_writes = []
        if not batch:
            return
        if self.role != "leader" or self.down:
            for _, fut in batch:
                if not fut.done():
                    fut.set_exception(NotLeader(self.leader_id))
            return

        new_entries = [{"term": self.term, "cmd": cmd} for cmd, _ in batch]
        first_idx = self.last_log_index + 1
        self.log.extend(new_entries)
        self._log_store.append_batch(new_entries)
        for offset, (_, fut) in enumerate(batch):
            if not fut.done():
                self.waiters[first_idx + offset] = (fut, self.term)
        self._advance_commit()  # handles single-node clusters
        self._broadcast()

    async def submit(self, cmd):
        """Client write: enqueue for group commit, wait until committed and applied."""
        if self.role != "leader":
            raise NotLeader(self.leader_id)
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._pending_writes.append((cmd, fut))
        if not self._batch_scheduled:
            self._batch_scheduled = True
            loop.call_soon(self._flush_write_batch)
        try:
            await asyncio.wait_for(fut, COMMIT_TIMEOUT)
        except asyncio.TimeoutError:
            # Remove from waiters/pending if timed out.
            for idx, (wf, _) in list(self.waiters.items()):
                if wf is fut:
                    self.waiters.pop(idx, None)
            raise

    async def read_index(self):
        """
        Linearizable read protocol (Raft §6.4 — ReadIndex).

        1. Ensure an entry from the current term is committed (the leader no-op)
           so commit_index reflects all prior-term commits.
        2. Record readIndex = commit_index.
        3. Send a heartbeat round to confirm we are still the current leader
           (a deposed leader in a minority partition will not get quorum acks).
        4. Wait until last_applied >= readIndex so the state machine is up-to-date.
        """
        if self.role != "leader":
            raise NotLeader(self.leader_id)

        loop = asyncio.get_running_loop()
        deadline = loop.time() + READ_INDEX_TIMEOUT

        # Step 1 (§6.4): Leader must have committed an entry from its current term.
        if self._log_term(self.commit_index) != self.term:
            self._broadcast()
            while self._log_term(self.commit_index) != self.term:
                if self.role != "leader":
                    raise NotLeader(self.leader_id)
                if loop.time() >= deadline:
                    raise asyncio.TimeoutError
                await asyncio.sleep(0.01)

        # Step 2: Snapshot the commit index as readIndex BEFORE heartbeat round.
        read_idx = self.commit_index

        # Step 3: Confirm leadership via a quorum heartbeat.
        need = self.cluster_size // 2  # additional acks needed beyond self
        if need > 0:
            ack_fut = loop.create_future()
            acks = [1]  # count self

            async def probe(pid):
                resp = await self._rpc(pid, "append_entries", {
                    "term": self.term, "leader": self.id,
                    "prev_log_index": self.last_log_index,
                    "prev_log_term": self.last_log_term,
                    "entries": [], "leader_commit": self.commit_index,
                })
                if resp and resp.get("term", 0) > self.term:
                    self._become_follower(resp["term"])
                    return
                if resp and resp.get("success") and not ack_fut.done():
                    acks[0] += 1
                    if acks[0] > need:
                        ack_fut.set_result(True)

            tasks = [asyncio.create_task(probe(pid)) for pid in self.peers]
            remaining = max(0.05, deadline - loop.time())
            try:
                await asyncio.wait_for(ack_fut, remaining)
            except asyncio.TimeoutError:
                for t in tasks:
                    t.cancel()
                raise  # caller returns 503

            if self.role != "leader":
                raise NotLeader(self.leader_id)

        # Step 4: Wait until the state machine has applied up to readIndex.
        while self.last_applied < read_idx:
            if loop.time() >= deadline:
                raise asyncio.TimeoutError
            await asyncio.sleep(0.01)

    # ---------- RPC handlers (follower side) ----------
    def on_request_vote(self, req):
        if req["term"] > self.term:
            self._become_follower(req["term"])
        up_to_date = (req["last_log_term"], req["last_log_index"]) >= (
            self.last_log_term, self.last_log_index)
        granted = (req["term"] == self.term and up_to_date
                   and self.voted_for in (None, req["candidate"]))
        if granted:
            self.voted_for = req["candidate"]
            self._persist_meta()
            self.deadline = self._new_deadline()
        return {"term": self.term, "granted": granted}

    def on_append_entries(self, req):
        if req["term"] < self.term:
            return {"term": self.term, "success": False}
        self._become_follower(req["term"], leader=req["leader"])
        self.deadline = self._new_deadline()
        p = req["prev_log_index"]
        entries = req["entries"]
        if p < self.snapshot_index:
            skip = self.snapshot_index - p
            if skip > len(entries):
                return {"term": self.term, "success": True}
            p = self.snapshot_index
            entries = entries[skip:]
        if p > self.last_log_index:
            return {"term": self.term, "success": False, "hint": self.last_log_index + 1}
        if self._log_term(p) != req["prev_log_term"]:
            return {"term": self.term, "success": False, "hint": p}
        idx, truncated, appended = p + 1, False, []
        for e in entries:
            pos = idx - self.snapshot_index
            if pos < len(self.log):
                if self.log[pos]["term"] != e["term"]:
                    del self.log[pos:]
                    self.log.append(e)
                    truncated = True
            else:
                self.log.append(e)
                appended.append(e)
            idx += 1
        if truncated:
            self._log_store.rewrite_log(self.log[1:])
        elif appended:
            self._log_store.append_batch(appended)
        if req["leader_commit"] > self.commit_index:
            self.commit_index = min(req["leader_commit"], p + len(entries))
            self._apply()
        return {"term": self.term, "success": True}

    def on_install_snapshot(self, req):
        """Handle InstallSnapshot RPC (§7) from a leader ahead of our log."""
        if req["term"] < self.term:
            return {"term": self.term}
        self._become_follower(req["term"], leader=req["leader"])
        self.deadline = self._new_deadline()
        idx = req["last_included_index"]
        term = req["last_included_term"]
        data = req["data"]
        # §7: ignore stale snapshots that do not advance past commit_index.
        if idx <= self.commit_index:
            return {"term": self.term}

        self._save_snapshot(idx, term, data)
        if idx <= self.last_log_index and self._log_term(idx) == term:
            tail = self.log[idx - self.snapshot_index + 1:]
            self.log = [{"term": term, "cmd": None}] + tail
        else:
            self.log = [{"term": term, "cmd": None}]
        self.snapshot_index = idx
        self.snapshot_term = term
        self.commit_index = max(self.commit_index, idx)
        self.last_applied = max(self.last_applied, idx)
        self._lsm.reset_from_snapshot(data, self.last_applied)
        self.kv = dict(data)
        self._persist()
        self.emit(f"installed snapshot at index {idx} (term {term})")
        return {"term": self.term}

    # ---------- chaos controls for the demo ----------
    def crash(self):
        self.down = True
        self.role = "follower"
        self.leader_id = None
        # Lose volatile state; LSM data persists on disk — it will be recovered.
        self.kv, self.commit_index, self.last_applied = {}, 0, 0
        for fut, _ in self.waiters.values():
            if not fut.done():
                fut.set_exception(CommitFailed("node crashed"))
        self.waiters.clear()
        for _, fut in self._pending_writes:
            if not fut.done():
                fut.set_exception(CommitFailed("node crashed"))
        self._pending_writes.clear()
        self.emit("CRASHED (volatile state lost)")

    def recover(self) -> bool:
        """Idempotent recovery: no-op if node is already healthy."""
        if not self.down:
            return False
        # Close existing LSM & log handles (without flushing) to simulate losing volatile state,
        # then reopen to recover from WAL + SSTables + raft.log while self.down is still True.
        self._log_store.close()
        self._lsm._wal.close()
        for sst in self._lsm._sstables:
            sst.close()
        self._lsm = LSMTree(os.path.join(self._data_dir, "lsm"))
        self._load()  # restore persistent state and replay log
        self.deadline = self._new_deadline()
        self.down = False
        self.emit(f"recovered, replayed {self.commit_index} entries, restored {len(self.kv)} keys")
        return True

    def set_partition(self, blocked_peers):
        new_blocked = set(blocked_peers) & set(self.peers.keys())
        if new_blocked == self.blocked_peers:
            return
        self.blocked_peers = new_blocked
        if self.blocked_peers:
            self.emit(f"partitioned from {sorted(self.blocked_peers)}")
        else:
            self.emit("partition healed")

    def set_latency(self, ms):
        self.latency_ms = max(0, min(2000, int(ms)))

    def status(self, summary: bool = False):
        base = {
            "id": self.id, "role": self.role, "term": self.term,
            "leader": self.leader_id, "down": self.down,
            "commit_index": self.commit_index, "last_applied": self.last_applied,
            "snapshot_index": self.snapshot_index,
            "log_length": self.last_log_index, "keys": len(self.kv),
            "blocked_peers": sorted(self.blocked_peers),
            "latency_ms": self.latency_ms,
        }
        if not summary:
            base.update({
                "kv": dict(self.kv),
                "events": list(self.events),
                "log": self.log[1:],
                "rpc_events": list(self.rpc_events),
            })
        return base
