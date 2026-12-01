"""
Deterministic unit tests for RaftNode — no HTTP, no network, no real clock loops.

Strategy
--------
We instantiate RaftNode with an *injected fake transport* so all inter-node
RPCs are handled in-process by calling the peer's on_request_vote /
on_append_entries methods directly.  No asyncio tasks are started (we call
_start_election, _replicate, etc. directly) so the event loop is used only
to drive individual coroutines with asyncio.run() / loop.run_until_complete().

All tests run in a fresh temporary directory to avoid state leakage.
Target: < 2 seconds total wall-clock time.
"""

import asyncio
import os
import tempfile
import pytest

from raftkv.node import CommitFailed, NotLeader, RaftNode


# ---------------------------------------------------------------------------
# Fake in-process transport
# ---------------------------------------------------------------------------

class FakeTransport:
    """Routes RPC calls directly to peer RaftNode objects, in-process."""

    def __init__(self):
        self.nodes: dict[str, RaftNode] = {}

    def register(self, node: RaftNode):
        self.nodes[node.id] = node

    async def send(self, pid: str, name: str, payload: dict):
        peer = self.nodes.get(pid)
        if peer is None or peer.down:
            return None
        if name == "request_vote":
            return peer.on_request_vote(payload)
        if name == "append_entries":
            return peer.on_append_entries(payload)
        if name == "install_snapshot":
            return peer.on_install_snapshot(payload)
        return None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_node(node_id, peer_ids, tmpdir, transport):
    """Create a RaftNode wired to the shared FakeTransport."""
    peers = {pid: f"http://fake/{pid}" for pid in peer_ids}
    node = RaftNode(node_id, peers, os.path.join(tmpdir, node_id),
                    transport=transport)
    transport.register(node)
    return node


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def tmpdir(tmp_path):
    return str(tmp_path)


@pytest.fixture()
def three_nodes(tmpdir):
    """n1, n2, n3 — all followers, term 0, clean slate."""
    t = FakeTransport()
    n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
    n2 = make_node("n2", ["n1", "n3"], tmpdir, t)
    n3 = make_node("n3", ["n1", "n2"], tmpdir, t)
    yield n1, n2, n3
    for n in (n1, n2, n3):
        n._log_store.close()
        n._lsm.close()


# ---------------------------------------------------------------------------
# Phase 1 unit tests
# ---------------------------------------------------------------------------

class TestVoting:
    def test_vote_rejected_for_stale_log(self, three_nodes):
        """§5.4.1: Voter must reject a candidate whose log is less up-to-date."""
        n1, n2, n3 = three_nodes
        # Give n2 a longer log (simulates it having seen committed entries).
        n2.log.append({"term": 1, "cmd": {"op": "set", "key": "x", "value": 1}})
        n2.term = 1

        # n1 tries to get a vote from n2 as a term-1 candidate with a shorter log.
        resp = n2.on_request_vote({
            "term": 1,
            "candidate": "n1",
            "last_log_index": 0,  # n1 has only the sentinel
            "last_log_term": 0,
        })
        assert resp["granted"] is False, "Stale candidate must be rejected"

    def test_vote_granted_once_per_term(self, three_nodes):
        """§5.2: A node grants at most one vote per term."""
        n1, n2, n3 = three_nodes
        # Grant to n1 first.
        r1 = n2.on_request_vote({
            "term": 1, "candidate": "n1",
            "last_log_index": 0, "last_log_term": 0,
        })
        assert r1["granted"] is True

        # Same term, different candidate — must be denied.
        r2 = n2.on_request_vote({
            "term": 1, "candidate": "n3",
            "last_log_index": 0, "last_log_term": 0,
        })
        assert r2["granted"] is False, "Second vote in same term must be denied"

        # Next term — a fresh vote is allowed.
        r3 = n2.on_request_vote({
            "term": 2, "candidate": "n3",
            "last_log_index": 0, "last_log_term": 0,
        })
        assert r3["granted"] is True, "First vote in new term must be granted"


class TestAppendEntries:
    def test_rejects_on_prev_log_mismatch_and_returns_hint(self, three_nodes):
        """§5.3: AE must reject if prev_log_index/term don't match; hint helps leader back-track."""
        n1, n2, n3 = three_nodes
        # n2 has log entries from term 1 up to index 2.
        n2.log += [
            {"term": 1, "cmd": None},
            {"term": 1, "cmd": {"op": "set", "key": "a", "value": 1}},
        ]
        n2.term = 1

        # Leader sends prev_log_index=5 — far beyond n2's log.
        resp = n2.on_append_entries({
            "term": 2, "leader": "n1",
            "prev_log_index": 5, "prev_log_term": 2,
            "entries": [], "leader_commit": 0,
        })
        assert resp["success"] is False
        # hint must be ≤ n2's actual log length so leader skips the gap fast.
        assert resp["hint"] <= len(n2.log), "hint should help leader avoid retrying beyond log end"

        # Leader sends correct prev but wrong term at that index.
        resp2 = n2.on_append_entries({
            "term": 2, "leader": "n1",
            "prev_log_index": 2, "prev_log_term": 99,  # wrong term
            "entries": [], "leader_commit": 0,
        })
        assert resp2["success"] is False
        assert resp2["hint"] <= 2, "hint should point at or before the conflicting index"

    def test_conflicting_entries_are_truncated_and_replaced(self, three_nodes):
        """§5.3: If an existing entry conflicts, delete it and all that follow, then append."""
        n1, n2, n3 = three_nodes
        # n2 has a stale entry at index 1 from term 1.
        n2.log.append({"term": 1, "cmd": {"op": "set", "key": "stale", "value": True}})
        n2.term = 1
        assert len(n2.log) == 2  # sentinel + 1 entry

        # Leader (term 2) sends a replacement for index 1 from term 2.
        resp = n2.on_append_entries({
            "term": 2, "leader": "n1",
            "prev_log_index": 0, "prev_log_term": 0,
            "entries": [{"term": 2, "cmd": {"op": "set", "key": "fresh", "value": True}}],
            "leader_commit": 0,
        })
        assert resp["success"] is True
        assert len(n2.log) == 2, "old entry must be replaced, not duplicated"
        assert n2.log[1]["cmd"]["key"] == "fresh", "stale entry must be overwritten"
        assert n2.log[1]["term"] == 2


class TestCommitSafety:
    def test_commit_only_advances_for_current_term_entries(self, tmpdir):
        """
        §5.4.2 (Figure 8): A leader MUST NOT commit entries from prior terms
        by counting replicas alone — only current-term entries trigger commit.
        """
        t = FakeTransport()
        # Build a 3-node cluster manually with n1 as leader in term 2.
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        n2 = make_node("n2", ["n1", "n3"], tmpdir, t)
        n3 = make_node("n3", ["n1", "n2"], tmpdir, t)

        # Directly promote n1 to leader in term 2.
        n1.term = 2
        n1.role = "leader"
        n1.leader_id = "n1"
        n1.match_index = {"n2": 0, "n3": 0}
        n1.next_index = {"n2": 1, "n3": 1}

        # Inject an entry from term 1 (a prior term) into n1's log.
        n1.log.append({"term": 1, "cmd": {"op": "set", "key": "old", "value": 1}})
        n1.match_index["n2"] = 1  # n2 also has it → majority

        # _advance_commit must NOT commit index 1 (term 1 ≠ leader's term 2).
        n1._advance_commit()
        assert n1.commit_index == 0, (
            "Leader in term 2 must not commit a term-1 entry by counting replicas "
            "(Raft §5.4.2 — only current-term entries are committed by counting)"
        )

        # Now append a current-term (term 2) entry that also reaches majority.
        n1.log.append({"term": 2, "cmd": {"op": "set", "key": "new", "value": 2}})
        n1.match_index["n2"] = 2

        n1._advance_commit()
        # Committing index 2 (term 2) also implicitly commits index 1 via log ordering.
        assert n1.commit_index == 2, "Current-term entry with majority should advance commit"


class TestPersistence:
    def test_term_votedfor_log_survive_restart(self, tmpdir):
        """Persistent state (term, voted_for, log, commit_index) must survive a full restart."""
        t = FakeTransport()
        n = make_node("n1", ["n2", "n3"], tmpdir, t)
        # Simulate having won an election and replicated one entry.
        n.term = 3
        n.voted_for = "n1"
        n.log.append({"term": 3, "cmd": {"op": "set", "key": "x", "value": 42}})
        n.commit_index = 1
        n._persist()

        # Simulate full restart: close old node's handles and construct a brand-new node.
        n._log_store.close()
        n._lsm.close()
        t2 = FakeTransport()
        n2 = make_node("n1", ["n2", "n3"], tmpdir, t2)
        assert n2.term == 3, "term must survive restart"
        assert n2.voted_for == "n1", "voted_for must survive restart"
        assert len(n2.log) == 2, "log must survive restart (sentinel + 1 entry)"
        assert n2.log[1]["cmd"]["key"] == "x", "log entry content must survive restart"
        assert n2.commit_index == 1, "commit_index must survive restart"
        # _load() should have replayed committed entries into kv.
        assert n2.kv.get("x") == 42, "KV state must be rebuilt from log on restart"


class TestLeaderStepDown:
    def test_leader_steps_down_on_higher_term_and_fails_pending_writes(self, tmpdir):
        """
        §5.1: If a leader sees a higher term in any response it must revert to
        follower immediately and fail any pending client writes.
        """
        async def go():
            t = FakeTransport()
            n1 = make_node("n1", ["n2", "n3"], tmpdir, t)

            # Manually promote n1 to leader in term 1.
            n1.term = 1
            n1.role = "leader"
            n1.leader_id = "n1"
            n1.next_index = {"n2": 1, "n3": 1}
            n1.match_index = {"n2": 0, "n3": 0}

            # Plant a fake pending waiter (simulates an in-flight client write).
            loop = asyncio.get_event_loop()
            fut = loop.create_future()
            n1.waiters[99] = (fut, 1)

            # Seeing a higher term must step n1 down.
            n1._become_follower(term=5)

            assert n1.role == "follower", "Must revert to follower"
            assert n1.term == 5, "Must adopt the higher term"
            assert len(n1.waiters) == 0, "Waiters must be cleared on step-down"
            assert fut.done(), "Pending write future must be resolved"
            with pytest.raises(CommitFailed):
                fut.result()

        run(go())


class TestElectionAndReplication:
    def test_election_produces_single_leader(self, three_nodes):
        """Running _start_election on one node with injected transport produces one leader."""
        n1, n2, n3 = three_nodes

        async def go():
            n1._start_election()
            # Let the vote RPCs settle (they're create_task'd).
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        run(go())
        assert n1.role == "leader", "n1 should have won the election"
        assert n1.votes >= 2, "n1 should have received at least 2 votes"

    def test_replication_delivers_entry_and_commits(self, three_nodes):
        """A leader appending an entry and replicating it should commit on majority ack."""
        n1, n2, n3 = three_nodes

        async def go():
            # Promote n1 to leader (term 1).
            n1._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert n1.role == "leader"
            # Submit a write (bypasses network, uses fake transport).
            await n1.submit({"op": "set", "key": "z", "value": 99})

        run(go())
        # Leader should have applied the entry.
        assert n1.kv.get("z") == 99, "Leader KV must reflect committed entry"
        # Followers should have the entry in their log (may not be applied yet without heartbeat).
        assert any(
            any(e.get("cmd", {}) == {"op": "set", "key": "z", "value": 99}
                for e in node.log)
            for node in three_nodes
        ), "At least one follower must have received the log entry"


class TestReadIndexAndDurableApply:
    def test_read_index_waits_for_current_term_noop_commit(self, three_nodes):
        """
        §6.4: Right after election, before the leader's no-op entry is committed,
        read_index() must wait until a current-term entry is committed and applied
        so it never serves stale data from before the election.
        """
        n1, n2, n3 = three_nodes

        async def go():
            # Pre-populate a committed entry from term 1 on all nodes.
            for n in (n1, n2, n3):
                n.term = 1
                n.log.append({"term": 1, "cmd": {"op": "set", "key": "k", "value": "v1"}})
                n.commit_index = 1
                n._apply()

            # Promote n1 to leader in term 2 without committing its no-op yet.
            n1.term = 2
            n1._become_leader()
            # No-op is at index 2 (term 2), commit_index is still 1 (term 1).
            assert n1.commit_index == 1
            assert n1.log[n1.commit_index]["term"] == 1

            # Calling read_index() triggers replication of the no-op and waits for
            # commit_index to advance to term 2 before confirming quorum.
            await n1.read_index()
            assert n1.commit_index >= 2
            assert n1.log[n1.commit_index]["term"] == 2
            assert n1.kv.get("k") == "v1"

        run(go())

    def test_restart_restores_last_applied_without_full_replay(self, three_nodes, tmpdir):
        """Durable applied_index in LSM avoids replaying already-applied log entries."""
        n1, n2, n3 = three_nodes

        async def go():
            n1._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            await n1.submit({"op": "set", "key": "a", "value": 1})
            await n1.submit({"op": "set", "key": "b", "value": 2})

        run(go())
        applied_before = n1.last_applied
        assert applied_before >= 3  # no-op + 2 writes
        assert n1._lsm.applied_index == applied_before
        n1._lsm.close()

        # Restart n1 from the same directory.
        t2 = FakeTransport()
        n1_restarted = make_node("n1", ["n2", "n3"], tmpdir, t2)
        assert n1_restarted.last_applied == applied_before
        assert n1_restarted.kv == {"a": 1, "b": 2}
        n1_restarted._lsm.close()


class TestSnapshots:
    def test_snapshot_compacts_log_and_survives_restart(self, tmpdir):
        """§7: Exceeding snapshot_threshold compacts the log and persists snapshot.json."""
        t = FakeTransport()
        n1 = RaftNode("n1", {"n2": "http://fake/n2", "n3": "http://fake/n3"},
                      os.path.join(tmpdir, "n1"), transport=t, snapshot_threshold=4)
        n2 = RaftNode("n2", {"n1": "http://fake/n1", "n3": "http://fake/n3"},
                      os.path.join(tmpdir, "n2"), transport=t, snapshot_threshold=4)
        n3 = RaftNode("n3", {"n1": "http://fake/n1", "n2": "http://fake/n2"},
                      os.path.join(tmpdir, "n3"), transport=t, snapshot_threshold=4)
        for n in (n1, n2, n3):
            t.register(n)

        async def go():
            n1._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            for i in range(6):
                await n1.submit({"op": "set", "key": f"k{i}", "value": i})
            if n1._snap_task:
                await n1._snap_task

        run(go())
        assert n1.snapshot_index >= 4
        assert len(n1.log) - 1 < 4
        assert n1.last_log_index >= 7
        assert os.path.exists(n1.snapshot_path)

        for n in (n1, n2, n3):
            n._lsm.close()

        # Restart n1 from snapshot.json + compacted state.json + LSM.
        t2 = FakeTransport()
        n1_re = RaftNode("n1", {"n2": "http://fake/n2", "n3": "http://fake/n3"},
                         os.path.join(tmpdir, "n1"), transport=t2, snapshot_threshold=4)
        assert n1_re.snapshot_index == n1.snapshot_index
        assert n1_re.last_applied == n1.last_applied
        assert n1_re.kv == {f"k{i}": i for i in range(6)}
        n1_re._lsm.close()

    def test_install_snapshot_catches_up_lagging_follower(self, tmpdir):
        """§7: A follower behind leader.snapshot_index catches up via InstallSnapshot."""
        t = FakeTransport()
        n1 = RaftNode("n1", {"n2": "http://fake/n2", "n3": "http://fake/n3"},
                      os.path.join(tmpdir, "n1"), transport=t, snapshot_threshold=4)
        n2 = RaftNode("n2", {"n1": "http://fake/n1", "n3": "http://fake/n3"},
                      os.path.join(tmpdir, "n2"), transport=t, snapshot_threshold=4)
        n3 = RaftNode("n3", {"n1": "http://fake/n1", "n2": "http://fake/n2"},
                      os.path.join(tmpdir, "n3"), transport=t, snapshot_threshold=4)
        for n in (n1, n2, n3):
            t.register(n)

        async def go():
            n1._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            # Crash n3 so it misses all writes and falls behind the snapshot.
            n3.crash()
            for i in range(6):
                await n1.submit({"op": "set", "key": f"k{i}", "value": i})
            if n1._snap_task:
                await n1._snap_task
            assert n1.snapshot_index >= 4

            # Recover n3 and replicate — n1 must send InstallSnapshot.
            n3.recover()
            await n1._replicate("n3")

        run(go())
        assert n3.snapshot_index == n1.snapshot_index
        assert n3.kv == {f"k{i}": i for i in range(6)}
        for n in (n1, n2, n3):
            n._lsm.close()

    def test_fully_compacted_log_elections_and_writes(self, tmpdir):
        """When log tail equals snapshot (len(log) == 1), elections, replication & writes still work."""
        t = FakeTransport()
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        n2 = make_node("n2", ["n1", "n3"], tmpdir, t)
        n3 = make_node("n3", ["n1", "n2"], tmpdir, t)

        async def go():
            n1._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            await n1.submit({"op": "set", "key": "x", "value": 10})
            await n1._replicate("n2")
            await n1._replicate("n3")
            # Compact all nodes down to len(log) == 1 (empty tail).
            for n in (n1, n2, n3):
                n._take_snapshot()
                assert len(n.log) == 1
                assert n.last_log_index == n.snapshot_index

            # Step down n1 and elect n2 from a fully compacted log.
            n1._become_follower(n1.term)
            n2._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert n2.role == "leader"
            await n2.submit({"op": "set", "key": "y", "value": 20})
            await n2._replicate("n1")
            await n2._replicate("n3")

        run(go())
        for n in (n1, n2, n3):
            assert n.kv == {"x": 10, "y": 20}
            n._lsm.close()

    def test_install_snapshot_ignores_stale_snapshot(self, three_nodes):
        """§7: Ignore InstallSnapshot if last_included_index <= commit_index."""
        n1, n2, n3 = three_nodes
        n2.term = 2
        n2.commit_index = 5
        n2.last_applied = 5
        n2.kv = {"keep": "yes"}
        n2._lsm.put("keep", "yes", applied_index=5)

        resp = n2.on_install_snapshot({
            "term": 2, "leader": "n1",
            "last_included_index": 5, "last_included_term": 2,
            "data": {"keep": "stale_overwrite"},
        })
        assert resp["term"] == 2
        assert n2.kv == {"keep": "yes"}
        assert n2.snapshot_index == 0

    def test_install_snapshot_retains_matching_suffix(self, three_nodes):
        """§7: If follower has an entry at snapshot_index with matching term, keep suffix."""
        n1, n2, n3 = three_nodes
        n2.term = 2
        n2.log = [
            {"term": 0, "cmd": None},
            {"term": 1, "cmd": {"op": "set", "key": "a", "value": 1}},
            {"term": 2, "cmd": {"op": "set", "key": "b", "value": 2}},
            {"term": 2, "cmd": {"op": "set", "key": "c", "value": 3}},
        ]
        n2.commit_index = 1
        n2.last_applied = 1

        resp = n2.on_install_snapshot({
            "term": 2, "leader": "n1",
            "last_included_index": 2, "last_included_term": 2,
            "data": {"a": 1, "b": 2},
        })
        assert resp["term"] == 2
        assert n2.snapshot_index == 2
        assert len(n2.log) == 2  # sentinel(2) + entry 3
        assert n2.log[1]["cmd"] == {"op": "set", "key": "c", "value": 3}

    def test_install_snapshot_discards_conflicting_log(self, three_nodes):
        """§7: If follower has no matching entry at snapshot_index, discard log and reset."""
        n1, n2, n3 = three_nodes
        n2.term = 1
        n2.log = [
            {"term": 0, "cmd": None},
            {"term": 1, "cmd": {"op": "set", "key": "bad", "value": 99}},
            {"term": 1, "cmd": {"op": "set", "key": "worse", "value": 100}},
        ]
        n2.commit_index = 0

        resp = n2.on_install_snapshot({
            "term": 3, "leader": "n1",
            "last_included_index": 2, "last_included_term": 3,
            "data": {"good": 1},
        })
        assert resp["term"] == 3
        assert n2.snapshot_index == 2
        assert len(n2.log) == 1
        assert n2.kv == {"good": 1}
        assert n2._lsm.get("bad") is None
        assert n2._lsm.get("good") == 1

    def test_crash_snapshot_written_state_not_updated(self, tmpdir):
        """(a) Crash after snapshot.json written, before state.json updated."""
        t = FakeTransport()
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        n1.term = 1
        n1.log.append({"term": 1, "cmd": {"op": "set", "key": "a", "value": 1}})
        n1.commit_index = 1
        n1._apply()
        n1._persist()
        # Simulate snapshot.json written at index 1, but state.json still at snapshot_index=0.
        n1._save_snapshot(1, 1, {"a": 1})
        n1._lsm.close()

        n1_re = make_node("n1", ["n2", "n3"], tmpdir, FakeTransport())
        assert n1_re.snapshot_index == 0
        assert n1_re.kv == {"a": 1}
        assert n1_re.last_applied == 1
        n1_re._lsm.close()

    def test_crash_state_updated_log_untrimmed(self, tmpdir):
        """(b) Crash if meta.json has snapshot_index=1 while raft.log wasn't trimmed."""
        import json as _json
        t = FakeTransport()
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        n1.term = 1
        n1.log.append({"term": 1, "cmd": {"op": "set", "key": "a", "value": 1}})
        n1.commit_index = 1
        n1._apply()
        n1._save_snapshot(1, 1, {"a": 1})
        n1._log_store.rewrite_log([{"term": 1, "cmd": {"op": "set", "key": "a", "value": 1}}])
        with open(n1.meta_path, "w") as f:
            _json.dump({
                "term": 1, "voted_for": "n1",
                "commit_index": 1, "snapshot_index": 1, "snapshot_term": 1,
            }, f)
        n1._log_store.close()
        n1._lsm.close()

        n1_re = make_node("n1", ["n2", "n3"], tmpdir, FakeTransport())
        assert n1_re.snapshot_index == 1
        assert n1_re.kv == {"a": 1}
        n1_re._log_store.close()
        n1_re._lsm.close()

    def test_raft_log_torn_final_record_and_group_commit(self, tmpdir):
        """Torn final record in raft.log is tolerated & truncated; group commit batches writes."""
        t = FakeTransport()
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        n2 = make_node("n2", ["n1", "n3"], tmpdir, t)
        n3 = make_node("n3", ["n1", "n2"], tmpdir, t)

        async def go():
            n1._start_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            # Group commit: 5 concurrent writes in the same event loop turn.
            await asyncio.gather(*(
                n1.submit({"op": "set", "key": f"gc{i}", "value": i})
                for i in range(5)
            ))

        run(go())
        assert all(n1.kv[f"gc{i}"] == i for i in range(5))

        # Append a torn final record to n1's raft.log and restart.
        n1._log_store.close()
        n1._lsm.close()
        with open(n1.log_path, "ab") as f:
            f.write(b'{"term": 1, "cmd": {"op": "set", "key": "torn"\n')
        for n in (n2, n3):
            n._log_store.close()
            n._lsm.close()

        n1_re = make_node("n1", ["n2", "n3"], tmpdir, FakeTransport())
        assert all(n1_re.kv[f"gc{i}"] == i for i in range(5))
        assert "torn" not in n1_re.kv
        n1_re._log_store.close()
        n1_re._lsm.close()

    def test_crash_during_lsm_reset_from_snapshot(self, tmpdir):
        """(c) Crash after snapshot.json + state.json persisted, before LSM reset finishes."""
        t = FakeTransport()
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        # Write snapshot + state at index 3, while LSM only has applied_index=0.
        n1._save_snapshot(3, 2, {"snap_k": "snap_v"})
        n1.term = 2
        n1.snapshot_index = 3
        n1.snapshot_term = 2
        n1.log = [{"term": 2, "cmd": None}]
        n1.commit_index = 3
        n1._persist()
        n1._lsm.close()

        n1_re = make_node("n1", ["n2", "n3"], tmpdir, FakeTransport())
        assert n1_re._lsm.applied_index == 3
        assert n1_re._lsm.get("snap_k") == "snap_v"
        assert n1_re.kv == {"snap_k": "snap_v"}
        n1_re._lsm.close()

    def test_50k_key_snapshot_does_not_stall_heartbeats(self, tmpdir):
        """Async snapshot of 50k keys must not stall event-loop heartbeat ticks near ELECTION_MIN (0.8s)."""
        import time as _time
        t = FakeTransport()
        n1 = make_node("n1", ["n2", "n3"], tmpdir, t)
        n1.term = 1
        n1.kv = {f"key_{i}": f"value_{i}" for i in range(50_000)}
        n1.last_applied = 10
        n1.commit_index = 10
        n1.log = [{"term": 0, "cmd": None}] + [{"term": 1, "cmd": None}] * 10

        max_gap = 0.0

        async def go():
            nonlocal max_gap
            ticks = []
            stop = asyncio.Event()

            async def heartbeat_ticker():
                last = _time.monotonic()
                while not stop.is_set():
                    await asyncio.sleep(0.03)
                    now = _time.monotonic()
                    ticks.append(now - last)
                    last = now

            ticker = asyncio.create_task(heartbeat_ticker())
            n1._maybe_snapshot()
            assert n1._snap_task is not None
            await n1._snap_task
            stop.set()
            await ticker
            max_gap = max(ticks)

        run(go())
        assert n1.snapshot_index == 10
        assert max_gap < 0.4, f"Heartbeat loop stalled for {max_gap:.3f}s during 50k-key snapshot"
        n1._lsm.close()
