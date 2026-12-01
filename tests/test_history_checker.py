"""
Phase 5: History-based linearizability checker tests + slow chaos integration test.
"""

import json
import os
import random
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

import pytest

from raftkv.checker import OpEvent, check_key_history, classify_outcome


# ---------------------------------------------------------------------------
# Unit tests for outcome classification, indeterminate +inf, bounds & mutations
# ---------------------------------------------------------------------------

def test_outcome_classification_mapping():
    assert classify_outcome("put", 200, {"ok": True}) == "ok"
    assert classify_outcome("get", 200, {"key": "k", "value": 1}) == "ok"
    assert classify_outcome("get", 404, {"error": "not_found"}) == "not_found"
    assert classify_outcome("put", 409, {"error": "not_leader"}) == "rejected"
    assert classify_outcome("get", 409, {"error": "not_leader"}) == "rejected"
    assert classify_outcome("put", 503, {"error": "node_down"}) == "rejected"
    assert classify_outcome("delete", 503, None) == "rejected"
    assert classify_outcome("get", 503, {"error": "read_index_timeout"}) == "indeterminate"
    assert classify_outcome("put", 504, {"error": "commit_failed"}) == "indeterminate"
    assert classify_outcome("put", None, None) == "indeterminate"
    assert classify_outcome("get", None, None) == "indeterminate"


def test_late_committing_indeterminate_write_is_accepted():
    """An indeterminate write has end_t = +inf: it may take effect AFTER its timeout."""
    events = [
        OpEvent("put", "k", "v1", 0.0, 1.0, "ok"),
        # Timed out at t=2.0, but actually replicated & committed at t=3.2:
        OpEvent("put", "k", "v2", 1.1, 2.0, "indeterminate"),
        OpEvent("get", "k", "v1", 2.1, 2.5, "ok"),   # read before v2 took effect
        OpEvent("get", "k", "v2", 3.5, 4.0, "ok"),   # read after v2 took effect
    ]
    status, info = check_key_history(events)
    assert status == "PASS", f"Expected PASS, got {status}: {info}"


def test_indeterminate_write_cannot_explain_prior_read():
    """An indeterminate write that started AFTER a read cannot explain that read."""
    events = [
        OpEvent("put", "k", "v1", 0.0, 1.0, "ok"),
        OpEvent("get", "k", "v2", 1.1, 1.5, "ok"),  # impossible: v2 hasn't started yet!
        OpEvent("put", "k", "v2", 2.0, 3.0, "indeterminate"),
    ]
    status, info = check_key_history(events)
    assert status == "FAIL"
    assert info is not None


def test_checker_mutation_stale_read():
    """Injected bug: stale read returning old value after an acknowledged overwrite."""
    events = [
        OpEvent("put", "k", "v1", 0.0, 0.5, "ok"),
        OpEvent("put", "k", "v2", 0.6, 1.0, "ok"),
        OpEvent("get", "k", "v1", 1.1, 1.4, "ok"),  # stale read!
    ]
    status, info = check_key_history(events)
    assert status == "FAIL"
    assert "v1" in info


def test_checker_mutation_dropped_acknowledged_write():
    """Injected bug: acknowledged write dropped (never visible to subsequent read)."""
    events = [
        OpEvent("put", "k", "v1", 0.0, 0.5, "ok"),
        OpEvent("get", "k", None, 0.6, 1.0, "not_found"),
    ]
    status, info = check_key_history(events)
    assert status == "FAIL"
    assert "not_found" in info or "None" in info


def test_checker_mutation_duplicated_reordered_write():
    """Injected bug: old value reappears after a newer write was already observed."""
    events = [
        OpEvent("put", "k", "v1", 0.0, 0.4, "ok"),
        OpEvent("put", "k", "v2", 0.5, 0.9, "ok"),
        OpEvent("get", "k", "v2", 1.0, 1.2, "ok"),
        OpEvent("get", "k", "v1", 1.3, 1.5, "ok"),
    ]
    status, info = check_key_history(events)
    assert status == "FAIL"
    assert info is not None


def test_checker_bounded_search_returns_inconclusive():
    """Exceeding max_states returns INCONCLUSIVE instead of hanging."""
    # Create overlapping concurrent ops to force branching.
    events = [OpEvent("put", "k", f"v{i}", 0.0, 10.0, "ok") for i in range(10)]
    events.append(OpEvent("get", "k", "never_written", 11.0, 12.0, "ok"))
    status, info = check_key_history(events, max_states=5)
    assert status == "INCONCLUSIVE"
    assert "max_states=5" in info


# ---------------------------------------------------------------------------
# Slow integration test: Chaos + Snapshots (snapshot_threshold=5) + Checker
# ---------------------------------------------------------------------------

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = 9200
PORTS = [BASE + 1, BASE + 2, BASE + 3]


def _call(port, method, path, body=None, timeout=3.5):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")
    except Exception:
        return None, None


def _statuses():
    return {p: _call(p, "GET", "/status", timeout=1.0)[1] for p in PORTS}


def _find_leader():
    end = time.time() + 12
    while time.time() < end:
        leaders = [
            p for p, s in _statuses().items()
            if s and s["role"] == "leader" and not s["down"]
        ]
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.1)
    return None


@pytest.mark.slow
def test_chaos_history_with_snapshots():
    """Run a 3-node cluster with snapshot_threshold=5 under faults & verify linearizability."""
    import json as _json  # local import for _call if needed
    d = tempfile.mkdtemp()
    ports = {f"n{i}": BASE + i for i in range(1, 4)}
    procs = []
    for nid, port in ports.items():
        peers = ",".join(f"{o}=http://127.0.0.1:{p}" for o, p in ports.items() if o != nid)
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "raftkv.server", "--id", nid,
             "--port", str(port), "--peers", peers, "--data-dir", d,
             "--snapshot-threshold", "5"],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))

    try:
        end = time.time() + 15
        while time.time() < end:
            if all(_statuses().values()):
                break
            time.sleep(0.1)
        assert _find_leader() is not None

        rng = random.Random(2026)
        keys = ["k0", "k1", "k2"]
        history: dict[str, list[OpEvent]] = {k: [] for k in keys}
        crashed: set[int] = set()
        isolated: set[int] = set()

        for step in range(28):
            if step in (5, 13, 21):
                target = rng.choice(PORTS)
                if step == 13:
                    _call(target, "POST", "/admin/partition", {"isolate": True})
                    isolated.add(target)
                else:
                    _call(target, "POST", "/admin/crash")
                    crashed.add(target)
            elif step in (9, 17, 25):
                for p in list(crashed):
                    _call(p, "POST", "/admin/recover")
                    crashed.discard(p)
                for p in list(isolated):
                    _call(p, "POST", "/admin/partition", {"isolate": False})
                    isolated.discard(p)
                time.sleep(0.3)

            leader = _find_leader()
            if leader is None:
                time.sleep(0.5)
                leader = _find_leader()
                if leader is None:
                    continue

            k = rng.choice(keys)
            op = rng.choices(["put", "delete", "get"], weights=[55, 15, 30])[0]
            t0 = time.monotonic()
            if op == "put":
                val = f"v{step}"
                code, body = _call(leader, "PUT", f"/kv/{k}", {"value": val})
                t1 = time.monotonic()
                history[k].append(OpEvent("put", k, val, t0, t1, classify_outcome("put", code, body)))
            elif op == "delete":
                code, body = _call(leader, "DELETE", f"/kv/{k}")
                t1 = time.monotonic()
                history[k].append(OpEvent("delete", k, None, t0, t1, classify_outcome("delete", code, body)))
            else:
                # Linearizable GET only (no ?stale=1).
                code, body = _call(leader, "GET", f"/kv/{k}")
                t1 = time.monotonic()
                out = classify_outcome("get", code, body)
                val = body["value"] if (out == "ok" and body) else None
                history[k].append(OpEvent("get", k, val, t0, t1, out))

        for p in PORTS:
            _call(p, "POST", "/admin/recover")
            _call(p, "POST", "/admin/partition", {"isolate": False})
        leader = _find_leader()
        assert leader is not None
        for k in keys:
            t0 = time.monotonic()
            code, body = _call(leader, "GET", f"/kv/{k}")
            t1 = time.monotonic()
            out = classify_outcome("get", code, body)
            val = body["value"] if (out == "ok" and body) else None
            history[k].append(OpEvent("get", k, val, t0, t1, out))

        st = _statuses()
        assert any(s and s["snapshot_index"] > 0 for s in st.values())

        for k, evs in history.items():
            status, info = check_key_history(evs)
            assert status == "PASS", f"Linearizability {status} on {k}: {info}"
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()
