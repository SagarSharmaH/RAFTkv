import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = 9100
PORTS = [BASE + 1, BASE + 2, BASE + 3]


def call(port, method, path, body=None, timeout=5):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")
    except Exception:
        return None, None


def statuses():
    return {p: call(p, "GET", "/status", timeout=1)[1] for p in PORTS}


def wait_for(cond, timeout=12):
    end = time.time() + timeout
    while time.time() < end:
        v = cond()
        if v:
            return v
        time.sleep(0.1)
    raise AssertionError("condition not met in time")


def find_leader(exclude=()):
    def f():
        leaders = [p for p, s in statuses().items()
                   if s and s["role"] == "leader" and not s["down"] and p not in exclude]
        return leaders[0] if len(leaders) == 1 else None
    return wait_for(f)


@pytest.fixture(scope="module")
def cluster():
    d = tempfile.mkdtemp()
    ports = {f"n{i}": BASE + i for i in range(1, 4)}
    procs = []
    for nid, port in ports.items():
        peers = ",".join(f"{o}=http://127.0.0.1:{p}" for o, p in ports.items() if o != nid)
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "raftkv.server", "--id", nid,
             "--port", str(port), "--peers", peers, "--data-dir", d],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))
    wait_for(lambda: all(statuses().values()), 15)
    yield
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait()


def test_single_leader_elected(cluster):
    leader = find_leader()
    assert sum(1 for s in statuses().values() if s["role"] == "leader") == 1
    assert leader in PORTS


def test_write_replicates_to_all_nodes(cluster):
    leader = find_leader()
    assert call(leader, "PUT", "/kv/city", {"value": "Bengaluru"})[0] == 200
    for p in PORTS:
        wait_for(lambda p=p: call(p, "GET", "/kv/city?stale=1")[1] == {"key": "city", "value": "Bengaluru"})


def test_follower_rejects_writes_and_names_leader(cluster):
    leader = find_leader()
    follower = next(p for p in PORTS if p != leader)
    code, body = call(follower, "PUT", "/kv/x", {"value": 1})
    assert code == 409 and body["error"] == "not_leader"


def test_leader_crash_failover_keeps_data(cluster):
    old = find_leader()
    call(old, "POST", "/admin/crash")
    new = find_leader(exclude=(old,))
    assert new != old
    assert call(new, "GET", "/kv/city")[1]["value"] == "Bengaluru"
    assert call(new, "PUT", "/kv/after", {"value": "failover"})[0] == 200
    call(old, "POST", "/admin/recover")
    wait_for(lambda: call(old, "GET", "/kv/after?stale=1")[1] == {"key": "after", "value": "failover"})
    wait_for(lambda: call(old, "GET", "/kv/city?stale=1")[0] == 200)


def test_no_write_without_majority(cluster):
    leader = find_leader()
    for p in PORTS:
        if p != leader:
            call(p, "POST", "/admin/crash")
    code, _ = call(leader, "PUT", "/kv/lost", {"value": 1}, timeout=6)
    assert code == 504  # not committed: no quorum
    for p in PORTS:
        call(p, "POST", "/admin/recover")


def test_partition_isolates_leader_and_heals(cluster):
    old = find_leader()
    code, body = call(old, "POST", "/admin/partition", {"isolate": True})
    assert code == 200 and len(body["blocked_peers"]) == 2
    new = find_leader(exclude=(old,))
    assert new != old
    assert call(new, "PUT", "/kv/part", {"value": "healed"})[0] == 200
    # Old isolated leader cannot commit writes
    code, _ = call(old, "PUT", "/kv/split", {"value": "lost"}, timeout=6)
    assert code in (409, 504)
    # Heal partition -> old leader steps down and catches up
    call(old, "POST", "/admin/partition", {"isolate": False})
    wait_for(lambda: call(old, "GET", "/kv/part?stale=1")[1] == {"key": "part", "value": "healed"})


def test_latency_simulation(cluster):
    leader = find_leader()
    code, body = call(leader, "POST", "/admin/latency", {"ms": 100})
    assert code == 200 and body["latency_ms"] == 100
    assert call(leader, "PUT", "/kv/lat", {"value": "ok"})[0] == 200
    call(leader, "POST", "/admin/latency", {"ms": 0})


# ---------------------------------------------------------------------------
# Phase 2: Linearizable reads (ReadIndex §6.4)
# ---------------------------------------------------------------------------

def test_linearizable_read_sees_own_write(cluster):
    """A linearizable GET on the leader always sees its own preceding PUT."""
    leader = find_leader()
    assert call(leader, "PUT", "/kv/linear", {"value": "yes"})[0] == 200
    # Default GET (no ?stale=1) goes through ReadIndex.
    code, body = call(leader, "GET", "/kv/linear")
    assert code == 200 and body["value"] == "yes"


def test_linearizable_read_isolated_leader_fails(cluster):
    """
    A leader isolated in a minority partition must NOT serve linearizable reads.
    It cannot confirm quorum acks for the heartbeat, so read_index() times out.
    """
    leader = find_leader()
    # Write a key so there is data to serve.
    assert call(leader, "PUT", "/kv/iso_key", {"value": "before"})[0] == 200

    # Isolate the leader (it becomes a minority of 1 in a 3-node cluster).
    call(leader, "POST", "/admin/partition", {"isolate": True})

    # Wait for a new leader on the majority side.
    new_leader = find_leader(exclude=(leader,))
    assert new_leader != leader

    # The old isolated leader must refuse linearizable reads (503 or 409).
    code, _ = call(leader, "GET", "/kv/iso_key", timeout=4)
    assert code in (503, 409), (
        f"Isolated leader returned {code} instead of 503/409 — it must not serve "
        "linearizable reads without quorum confirmation"
    )

    # Heal and clean up.
    call(leader, "POST", "/admin/partition", {"isolate": False})
    wait_for(lambda: call(leader, "GET", "/kv/iso_key?stale=1")[0] == 200)
