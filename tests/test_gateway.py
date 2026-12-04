"""Tests for the hardened public demo gateway (raftkv/gateway.py) and dashboard CSP."""

import asyncio
import base64
import hashlib
import re

import aiohttp
from aiohttp import web

from raftkv.gateway import make_gateway_app


def _make_mock_node(state: dict):
    async def status(req):
        summary = req.query.get("summary") == "1"
        data = {
            "id": "n1",
            "role": state.get("role", "leader"),
            "down": state.get("down", False),
            "blocked_peers": state.get("blocked_peers", []),
            "keys": len(state["kv"]),
        }
        if not summary:
            data["kv"] = state["kv"]
        return web.json_response(data)

    async def put_key(req):
        state["last_headers"] = dict(req.headers)
        body = await req.json()
        state["kv"][req.match_info["key"]] = body["value"]
        return web.json_response({"ok": True})

    async def get_key(req):
        state["last_query"] = req.query_string
        k = req.match_info["key"]
        if k not in state["kv"]:
            return web.json_response({"error": "not_found"}, status=404)
        return web.json_response({"key": k, "value": state["kv"][k]})

    async def slow(req):
        await asyncio.sleep(0.5)
        return web.json_response({"ok": True})

    async def crash(req):
        state["down"] = True
        return web.json_response({"ok": True})

    async def recover(req):
        state["recover_calls"] = state.get("recover_calls", 0) + 1
        was_down = state["down"]
        state["down"] = False
        return web.json_response({"ok": True, "recovered": was_down})

    async def partition(req):
        state["partition_calls"] = state.get("partition_calls", 0) + 1
        body = await req.json()
        state["blocked_peers"] = [] if body.get("isolate") is False else ["n2"]
        return web.json_response({"ok": True})

    async def raft_rpc(req):
        return web.json_response({"term": 1, "granted": True})

    app = web.Application()
    app.add_routes([
        web.get("/status", status),
        web.put("/kv/{key}", put_key),
        web.get("/kv/{key}", get_key),
        web.get("/slow", slow),
        web.post("/admin/crash", crash),
        web.post("/admin/recover", recover),
        web.post("/admin/partition", partition),
        web.post("/raft/request_vote", raft_rpc),
        web.post("/raft/append_entries", raft_rpc),
        web.post("/raft/install_snapshot", raft_rpc),
    ])
    return app


def test_gateway_hardening_csp_xff_proxy_healthz_and_auto_heal():
    async def run():
        node_state = {"kv": {}, "role": "follower", "down": False, "blocked_peers": []}
        node_runner = web.AppRunner(_make_mock_node(node_state))
        await node_runner.setup()
        node_site = web.TCPSite(node_runner, "127.0.0.1", 0)
        await node_site.start()
        node_port = node_site._server.sockets[0].getsockname()[1]
        node_url = f"http://127.0.0.1:{node_port}"

        gw_app = make_gateway_app(
            nodes={"n1": node_url, "n2": node_url, "n3": node_url},
            demo_mode=True,
            max_keys=5,
            write_limit=3,
            admin_limit=2,
            trusted_proxy_hops=1,
            auto_heal_sec=0.25,
            proxy_timeout=0.15,
        )
        gw_runner = web.AppRunner(gw_app)
        await gw_runner.setup()
        gw_site = web.TCPSite(gw_runner, "127.0.0.1", 0)
        await gw_site.start()
        gw_port = gw_site._server.sockets[0].getsockname()[1]
        base = f"http://127.0.0.1:{gw_port}"

        try:
            async with aiohttp.ClientSession() as s:
                # 1. /healthz returns 503 when no leader exists, 200 once leader is elected
                async with s.get(f"{base}/healthz") as r:
                    assert r.status == 503
                    assert (await r.json())["ok"] is False
                node_state["role"] = "leader"
                async with s.get(f"{base}/healthz") as r:
                    assert r.status == 200
                    assert (await r.json())["leader"] == "n1"

                # 2. CSP + Dashboard HTML consistency (no 'unsafe-inline', SHA-256 hashes match)
                async with s.get(f"{base}/") as r:
                    assert r.status == 200
                    csp = r.headers["Content-Security-Policy"]
                    assert "'unsafe-inline'" not in csp
                    html = await r.text()
                    assert "Shared live demo" in html
                    assert not re.search(r'\bon(click|input|change)\s*=', html, re.IGNORECASE)
                    assert not re.search(r'\bstyle\s*=', html, re.IGNORECASE)
                    for tag in ("style", "script"):
                        m = re.search(rf"<{tag}>(.*?)</{tag}>", html, re.DOTALL)
                        assert m is not None
                        h = base64.b64encode(hashlib.sha256(m.group(1).encode("utf-8")).digest()).decode("ascii")
                        assert f"'sha256-{h}'" in csp

                # 3. /cluster returns relative URLs & /raft/* is blocked (403)
                async with s.get(f"{base}/cluster") as r:
                    assert r.status == 200
                    assert (await r.json())["nodes"] == {"n1": "/n1", "n2": "/n2", "n3": "/n3"}
                for rpc in ("request_vote", "append_entries", "install_snapshot"):
                    async with s.post(f"{base}/n1/raft/{rpc}", json={}) as r:
                        assert r.status == 403

                # 4. Proxy details: special chars (%2F), query string (?stale=1), hop-by-hop stripped
                async with s.put(
                    f"{base}/n1/kv/dir%2Fsub",
                    json={"value": "ok"},
                    headers={"Connection": "X-Custom-Hop", "X-Custom-Hop": "dropme", "Keep-Alive": "timeout=5"},
                ) as r:
                    assert r.status == 200
                assert "X-Custom-Hop" not in node_state["last_headers"]
                assert "Keep-Alive" not in node_state["last_headers"]
                async with s.get(f"{base}/n2/kv/dir%2Fsub?stale=1") as r:
                    assert r.status == 200
                    assert (await r.json()) == {"key": "dir/sub", "value": "ok"}
                    assert node_state["last_query"] == "stale=1"

                # 5. Proxy timeout -> 504
                async with s.get(f"{base}/n1/slow") as r:
                    assert r.status == 504

                # 6. X-Forwarded-For spoofing does NOT bypass rate limit (TRUSTED_PROXY_HOPS=1)
                # Note: 1 PUT from step 4 used socket IP; now test real IP 203.0.113.5
                for i in range(3):
                    spoof = f"10.0.0.{i}, 203.0.113.5"
                    async with s.put(
                        f"{base}/n1/kv/r{i}", json={"value": i},
                        headers={"X-Forwarded-For": spoof},
                    ) as r:
                        assert r.status == 200
                # 4th write with a DIFFERENT spoofed prefix but same real IP must be 429
                async with s.put(
                    f"{base}/n1/kv/r3", json={"value": 3},
                    headers={"X-Forwarded-For": "192.168.1.99, 203.0.113.5"},
                ) as r:
                    assert r.status == 429
                # Different real IP gets its own bucket (200)
                async with s.put(
                    f"{base}/n1/kv/r4", json={"value": 4},
                    headers={"X-Forwarded-For": "10.0.0.1, 203.0.113.6"},
                ) as r:
                    assert r.status == 200

                # 7. Auto-heal recovers crashed & partitioned nodes after auto_heal_sec (0.25s)
                async with s.post(f"{base}/n1/admin/crash") as r:
                    assert r.status == 200
                async with s.post(f"{base}/n1/admin/partition", json={"isolate": True}) as r:
                    assert r.status == 200
                assert node_state["down"] is True
                assert node_state["blocked_peers"] == ["n2"]
                await asyncio.sleep(0.55)
                assert node_state["down"] is False
                assert node_state["blocked_peers"] == []
        finally:
            await gw_runner.cleanup()
            await node_runner.cleanup()

        # 8. Unreachable upstream returns 502
        bad_gw = make_gateway_app(
            nodes={"n1": "http://127.0.0.1:1", "n2": "http://127.0.0.1:1", "n3": "http://127.0.0.1:1"},
            demo_mode=False,
        )
        bad_runner = web.AppRunner(bad_gw)
        await bad_runner.setup()
        bad_site = web.TCPSite(bad_runner, "127.0.0.1", 0)
        await bad_site.start()
        bad_port = bad_site._server.sockets[0].getsockname()[1]
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(f"http://127.0.0.1:{bad_port}/n1/status") as r:
                    assert r.status == 502
        finally:
            await bad_runner.cleanup()

    asyncio.run(run())


def test_heal_all_idempotent_summary_and_burst_latency():
    """
    Verify /status?summary=1, /cluster/status, selective /admin/heal-all,
    idempotent node.recover(), and that 10x Heal All bursts never slow or
    rate-limit /cluster/status?summary=1.
    """
    import os
    import tempfile
    import time
    from raftkv.node import RaftNode

    # 1. RaftNode.recover() is a no-op when healthy
    with tempfile.TemporaryDirectory() as d:
        n = RaftNode("n1", {}, d)
        assert n.recover() is False
        n.crash()
        assert n.recover() is True
        assert n.recover() is False
        n._log_store.close()
        n._lsm.close()

    # 2. Gateway /cluster/status?summary=1 + selective /admin/heal-all + 10x burst
    async def run():
        s1 = {"kv": {"a": 1}, "role": "leader", "down": False, "blocked_peers": []}
        s2 = {"kv": {"a": 1}, "role": "follower", "down": True, "blocked_peers": []}
        s3 = {"kv": {"a": 1}, "role": "follower", "down": False, "blocked_peers": ["n1"]}
        runners = []
        urls = {}
        for nid, st in (("n1", s1), ("n2", s2), ("n3", s3)):
            r = web.AppRunner(_make_mock_node(st))
            await r.setup()
            site = web.TCPSite(r, "127.0.0.1", 0)
            await site.start()
            port = site._server.sockets[0].getsockname()[1]
            urls[nid] = f"http://127.0.0.1:{port}"
            runners.append(r)

        gw_app = make_gateway_app(nodes=urls, demo_mode=True, admin_limit=5)
        gw_runner = web.AppRunner(gw_app)
        await gw_runner.setup()
        gw_site = web.TCPSite(gw_runner, "127.0.0.1", 0)
        await gw_site.start()
        base = f"http://127.0.0.1:{gw_site._server.sockets[0].getsockname()[1]}"

        try:
            async with aiohttp.ClientSession() as s:
                # /cluster/status?summary=1 omits kv
                async with s.get(f"{base}/cluster/status?summary=1") as r:
                    assert r.status == 200
                    body = await r.json()
                    assert set(body["nodes"].keys()) == {"/n1", "/n2", "/n3"}
                    assert "kv" not in body["nodes"]["/n1"]

                # Selective /admin/heal-all: only n2 recovered, only n3 reconnected, n1 untouched
                async with s.post(f"{base}/admin/heal-all") as r:
                    assert r.status == 200
                    res = await r.json()
                    assert res["recovered"] == ["n2"]
                    assert res["reconnected"] == ["n3"]
                assert s1.get("recover_calls", 0) == 0
                assert s1.get("partition_calls", 0) == 0

                # Burst 10x Heal All while polling /cluster/status?summary=1:
                # /admin/heal-all hits admin_limit (429 after 5), but /cluster/status stays 200 & < 200ms
                lats = []
                for _ in range(10):
                    t0 = time.perf_counter()
                    hr, sr = await asyncio.gather(
                        s.post(f"{base}/admin/heal-all"),
                        s.get(f"{base}/cluster/status?summary=1"),
                    )
                    lats.append((time.perf_counter() - t0) * 1000.0)
                    assert sr.status == 200
                    await hr.release()
                    await sr.release()
                assert max(lats) < 200.0, f"Status burst max latency too high: {max(lats):.1f}ms"
        finally:
            await gw_runner.cleanup()
            for r in runners:
                await r.cleanup()

    asyncio.run(run())
