"""HTTP layer: Raft RPCs between nodes, KV API for clients, admin API for the dashboard."""
import argparse
import asyncio
import os

from aiohttp import web

from .node import CommitFailed, NotLeader, RaftNode

DASHBOARD = os.path.join(os.path.dirname(__file__), "..", "dashboard", "index.html")


@web.middleware
async def cors(request, handler):
    resp = web.Response() if request.method == "OPTIONS" else await handler(request)
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET,PUT,DELETE,POST,OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp


def make_app(node: RaftNode) -> web.Application:
    unavailable = lambda: web.json_response({"error": "node_down"}, status=503)

    async def request_vote(req):
        if node.down:
            return unavailable()
        body = await req.json()
        if body.get("candidate") in node.blocked_peers:
            return unavailable()
        return web.json_response(node.on_request_vote(body))

    async def append_entries(req):
        if node.down:
            return unavailable()
        body = await req.json()
        if body.get("leader") in node.blocked_peers:
            return unavailable()
        return web.json_response(node.on_append_entries(body))

    async def install_snapshot(req):
        if node.down:
            return unavailable()
        body = await req.json()
        if body.get("leader") in node.blocked_peers:
            return unavailable()
        return web.json_response(node.on_install_snapshot(body))

    async def write(cmd):
        if node.down:
            return unavailable()
        try:
            await node.submit(cmd)
            return web.json_response({"ok": True})
        except NotLeader as e:
            return web.json_response({"error": "not_leader", "leader": e.leader}, status=409)
        except (asyncio.TimeoutError, CommitFailed):
            return web.json_response({"error": "commit_failed"}, status=504)

    async def put_key(req):
        body = await req.json()
        return await write({"op": "set", "key": req.match_info["key"], "value": body["value"]})

    async def delete_key(req):
        return await write({"op": "delete", "key": req.match_info["key"]})

    async def get_key(req):
        if node.down:
            return unavailable()
        stale_ok = req.query.get("stale") == "1"
        if stale_ok:
            # Explicitly stale follower read — no leadership check.
            key = req.match_info["key"]
            if key not in node.kv:
                return web.json_response({"error": "not_found"}, status=404)
            return web.json_response({"key": key, "value": node.kv[key]})
        # Linearizable read (default): use ReadIndex protocol (§6.4).
        # Non-leaders redirect; leaders confirm quorum before serving.
        if node.role != "leader":
            return web.json_response({"error": "not_leader", "leader": node.leader_id}, status=409)
        try:
            await node.read_index()
        except NotLeader as e:
            return web.json_response({"error": "not_leader", "leader": e.leader}, status=409)
        except asyncio.TimeoutError:
            return web.json_response({"error": "read_index_timeout"}, status=503)
        key = req.match_info["key"]
        if key not in node.kv:
            return web.json_response({"error": "not_found"}, status=404)
        return web.json_response({"key": key, "value": node.kv[key]})

    async def status(req):
        summary = req.query.get("summary") == "1"
        return web.json_response(node.status(summary=summary))

    async def crash(req):
        node.crash()
        return web.json_response({"ok": True})

    async def recover(req):
        recovered = await asyncio.to_thread(node.recover)
        return web.json_response({"ok": True, "recovered": recovered})

    async def partition(req):
        body = await req.json()
        if "isolate" in body:
            blocked = list(node.peers.keys()) if body["isolate"] else []
        else:
            blocked = body.get("blocked_peers", [])
        node.set_partition(blocked)
        return web.json_response({"ok": True, "blocked_peers": sorted(node.blocked_peers)})

    async def latency(req):
        body = await req.json()
        node.set_latency(body.get("ms", 0))
        return web.json_response({"ok": True, "latency_ms": node.latency_ms})

    async def cluster_info(req):
        nodes = dict(node.peers)
        nodes[node.id] = f"http://{req.host}"
        return web.json_response({"nodes": nodes})

    async def dashboard(req):
        return web.FileResponse(DASHBOARD)

    async def on_startup(app):
        await node.start()

    async def on_cleanup(app):
        await node.stop()

    app = web.Application(middlewares=[cors])
    app.add_routes([
        web.get("/", dashboard),
        web.post("/raft/request_vote", request_vote),
        web.post("/raft/append_entries", append_entries),
        web.post("/raft/install_snapshot", install_snapshot),
        web.put("/kv/{key}", put_key),
        web.delete("/kv/{key}", delete_key),
        web.get("/kv/{key}", get_key),
        web.get("/status", status),
        web.post("/admin/crash", crash),
        web.post("/admin/recover", recover),
        web.post("/admin/partition", partition),
        web.post("/admin/latency", latency),
        web.get("/cluster", cluster_info),
    ])
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--peers", default="", help="id=url,id=url")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--snapshot-threshold", type=int, default=100)
    a = ap.parse_args()
    peers = dict(p.split("=", 1) for p in a.peers.split(",") if p)
    node = RaftNode(a.id, peers, os.path.join(a.data_dir, a.id),
                    snapshot_threshold=a.snapshot_threshold)
    web.run_app(make_app(node), host=a.host, port=a.port, print=None)


if __name__ == "__main__":
    main()
