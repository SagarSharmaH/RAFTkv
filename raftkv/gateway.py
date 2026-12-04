"""
Public HTTP gateway for RaftKV demo deployment.

- Serves the dashboard at GET /
- Exposes /healthz (reports 200 only when a live leader exists, 503 otherwise)
- Exposes /cluster (relative node paths /n1, /n2, /n3)
- Proxies /n1/*, /n2/*, /n3/* to internal 127.0.0.1 node servers
- Blocks /raft/* (403 Forbidden) so internal consensus RPCs are never public
- Enforces DEMO_MODE=1 safeguards (trusted-hop XFF rate limits, key/value/total-key
  caps, request size limit, strict SHA-256 CSP + security headers, and 30s auto-heal)
"""

import asyncio
import base64
import hashlib
import json
import os
import re
import time
from collections import deque
from urllib.parse import unquote

import aiohttp
from aiohttp import web

DASHBOARD = os.path.join(os.path.dirname(__file__), "..", "dashboard", "index.html")

DEFAULT_NODES = {
    "n1": "http://127.0.0.1:8001",
    "n2": "http://127.0.0.1:8002",
    "n3": "http://127.0.0.1:8003",
}

MAX_KEY_LEN = 64
MAX_VAL_BYTES = 1024
MAX_TOTAL_KEYS = 200
MAX_REQUEST_BYTES = 4096
WRITE_RATE_LIMIT = 20   # max PUT/DELETE per IP per window
ADMIN_RATE_LIMIT = 10   # max /admin/* per IP per window
RATE_WINDOW_SEC = 10.0
AUTO_HEAL_SEC = 30.0
PROXY_TIMEOUT_SEC = 6.0

HOP_BY_HOP_HEADERS = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host",
})

CLIENT_KEY = web.AppKey("client", aiohttp.ClientSession)
HEAL_TASK_KEY = web.AppKey("heal_task", asyncio.Task)


def _compute_dashboard_csp() -> str:
    """Compute SHA-256 hashes of the exact raw bytes of <style> and <script> blocks."""
    with open(DASHBOARD, "rb") as f:
        html = f.read().decode("utf-8")
    style_hashes = []
    for m in re.finditer(r"<style>(.*?)</style>", html, re.DOTALL):
        digest = base64.b64encode(hashlib.sha256(m.group(1).encode("utf-8")).digest()).decode("ascii")
        style_hashes.append(f"'sha256-{digest}'")
    script_hashes = []
    for m in re.finditer(r"<script>(.*?)</script>", html, re.DOTALL):
        digest = base64.b64encode(hashlib.sha256(m.group(1).encode("utf-8")).digest()).decode("ascii")
        script_hashes.append(f"'sha256-{digest}'")
    style_src = " ".join(["'self'"] + style_hashes)
    script_src = " ".join(["'self'"] + script_hashes)
    return f"default-src 'self'; style-src {style_src}; script-src {script_src}"


def _client_ip(req: web.Request, trusted_proxy_hops: int = 1) -> str:
    """
    Extract client IP from X-Forwarded-For counted from the right by
    trusted_proxy_hops, ignoring client-supplied leftmost spoofed values.
    Falls back to socket remote address.
    """
    if trusted_proxy_hops > 0:
        xff = req.headers.get("X-Forwarded-For", "")
        if xff:
            parts = [p.strip() for p in xff.split(",") if p.strip()]
            if len(parts) >= trusted_proxy_hops:
                return parts[-trusted_proxy_hops]
    return req.remote or "unknown"


def _strip_hop_by_hop(headers) -> dict[str, str]:
    conn_tokens = set()
    for val in headers.getall("Connection", []):
        for tok in val.split(","):
            t = tok.strip().lower()
            if t:
                conn_tokens.add(t)
    out: dict[str, str] = {}
    for k, v in headers.items():
        lk = k.lower()
        if lk in HOP_BY_HOP_HEADERS or lk in conn_tokens:
            continue
        out[k] = v
    return out


class _RateLimiter:
    def __init__(self, max_hits: int, window_sec: float):
        self.max_hits = max_hits
        self.window_sec = window_sec
        self._hits: dict[str, deque[float]] = {}

    def allow(self, ip: str) -> bool:
        now = time.monotonic()
        q = self._hits.setdefault(ip, deque())
        cutoff = now - self.window_sec
        while q and q[0] < cutoff:
            q.popleft()
        if len(q) >= self.max_hits:
            return False
        q.append(now)
        return True


def make_gateway_app(
    nodes: dict[str, str] | None = None,
    demo_mode: bool | None = None,
    max_keys: int = MAX_TOTAL_KEYS,
    write_limit: int = WRITE_RATE_LIMIT,
    admin_limit: int = ADMIN_RATE_LIMIT,
    trusted_proxy_hops: int | None = None,
    auto_heal_sec: float = AUTO_HEAL_SEC,
    proxy_timeout: float = PROXY_TIMEOUT_SEC,
) -> web.Application:
    nodes = dict(nodes or DEFAULT_NODES)
    if demo_mode is None:
        demo_mode = os.environ.get("DEMO_MODE") == "1"
    if trusted_proxy_hops is None:
        trusted_proxy_hops = int(os.environ.get("TRUSTED_PROXY_HOPS", "1"))

    csp_header = _compute_dashboard_csp()
    write_limiter = _RateLimiter(write_limit, RATE_WINDOW_SEC)
    admin_limiter = _RateLimiter(admin_limit, RATE_WINDOW_SEC)

    @web.middleware
    async def security_headers(request: web.Request, handler):
        resp = await handler(request)
        if demo_mode:
            resp.headers["X-Content-Type-Options"] = "nosniff"
            resp.headers["X-Frame-Options"] = "SAMEORIGIN"
            resp.headers["Referrer-Policy"] = "no-referrer"
            resp.headers["Content-Security-Policy"] = csp_header
        return resp

    async def _auto_heal_loop(app: web.Application):
        unhealthy_since: dict[str, float] = {}
        poll_interval = min(5.0, max(0.05, auto_heal_sec / 4.0))
        while True:
            await asyncio.sleep(poll_interval)
            now = time.monotonic()
            client = app[CLIENT_KEY]
            for nid, url in nodes.items():
                try:
                    async with client.get(
                        f"{url}/status", timeout=aiohttp.ClientTimeout(total=0.8)
                    ) as r:
                        if r.status != 200:
                            continue
                        st = await r.json()
                except Exception:
                    continue
                is_unhealthy = bool(st.get("down")) or bool(st.get("blocked_peers"))
                if is_unhealthy:
                    since = unhealthy_since.setdefault(nid, now)
                    if now - since >= auto_heal_sec:
                        try:
                            if st.get("down"):
                                await client.post(
                                    f"{url}/admin/recover",
                                    timeout=aiohttp.ClientTimeout(total=1.0),
                                )
                            if st.get("blocked_peers"):
                                await client.post(
                                    f"{url}/admin/partition",
                                    json={"isolate": False},
                                    timeout=aiohttp.ClientTimeout(total=1.0),
                                )
                        except Exception:
                            pass
                        unhealthy_since.pop(nid, None)
                else:
                    unhealthy_since.pop(nid, None)

    async def on_startup(app: web.Application):
        app[CLIENT_KEY] = aiohttp.ClientSession()
        if demo_mode and auto_heal_sec > 0:
            app[HEAL_TASK_KEY] = asyncio.create_task(_auto_heal_loop(app))

    async def on_cleanup(app: web.Application):
        heal_task = app.get(HEAL_TASK_KEY)
        if heal_task is not None:
            heal_task.cancel()
            try:
                await heal_task
            except asyncio.CancelledError:
                pass
        await app[CLIENT_KEY].close()

    async def dashboard(req: web.Request):
        return web.FileResponse(DASHBOARD)

    async def healthz(req: web.Request):
        client = req.app[CLIENT_KEY]
        leader_id = None
        for url in nodes.values():
            try:
                async with client.get(
                    f"{url}/status", timeout=aiohttp.ClientTimeout(total=0.8)
                ) as r:
                    if r.status == 200:
                        st = await r.json()
                        if st.get("role") == "leader" and not st.get("down"):
                            leader_id = st.get("id")
                            break
            except Exception:
                continue
        if leader_id is None:
            return web.json_response(
                {"ok": False, "leader": None, "demo_mode": demo_mode},
                status=503,
            )
        return web.json_response({"ok": True, "leader": leader_id, "demo_mode": demo_mode})

    async def cluster_info(req: web.Request):
        return web.json_response({
            "nodes": {nid: f"/{nid}" for nid in nodes},
            "demo_mode": demo_mode,
        })

    async def cluster_status(req: web.Request):
        """Aggregate /status from all nodes in parallel (never admin-rate-limited)."""
        client = req.app[CLIENT_KEY]
        qs = "?summary=1" if req.query.get("summary") == "1" else ""

        async def fetch_one(nid: str, url: str):
            try:
                async with client.get(
                    f"{url}/status{qs}", timeout=aiohttp.ClientTimeout(total=1.5)
                ) as r:
                    return f"/{nid}", (await r.json() if r.status == 200 else None)
            except Exception:
                return f"/{nid}", None

        results = await asyncio.gather(*(fetch_one(nid, url) for nid, url in nodes.items()))
        return web.json_response({"nodes": dict(results)})

    async def heal_all(req: web.Request):
        """Idempotent Heal All: counts as 1 admin hit and only touches unhealthy nodes."""
        if demo_mode:
            ip = _client_ip(req, trusted_proxy_hops)
            if not admin_limiter.allow(ip):
                return web.json_response({"error": "rate_limited"}, status=429)
        client = req.app[CLIENT_KEY]

        async def check_and_heal(nid: str, url: str):
            rec, part = False, False
            try:
                async with client.get(
                    f"{url}/status?summary=1", timeout=aiohttp.ClientTimeout(total=1.0)
                ) as r:
                    if r.status != 200:
                        return nid, rec, part
                    st = await r.json()
            except Exception:
                return nid, rec, part

            if st.get("down"):
                try:
                    async with client.post(
                        f"{url}/admin/recover", timeout=aiohttp.ClientTimeout(total=2.0)
                    ) as rr:
                        rec = rr.status == 200
                except Exception:
                    pass
            if st.get("blocked_peers"):
                try:
                    async with client.post(
                        f"{url}/admin/partition", json={"isolate": False},
                        timeout=aiohttp.ClientTimeout(total=1.0),
                    ) as pr:
                        part = pr.status == 200
                except Exception:
                    pass
            return nid, rec, part

        res = await asyncio.gather(*(check_and_heal(nid, url) for nid, url in nodes.items()))
        return web.json_response({
            "ok": True,
            "recovered": [nid for nid, r, _ in res if r],
            "reconnected": [nid for nid, _, p in res if p],
        })

    async def proxy(req: web.Request):
        nid = req.match_info["nid"]
        if nid not in nodes:
            return web.json_response({"error": "unknown_node"}, status=404)

        # Preserve percent-encoding (e.g. %2F in keys) using raw_path.
        raw_path_only = req.raw_path.split("?", 1)[0]
        prefix = f"/{nid}"
        raw_tail = raw_path_only[len(prefix):].lstrip("/") if raw_path_only.startswith(prefix) else ""
        decoded_tail = unquote(raw_tail)

        # Never expose internal Raft RPCs publicly (check both raw and decoded).
        if (
            decoded_tail == "raft"
            or decoded_tail.startswith("raft/")
            or raw_tail == "raft"
            or raw_tail.startswith("raft/")
        ):
            return web.json_response({"error": "forbidden"}, status=403)

        body_bytes = await req.read()

        if demo_mode:
            ip = _client_ip(req, trusted_proxy_hops)
            is_admin = decoded_tail == "admin" or decoded_tail.startswith("admin/")
            is_write = req.method in ("PUT", "DELETE") and decoded_tail.startswith("kv/")
            if is_admin and not admin_limiter.allow(ip):
                return web.json_response({"error": "rate_limited"}, status=429)
            if is_write and not write_limiter.allow(ip):
                return web.json_response({"error": "rate_limited"}, status=429)

            if req.method == "PUT" and decoded_tail.startswith("kv/"):
                key = decoded_tail[3:]
                if len(key) > MAX_KEY_LEN:
                    return web.json_response({"error": "key_too_long"}, status=400)
                try:
                    parsed = json.loads(body_bytes or b"{}")
                except Exception:
                    return web.json_response({"error": "invalid_json"}, status=400)
                if "value" in parsed:
                    val_bytes = len(json.dumps(parsed["value"]).encode("utf-8"))
                    if val_bytes > MAX_VAL_BYTES:
                        return web.json_response({"error": "value_too_large"}, status=413)
                try:
                    async with req.app[CLIENT_KEY].get(
                        f"{nodes[nid]}/status",
                        timeout=aiohttp.ClientTimeout(total=1.0),
                    ) as sr:
                        if sr.status == 200:
                            st = await sr.json()
                            if st.get("keys", 0) >= max_keys and key not in st.get("kv", {}):
                                return web.json_response({"error": "key_limit_reached"}, status=429)
                except Exception:
                    pass

        target = f"{nodes[nid]}/{raw_tail}" if raw_tail else nodes[nid]
        if req.query_string:
            target = f"{target}?{req.query_string}"
        fwd_headers = _strip_hop_by_hop(req.headers)

        try:
            async with req.app[CLIENT_KEY].request(
                req.method, target, data=body_bytes if body_bytes else None,
                headers=fwd_headers, timeout=aiohttp.ClientTimeout(total=proxy_timeout),
            ) as upstream:
                resp_body = await upstream.read()
                resp_headers = _strip_hop_by_hop(upstream.headers)
                resp_headers.pop("Content-Length", None)
                resp_headers.pop("content-length", None)
                return web.Response(
                    status=upstream.status,
                    body=resp_body,
                    headers=resp_headers,
                )
        except asyncio.TimeoutError:
            return web.json_response({"error": "upstream_timeout"}, status=504)
        except Exception:
            return web.json_response({"error": "upstream_unavailable"}, status=502)

    max_size = MAX_REQUEST_BYTES if demo_mode else 1024 * 1024
    app = web.Application(middlewares=[security_headers], client_max_size=max_size)
    app.add_routes([
        web.get("/", dashboard),
        web.get("/healthz", healthz),
        web.get("/cluster", cluster_info),
        web.get("/cluster/status", cluster_status),
        web.post("/admin/heal-all", heal_all),
        web.route("*", "/{nid}/{tail:.*}", proxy),
        web.route("*", "/{nid}", proxy),
    ])
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


def main():
    port = int(os.environ.get("PORT", "8080"))
    raw_nodes = os.environ.get("NODE_URLS", "")
    if raw_nodes:
        nodes = dict(p.split("=", 1) for p in raw_nodes.split(",") if p)
    else:
        nodes = DEFAULT_NODES
    web.run_app(make_gateway_app(nodes=nodes), host="0.0.0.0", port=port, print=None)


if __name__ == "__main__":
    main()
