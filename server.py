"""HTTP server for the replication simulator (stdlib only).

Run:  python3 server.py [--port 8790]
Then open http://127.0.0.1:8790/

The server owns one simulator instance, advances its virtual clock from the wall
clock in a background ticker (so lag visibly shrinks between actions), and
exposes a small JSON API consumed by static/index.html.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from replica_sim import ReplicationSimulator, SimError

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(HERE, "static")

sim = ReplicationSimulator()
clock = {"running": True, "rate": 1.0, "last": time.monotonic()}


def _ticker() -> None:
    while True:
        time.sleep(0.05)
        if not clock["running"]:
            clock["last"] = time.monotonic()
            continue
        now = time.monotonic()
        elapsed_ms = (now - clock["last"]) * 1000.0 * clock["rate"]
        clock["last"] = now
        if elapsed_ms > 0:
            sim.tick(min(elapsed_ms, 120.0))


threading.Thread(target=_ticker, daemon=True).start()


def ok(data):
    return {"json": data, "status": HTTPStatus.OK}


def read_body(handler) -> dict:
    length = int(handler.headers.get("Content-Length") or 0)
    if not length:
        return {}
    raw = handler.rfile.read(length)
    try:
        return json.loads(raw) or {}
    except json.JSONDecodeError as exc:
        raise SimError(f"bad JSON body: {exc}") from exc


ROUTES = {}


def route(path: str):
    def deco(fn):
        ROUTES[path] = fn
        return fn
    return deco


@route("/api/state")
def api_state(body: dict, query: dict) -> dict:
    return sim.state()


@route("/api/write")
def api_write(body: dict, query: dict) -> dict:
    return sim.write(mode=str(body.get("mode") or "eventual"))


@route("/api/burst")
def api_burst(body: dict, query: dict) -> dict:
    return sim.burst(int(body.get("count") or 25))


@route("/api/read")
def api_read(body: dict, query: dict) -> dict:
    marker = body.get("marker")
    marker = None if marker in (None, "") else str(marker)
    budget = body.get("wait_budget_ms")
    budget = None if budget in (None, "") else float(budget)
    return sim.read(marker, wait_budget_ms=budget)


@route("/api/surge")
def api_surge(body: dict, query: dict) -> dict:
    """Fire N reads at a marker. Mixed load: stale-pct old-term, no-marker-pct bare."""
    marker = body.get("marker")
    marker = None if marker in (None, "") else str(marker)
    count = max(1, min(int(body.get("count") or 20), 200))
    stale_pct = max(0, min(int(body.get("stale_pct") or 0), 100))
    stale_marker = body.get("stale_marker") or None
    no_marker_pct = max(0, min(int(body.get("no_marker_pct") or 0), 100))
    results = []
    for i in range(count):
        if stale_marker and (i % 100) < stale_pct:
            results.append(sim.read(str(stale_marker), phase="surge", load=True))
        elif (i % 100) < no_marker_pct:
            results.append(sim.read(None, phase="surge", load=True))
        else:
            results.append(sim.read(marker, phase="surge", load=True))
    outcomes: dict[str, int] = {}
    reasons: dict[str, int] = {}
    for r in results:
        outcomes[r["outcome"]] = outcomes.get(r["outcome"], 0) + 1
        reasons[r["reason"]] = reasons.get(r["reason"], 0) + 1
    return {"count": count, "outcome": outcomes, "reasons": reasons}


@route("/api/fault")
def api_fault(body: dict, query: dict) -> dict:
    node_id = body.get("id")
    if not node_id:
        raise SimError("id is required")
    return sim.set_fault(str(node_id), str(body.get("fault") or ""),
                         body.get("amount"))


@route("/api/node")
def api_node(body: dict, query: dict) -> dict:
    node_id = body.get("id")
    if not node_id:
        raise SimError("id is required")
    latency = body.get("latency_ms")
    rate = body.get("rate")
    return sim.set_node_params(str(node_id),
                               None if latency in (None, "") else float(latency),
                               None if rate in (None, "") else float(rate))


@route("/api/config")
def api_config(body: dict, query: dict) -> dict:
    return sim.update_config(body)


@route("/api/failover")
def api_failover(body: dict, query: dict) -> dict:
    return sim.failover(target=body.get("target") or None)


@route("/api/rejoin")
def api_rejoin(body: dict, query: dict) -> dict:
    return sim.set_fault(str(body.get("id") or "p"), "rejoin")


@route("/api/clock")
def api_clock(body: dict, query: dict) -> dict:
    if "running" in body:
        clock["running"] = bool(body["running"])
        clock["last"] = time.monotonic()
    if "rate" in body:
        clock["rate"] = max(0.1, min(float(body["rate"]), 20.0))
    return {"running": clock["running"], "rate": clock["rate"]}


@route("/api/reset")
def api_reset(body: dict, query: dict) -> dict:
    return sim.reset()


@route("/api/scenario")
def api_scenario(body: dict, query: dict) -> dict:
    return sim.run_failover_storm(
        read_count=max(10, min(int(body.get("read_count") or 120), 300)),
        stale_pct=max(0, min(int(body.get("stale_pct") or 20), 100)),
        no_marker_pct=max(0, min(int(body.get("no_marker_pct") or 20), 100)),
    )


class Handler(BaseHTTPRequestHandler):
    server_version = "ReplicaSim/1.0"

    def log_message(self, fmt: str, *args) -> None:  # keep the console quiet
        pass

    def _query(self) -> dict:
        parsed = urlparse(self.path)
        query = {}
        if parsed.query:
            for pair in parsed.query.split("&"):
                if "=" in pair:
                    k, v = pair.split("=", 1)
                    query[k] = v
        return query

    def _send_json(self, status: int, payload) -> None:
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _send_file(self, rel: str) -> None:
        # only these names are served; no path traversal surface
        if rel not in ("index.html", "app.css", "app.js"):
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"no such file {rel}"})
            return
        path = os.path.join(STATIC_DIR, rel)
        if not os.path.isfile(path):
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"no such file {rel}"})
            return
        with open(path, "rb") as fh:
            data = fh.read()
        ctype = {"html": "text/html; charset=utf-8", "css": "text/css; charset=utf-8",
                 "js": "application/javascript; charset=utf-8"}.get(rel.rsplit(".", 1)[-1],
                                                                    "application/octet-stream")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            self._send_file("index.html")
            return
        if path.startswith("/static/"):
            self._send_file(path[len("/static/"):])
            return
        if path in ROUTES:
            try:
                payload = ROUTES[path]({}, self._query())
            except SimError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.OK, payload)
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"no route {path}"})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        fn = ROUTES.get(path)
        if fn is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"no route {path}"})
            return
        try:
            body = read_body(self)
            payload = fn(body, self._query())
        except SimError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return
        except (TypeError, ValueError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"{type(exc).__name__}: {exc}"})
            return
        self._send_json(HTTPStatus.OK, payload)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8790)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"replication simulator on http://{args.host}:{args.port}/")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
