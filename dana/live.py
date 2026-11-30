"""`eunomia dana events`: negotiate push transfers from several actors and show them live.

One HTTP server on EUNOMIA_SINK_PORT (default 1290) does two things:
  POST /events   where the consumer agent pushes every event
  GET  /         a live map (Leaflet) fed by Server-Sent Events at /stream
"""

import json
import os
import queue
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from eunomia.ext import agent, exchange, http, log, settings

from . import catalog as C

HTML = (Path(__file__).resolve().parent / "map.html").read_text(encoding="utf-8")
BACKEND = f"http://{settings.local_host()}:{os.environ.get('DANA_BACKEND_PORT', '1520')}"


class Hub:
    def __init__(self):
        self.clients = []
        self.lock = threading.Lock()
        self.count = 0
        self.history = []

    def publish(self, event):
        with self.lock:
            self.count += 1
            self.history = (self.history + [event])[-300:]
            clients = list(self.clients)
        for q in clients:
            q.put(event)

    def subscribe(self):
        q = queue.Queue()
        with self.lock:
            self.clients.append(q)
            backlog = list(self.history)
        for e in backlog:
            q.put(e)
        return q

    def reset(self):
        with self.lock:
            self.history = []
        self.publish({"type": "_reset"})

    def unsubscribe(self, q):
        with self.lock:
            if q in self.clients:
                self.clients.remove(q)


def serve(port, hub, quiet):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            cmd = self.path.strip("/").split("?")[0]
            if cmd in ("reset", "pause", "resume", "speed"):  # the map's controls, passed to the simulator
                try:
                    body = json.loads(raw or b"{}")
                except ValueError:
                    body = {}
                r = http.request("POST", f"{BACKEND}/scenario/{cmd}", body)
                if r.ok:
                    if cmd == "reset":
                        hub.reset()
                    hub.publish({"type": "_control", **r.json()})  # every open map shows the same state
                    log.ok(f"simulación: {cmd} {body.get('x', '')}".rstrip())
                self.send_response(200 if r.ok else 502)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(r.body)
                return
            try:
                ev = json.loads(raw)
            except ValueError:
                ev = {"raw": raw.decode("utf-8", "replace")}
            # Some agents wrap the payload; unwrap the common envelopes.
            if isinstance(ev, dict) and "type" not in ev:
                for k in ("data", "payload", "body", "event"):
                    if isinstance(ev.get(k), dict):
                        ev = ev[k]
                        break
            ev["_received"] = time.time()
            hub.publish(ev)
            if ev.get("notice"):
                log.ok(f"  ⚑ T+{ev.get('t', '?')}s {ev['notice']}")
            elif not quiet:
                log.info(f"  ← {summary(ev)}")
            self.send_response(200)
            self.end_headers()

        def do_GET(self):  # noqa: N802
            if self.path.startswith("/stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                q = hub.subscribe()
                try:
                    while True:
                        try:
                            ev = q.get(timeout=15)
                            self.wfile.write(f"data: {json.dumps(ev, ensure_ascii=False)}\n\n".encode())
                        except queue.Empty:
                            self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    hub.unsubscribe(q)
                return
            raw = HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def summary(ev):
    t = ev.get("type", "?")
    if t == "water_level":
        return f"[AEMET] {ev.get('sensor')} {ev.get('town')}: {ev.get('value')} m ({ev.get('alert')})"
    inc = f" [{ev['incident']}]" if ev.get("incident") else ""
    if t == "road_status":
        return f"[UME] {ev.get('road')}: {ev.get('previous', '?')} -> {ev.get('status')} ({ev.get('reason')}){inc}"
    if t == "trapped_people":
        return (f"[112] {ev.get('id')} {ev.get('priority')} {ev.get('people')} pers. en {ev.get('town')} "
                f"({ev.get('situation')}): {ev.get('status', 'activo')}{' por ' + ev['team'] if ev.get('team') else ''}{inc}")
    if t == "supply_needs":
        return f"[VOL] {ev.get('quantity')} x {ev.get('item')} en {ev.get('town')}: {ev.get('status', 'abierta')}{inc}"
    if t == "rescue_teams":
        return f"[UME] {ev.get('id')} {ev.get('status')}{' -> ' + ev['target'] if ev.get('target') else ''}{inc}"
    if t == "field_telemetry":
        return f"[CAMPO] {ev.get('node')} {ev.get('town')}: {ev.get('water_cm')} cm, {ev.get('link')}"
    return json.dumps(ev, ensure_ascii=False)[:160]


def parse_sources(sources):
    """'aemet' or 'aemet:water_level' -> (provider, feed title fragment or None)."""
    out = []
    for s in sources:
        provider, _, feed = s.partition(":")
        out.append((provider, C.FEEDS[feed]["title"] if feed in C.FEEDS else (feed or None)))
    return out


def start_push(consumer, provider_name, wanted, data_address):
    provider = agent(provider_name)
    s = exchange.Session(consumer, provider, empty_hint=f"eunomia dana publish {provider_name}")
    datasets = s.discover()
    chosen = [d for d in datasets if d.get("hasPolicy") and "HTTP_PUSH" in exchange.formats(d)
              and (wanted is None or wanted.casefold() in (d.get("title") or "").casefold())]
    if not chosen:
        raise log.fail(f"{provider_name} no ofrece ningún dataset push que encaje con {wanted!r}")
    started = []
    for d in chosen:
        agreement = s.negotiate(exchange.offer(d["hasPolicy"][0], d["@id"]))
        pids = s.request_transfer(agreement, "HTTP_PUSH", data_address)
        s.start(pids)
        log.ok(f"  streaming '{d.get('title')}' de {provider_name}")
        started.append((s, pids))
    return started


def events(consumer_name, sources, count=None, quiet=False):
    consumer = agent(consumer_name)
    port = exchange.sink_port()
    hub = Hub()
    server = serve(port, hub, quiet)
    data_address = {"endpointType": "HTTP", "endpoint": f"http://host.docker.internal:{port}/events",
                    "endpointProperties": []}
    log.ok(f"Mapa en vivo: http://127.0.0.1:{port}/   (eventos entran por :{port}/events)")

    t0 = time.time()
    transfers = []
    try:
        for provider_name, wanted in parse_sources(sources):
            transfers += start_push(consumer, provider_name, wanted, data_address)
        log.ok(f"{len(transfers)} flujo(s) en tiempo real abiertos en {time.time() - t0:.1f} s. Ctrl+C para cerrar.")
        while count is None or hub.count < count:
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        for s, pids in transfers:
            try:
                s.complete(pids)
            except Exception as e:  # noqa: BLE001 the provider may be down in a chaos test
                log.info(f"  no se pudo completar {pids.get('consumerPid')}: {e}")
        server.shutdown()
    log.ok(f"{hub.count} eventos recibidos")
    return 0
