"""DANA: an ephemeral emergency data space, provisioned on the fly (Hackathon Gaia-X España, reto 2).

  eunomia dana setup                      authority + every actor + backend + catalogs, timed
  eunomia dana join campo-1               a field node joins and publishes telemetry, timed
  eunomia dana events --consumer cecopi --from aemet --from sos112 --from ume --from voluntarios --from campo-1
                                          live push streams + map at http://127.0.0.1:1290/
  eunomia dana inject trapped_people '{"town":"Paiporta","lat":39.428,"lon":-0.418,"people":3,"priority":"P1"}'
  eunomia dana test --consumer ume --provider aemet
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from eunomia.ext import ComposeService, Extension, agent, exchange, http, log, settings

from . import catalog as C
from . import live, publish

HERE = Path(__file__).resolve().parent
BACKEND_PORT = int(os.environ.get("DANA_BACKEND_PORT", "1520"))
AUTHORITY = os.environ.get("DANA_AUTHORITY", "authority")

backend = ComposeService(
    "dana",
    HERE / "service" / "docker-compose.yaml",
    ports=(BACKEND_PORT,),
    label="DANA emergency backend (simulator)",
    start_hint="eunomia dana up",
)


def core(*args: str, check: bool = True) -> int:
    """Run a core eunomia command in this same environment."""
    log.info(f"$ eunomia {' '.join(args)}")
    rc = subprocess.call([sys.executable, "-m", "eunomia", *args], env=os.environ.copy())
    if check and rc != 0:
        raise log.fail(f"eunomia {' '.join(args)} failed ({rc})")
    return rc


def exists(name: str) -> bool:
    out = subprocess.run([sys.executable, "-m", "eunomia", "ls"], capture_output=True, text=True, env=os.environ.copy())
    return any(line.split()[:1] == [name] for line in out.stdout.splitlines())


def ensure_agent(name: str) -> None:
    if exists(name):
        log.ok(f"{name} ya existe")
    else:
        core("agent", "add", "--authority", AUTHORITY, name)


def setup(actors) -> int:
    t0 = time.time()
    backend.up()
    log.ok(f"backend DANA arriba ({time.time() - t0:.0f} s)")
    if not exists(AUTHORITY):
        core("authority", "add", AUTHORITY)
    for name in actors:
        ensure_agent(name)
        if C.ACTORS.get(name, True):  # the coordination centre only consumes
            publish.publish(agent(name))
        log.ok(f"[{time.time() - t0:5.0f} s] {name} operativo")
    log.step("=" * 60)
    log.ok(f"DATA SPACE DE EMERGENCIA OPERATIVO EN {time.time() - t0:.0f} s  ({len(actors)} actores)")
    log.step("=" * 60)
    return 0


def join(name: str, feeds) -> int:
    """A contingency node: wallet, credentials, catalog, ready to stream."""
    t0 = time.time()
    ensure_agent(name)
    publish.publish(agent(name), feeds or [C.FIELD_FEED])
    log.step("=" * 60)
    log.ok(f"NODO {name} UNIDO Y PUBLICANDO EN {time.time() - t0:.0f} s")
    log.step("=" * 60)
    return 0


def inject(feed: str, body: str) -> int:
    ev = json.loads(body or "{}")
    ev["type"] = feed
    r = http.request("POST", f"http://{settings.local_host()}:{BACKEND_PORT}/incidents", ev)
    log.info(r.text)
    return 0 if r.ok else 1


def scenario(reset: bool) -> int:
    url = f"http://{settings.local_host()}:{BACKEND_PORT}/scenario"
    r = http.request("POST", url + "/reset", {}) if reset else http.request("GET", url)
    if not r.ok:
        log.info(r.text)
        return 1
    s = r.json()
    log.ok(f"{'REINICIADO · ' if reset else ''}fase: {s['phase']} ({s['elapsed_s']}/{s['duration_s']:.0f} s)")
    for town, lvl in s["levels"].items():
        log.info(f"  {town:<11} {lvl:4.2f} m  {'█' * int(lvl * 5)}")
    for road, st in s["roads"].items():
        log.info(f"  {road:<7} {st}")
    log.info(f"  incidencias: {', '.join(f'{i} ({st})' for i, st in s.get('incidents', {}).items()) or '-'}")
    log.info(f"  112: {s.get('trapped')}")
    log.info(f"  equipos: {', '.join(f'{t} {st}' for t, st in s.get('teams', {}).items())}")
    return 0


def instances() -> dict:
    """`eunomia ls` -> {port: (name, state)}."""
    out = subprocess.run([sys.executable, "-m", "eunomia", "ls"], capture_output=True, text=True, env=os.environ.copy())
    rows = {}
    for line in out.stdout.splitlines()[1:]:
        cols = line.split()
        url = next((c for c in cols if c.startswith("http") and not c.endswith("/admin")), "")
        if url.rsplit(":", 1)[-1].isdigit():
            rows[url.rsplit(":", 1)[-1]] = (cols[0], " ".join(cols[cols.index(url) + 2:]) or "?")
    return rows


def nodes_once() -> int:
    """Per provider agent: is its container up, and are the backend's pushes through it arriving?"""
    r = http.request("GET", f"http://{settings.local_host()}:{BACKEND_PORT}/subscriptions")
    if not r.ok:
        raise log.fail(f"El backend DANA no responde (HTTP {r.status}). ¿eunomia dana up?")
    inst = instances()
    by_port = {}
    for s in r.json():
        port = s["url"].split("://", 1)[-1].split("/", 1)[0].rsplit(":", 1)[-1]
        by_port.setdefault(port, []).append(s)
    log.info(f"{'NODO':<12} {'CONTENEDOR':<20} {'FEED':<28} {'ENTREGA':<26} {'OK':>6} {'FALLOS':>6}")
    for port, subs in sorted(by_port.items(), key=lambda kv: inst.get(kv[0], (kv[0],))[0]):
        name, state = inst.get(port, (f":{port}", "?"))
        for s in subs:
            feed = s["feed"] + (f"@{s['node']}" if s["node"] else "")
            if s["healthy"] and s["ok"]:
                status = f"OK (hace {s['last_ok_s_ago']} s)"
            elif s["healthy"]:
                status = "sin eventos aún"
            else:
                status = f"CAÍDO x{s['failing_streak']} ({s['last_error_s_ago']} s)"
            line = f"{name:<12} {state[:20]:<20} {feed:<28} {status:<26} {s['ok']:>6} {s['failed']:>6}"
            (log.info if s["healthy"] else log.warn)(line)
    return 0


def nodes(watch: bool) -> int:
    if not watch:
        return nodes_once()
    try:
        while True:
            os.system("cls" if os.name == "nt" else "clear")
            log.info(time.strftime("%H:%M:%S") + "  (Ctrl+C para salir)")
            nodes_once()
            time.sleep(2)
    except KeyboardInterrupt:
        return 0


class Dana(Extension):
    name = "dana"
    help = "DANA: data space de emergencia efímero (reto 2)"

    def commands(self, parser: argparse.ArgumentParser, actions) -> None:
        p = actions.add_parser("up", help="arranca el backend simulador")
        p.set_defaults(run=lambda a: backend.up() or 0)

        p = actions.add_parser("down", help="elimina el backend simulador")
        p.set_defaults(run=lambda a: backend.down() or 0)

        p = actions.add_parser("setup", help="autoridad + actores + backend + catálogos, cronometrado")
        p.add_argument("actors", nargs="*", default=list(C.ACTORS), help=f"default: {' '.join(C.ACTORS)}")
        p.set_defaults(run=lambda a: setup(a.actors))

        p = actions.add_parser("publish", help="publica los feeds de un actor (o los que digas)")
        p.add_argument("agent")
        p.add_argument("feeds", nargs="*", help=f"de: {', '.join(C.FEEDS)}")
        p.add_argument("--force", action="store_true")
        p.set_defaults(run=lambda a: publish.publish(agent(a.agent), a.feeds, a.force))

        p = actions.add_parser("join", help="un nodo de contingencia se une en caliente y publica")
        p.add_argument("name")
        p.add_argument("feeds", nargs="*", help=f"default: {C.FIELD_FEED}")
        p.set_defaults(run=lambda a: join(a.name, a.feeds))

        # Named `events` so the Docker launcher publishes the sink port.
        p = actions.add_parser("events", help="abre flujos push de varios actores y los muestra en un mapa en vivo")
        p.add_argument("--consumer", required=True, metavar="AGENT")
        p.add_argument("--from", dest="sources", action="append", required=True, metavar="AGENT[:feed]",
                       help="repetible: --from aemet --from sos112:trapped_people")
        p.add_argument("-n", "--count", type=int)
        p.add_argument("-q", "--quiet", action="store_true")
        p.set_defaults(run=lambda a: live.events(a.consumer, a.sources, a.count, a.quiet))

        p = actions.add_parser("inject", help="inyecta un incidente a mano (aparece en vivo)")
        p.add_argument("feed", choices=list(C.FEEDS))
        p.add_argument("json", nargs="?", default="{}")
        p.set_defaults(run=lambda a: inject(a.feed, a.json))

        p = actions.add_parser("scenario", help="fase de la riada simulada, niveles y carreteras")
        p.add_argument("--reset", action="store_true", help="vuelve a empezar la riada desde la calma")
        p.set_defaults(run=lambda a: scenario(a.reset))

        p = actions.add_parser("nodes", help="estado de cada nodo: contenedor y entrega de sus flujos push")
        p.add_argument("-w", "--watch", action="store_true", help="refresca cada 2 s")
        p.set_defaults(run=lambda a: nodes(a.watch))

    def services(self):
        return [backend]

    def test_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--feed", default=None, help="fragmento del título del dataset")

    def test(self, consumer, provider, args) -> int:
        s = exchange.Session(consumer, provider, empty_hint=f"eunomia dana publish {provider.name}")
        datasets = s.discover()
        dataset = exchange.pick_dataset(datasets, args.feed or "DANA", is_default=True)
        agreement = s.negotiate(exchange.offer(dataset["hasPolicy"][0], dataset["@id"]))

        log.step("Pull")
        pids = s.request_transfer(agreement, "HTTP_PULL")
        url = exchange.dataplane_url(s.start(pids), provider)
        r = http.request("GET", url)
        log.info(r.text[:600])
        if not r.ok:
            raise log.fail(f"El dataplane respondió HTTP {r.status}")
        s.complete(pids)

        log.step("Push")
        with exchange.EventSink(exchange.sink_port()) as sink:
            push = s.request_transfer(agreement, "HTTP_PUSH", sink.data_address)
            s.start(push)
            ev = sink.wait(timeout=float(os.environ.get("EUNOMIA_PUSH_TIMEOUT", "30")))
            s.complete(push)
        if ev is None:
            raise log.fail(f"No llegó ningún evento. Mira: eunomia logs dana / {provider.name} / {consumer.name}")
        log.ok(f"evento: {json.dumps(ev, ensure_ascii=False)[:300]}")
        log.ok("DANA TEST PASSED")
        return 0


extension = Dana()
