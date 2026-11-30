"""DANA emergency backend: a scenario controller that simulates one flood in l'Horta Sud (Valencia).

Stdlib only. Every actor's agent reaches it as a connector backend:

  GET  /health
  GET  /scenario                       phase, clock, levels, roads, incidents and teams
  POST /scenario/reset                 start the flood again from calm
  GET  /<feed>                         current snapshot (HTTP_PULL)
  POST /subscriptions/subscribe        {"url": ..., "event_type": <feed>} -> {"subscription": {"data": {"ID": ...}}}
  POST /subscriptions/unsubscribe/<id>
  GET  /subscriptions                  every subscription and whether its pushes are arriving
  POST /incidents                      a field report (any feed) injected by hand, pushed to subscribers

Nothing is drawn at random independently: one flood wave hits Paiporta and Catarroja first and spreads
through l'Horta Sud and then inland, and every feed derives from the state of the emergency:

  Fase 1  water rises            water_level     yellow -> orange -> red alert, with trend
  Fase 2  roads flooded          road_status     abierta -> paso restringido -> cortada (kept until it changes)
  Fase 3  people trapped         trapped_people  only where the water is; worse the higher it is
  Fase 4  supplies needed        supply_needs    pumps for cut roads, blankets/water for the evacuated...
  Fase 5  rescue deployed        rescue_teams    UME is activated; teams are assigned to 112 reports, P1 first
  Fase 6  descent and recovery   roads "solo emergencias" -> abierta; cleanup needs; incidents close

Every town that floods opens an incident (INC-001-PAIP...). Every event carries the `incident` it belongs
to, and related events point at each other (`target`, `team`, `related`), so one emergency can be followed
from the first sensor reading to the last rescue.

The clock only runs while someone is subscribed, so the flood starts when the demo starts.
DURATION (s) is the length of the whole episode; TICK (s) is the step.
"""

import json
import os
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "8080"))
TICK = float(os.environ.get("TICK", "1"))
DURATION = float(os.environ.get("DURATION", "360"))

# town: (lat, lon, arrival of the wave in [0,1] of the episode, peak level in m).
# Arrivals are spread out so the flood is seen moving from town to town.
TOWNS = {
    "Paiporta":   (39.4280, -0.4180, 0.02, 3.8),
    "Catarroja":  (39.4030, -0.4040, 0.08, 3.0),
    "Picanya":    (39.4340, -0.4350, 0.14, 3.0),
    "Massanassa": (39.4110, -0.3990, 0.19, 2.9),
    "Benetússer": (39.4230, -0.3960, 0.23, 2.6),
    "Alfafar":    (39.4220, -0.3900, 0.27, 2.4),
    "Sedaví":     (39.4260, -0.3840, 0.30, 2.0),
    "Aldaia":     (39.4640, -0.4610, 0.33, 2.2),
    "Chiva":      (39.4700, -0.7170, 0.36, 2.5),
    "Utiel":      (39.5670, -1.2050, 0.39, 2.7),
}
CODE = {t: t[:4].upper() for t in TOWNS}
BASE = 0.3       # normal level in the ravines (m)
RESIDUAL = 0.07  # mud left once the wave passes, as a fraction of the peak
RISE, PLATEAU, FALL = 0.28, 0.06, 0.27
PHASE_GAP = 10   # ticks between one phase and the next, so the chain can be followed

# Level (m) at the worst town at which each road goes under: the low roads by the ravine go first,
# the A-7 viaduct last. Below it, a road under red alert is only restricted.
ROAD_CUT = {"CV-36": 2.5, "CV-403": 2.5, "V-31": 2.6, "A-3": 2.5, "CV-33": 2.8, "CV-400": 3.0, "A-7": 3.4}

# road: (approximate path, towns it crosses)
ROADS = {
    "V-31":   ([(39.455, -0.372), (39.427, -0.381), (39.410, -0.388), (39.385, -0.395)],
               ["Sedaví", "Alfafar", "Benetússer", "Massanassa"]),
    "CV-33":  ([(39.427, -0.470), (39.430, -0.440), (39.425, -0.420), (39.410, -0.406), (39.395, -0.398)],
               ["Paiporta", "Picanya", "Catarroja"]),
    "CV-400": ([(39.447, -0.389), (39.423, -0.395), (39.411, -0.400), (39.399, -0.405)],
               ["Benetússer", "Massanassa", "Catarroja", "Paiporta"]),
    "A-3":    ([(39.466, -0.455), (39.470, -0.560), (39.470, -0.717), (39.505, -0.950), (39.567, -1.205)],
               ["Chiva", "Utiel", "Aldaia"]),
    "A-7":    ([(39.472, -0.475), (39.443, -0.462), (39.415, -0.442), (39.390, -0.430)],
               ["Picanya", "Paiporta", "Catarroja"]),
    "CV-36":  ([(39.458, -0.400), (39.441, -0.423), (39.433, -0.440), (39.420, -0.470)],
               ["Picanya", "Paiporta"]),
    "CV-403": ([(39.465, -0.462), (39.450, -0.450), (39.434, -0.437)], ["Aldaia", "Picanya"]),
}

# team: (unit, can it reach places whose roads are cut?)
TEAMS = {
    "UME-BIEM-III-1": ("UME", True),       # amphibious vehicles
    "UME-BIEM-III-2": ("UME", True),
    "UME-HELI-1":     ("UME (helicóptero)", True),
    "BOMBEROS-CPV-1": ("Bomberos Diputación", False),
    "BOMBEROS-CPV-2": ("Bomberos Diputación", False),
    "CRUZROJA-1":     ("Cruz Roja", False),
}
TEAM_BASE = (39.4700, -0.3780)  # PMA (puesto de mando avanzado) in València

NEEDS_RESCUED = ["mantas", "agua potable", "comida", "ropa seca"]
NEEDS_CLEANUP = ["palas y botas", "agua potable", "comida", "medicamentos", "contenedores de escombros"]
# Field nodes are agents (campo-1, campo-2...). Each one subscribes to `field_telemetry@<agent>` and only
# gets its own readings, so when one node's agent goes down only its telemetry stops. A node exists in the
# field from its first subscription: campo-2 appears on the map when it joins, not before.
FIELD_TOWNS = {"campo-1": "Paiporta", "campo-2": "Catarroja", "campo-3": "Massanassa"}
# campo-1 may have been published before node routing existed, subscribing to plain `field_telemetry`.
LEGACY_FIELD_NODE = os.environ.get("DANA_LEGACY_FIELD_NODE", "campo-1")

ALERTS = [("rojo", 2.5), ("naranja", 1.5), ("amarillo", 0.8), ("verde", -1)]
HYST = 0.15  # an alert only goes down once the level is this far under its threshold

PHASES = {
    1: "Fase 1 · Aumento del nivel del agua",
    2: "Fase 2 · Carreteras inundadas",
    3: "Fase 3 · Personas atrapadas",
    4: "Fase 4 · Necesidad de suministros",
    5: "Fase 5 · Despliegue de rescate",
    6: "Fase 6 · Descenso y recuperación",
}
PRIORITY = {"P1": 0, "P2": 1, "P3": 2}


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def jitter(lat, lon, r=0.004):
    return round(lat + random.uniform(-r, r), 5), round(lon + random.uniform(-r, r), 5)


def smooth(x):
    x = max(0.0, min(1.0, x))
    return x * x * (3 - 2 * x)


def wave(x):
    """Shape of the flood at a town, x = episode time minus arrival. 0 -> 1 -> RESIDUAL."""
    if x <= 0:
        return 0.0
    if x < RISE:
        return x / RISE  # steady rise: the alerts come one after another, evenly spaced
    if x < RISE + PLATEAU:
        return 1.0
    return 1.0 - (1.0 - RESIDUAL) * smooth((x - RISE - PLATEAU) / FALL)


def alert_for(level, current):
    """Alert with hysteresis: up as soon as the threshold is crossed, down only well below it."""
    order = [a for a, _ in ALERTS]
    raw = next(a for a, th in ALERTS if level > th)
    if order.index(raw) <= order.index(current):
        return raw
    th = dict(ALERTS)[current]
    return raw if level < th - HYST else current


def public(rec):
    return {k: v for k, v in rec.items() if not k.startswith("_")}


class World:
    """The state of the emergency. It persists between ticks; every event is a change of that state."""

    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        self.elapsed = 0.0
        self.ticks = 0
        self.milestone = 1
        self.milestone_at = 0
        self.sensors = {}
        for i, (town, (lat, lon, _, _)) in enumerate(TOWNS.items()):
            sid = f"RAMBLA-{CODE[town]}-{i}"
            slat, slon = jitter(lat, lon)
            self.sensors[sid] = {"town": town, "lat": slat, "lon": slon, "level": BASE, "prev": BASE,
                                 "sent": BASE, "alert": "verde", "peak": BASE}
        self.roads = {r: {"status": "abierta", "since": 0, "near": towns[0], "reason": "sin incidencias",
                          "incident": None} for r, (_, towns) in ROADS.items()}
        self.incidents = {}   # town -> {"id", "status", "opened", ...}
        self.trapped = {}     # id -> 112 report
        self.needs = {}       # id -> need
        self.teams = {name: {"id": name, "unit": unit, "status": "en base", "lat": TEAM_BASE[0],
                             "lon": TEAM_BASE[1], "target": None, "incident": None, "_until": 0}
                      for name, (unit, _) in TEAMS.items()}
        self.ume_active = False
        self.field = {}
        self.battery = {}
        self.out = []

    # --- state ---------------------------------------------------------------------------------

    @property
    def s(self):
        return min(1.0, self.elapsed / DURATION)

    def phase(self):
        return PHASES[self.milestone]

    def sensor_of(self, town):
        return next(v for v in self.sensors.values() if v["town"] == town)

    def level(self, town):
        return self.sensor_of(town)["level"]

    def peak(self, town):
        return self.sensor_of(town)["peak"]

    def trend(self, town):
        v = self.sensor_of(town)
        d = v.get("target", BASE) - v.get("ptarget", BASE)  # the curve, not the sensor noise
        return "subiendo" if d > 0.003 else "bajando" if d < -0.003 else "estable"

    def incident(self, town):
        inc = self.incidents.get(town)
        return inc["id"] if inc else None

    def cut_roads(self, town):
        return [r for r, (_, ts) in ROADS.items() if town in ts and self.roads[r]["status"] == "cortada"]

    def emit(self, ev, notice=None):
        """Every event says the phase and the second of the episode; key ones carry a human notice."""
        ev.setdefault("ts", now())
        ev.update(phase=self.phase(), phase_n=self.milestone, t=round(self.elapsed))
        if notice:
            ev["notice"] = notice
        self.out.append(public(ev))

    def advance(self):
        self.elapsed += TICK
        self.ticks += 1
        for v in self.sensors.values():
            _, _, arrival, peak = TOWNS[v["town"]]
            target = BASE + (peak - BASE) * wave(self.s - arrival)
            v["prev"], v["ptarget"], v["target"] = v["level"], v.get("target", BASE), target
            v["level"] = max(0.1, target + random.uniform(-0.03, 0.03))
            v["peak"] = max(v["peak"], v["level"])
            v["alert"] = alert_for(v["level"], v["alert"])

    def reach(self, n, label):
        """Phases only go forward, in order, each after the one before."""
        if self.milestone == n - 1 and self.ticks - self.milestone_at >= PHASE_GAP:
            self.milestone, self.milestone_at = n, self.ticks
            print(f"[{self.elapsed:5.0f}s] {label}", flush=True)

    # --- Fase 1: water and incidents --------------------------------------------------------

    def water_level(self):
        notices = {}
        order = [a for a, _ in reversed(ALERTS)]
        for town in TOWNS:
            v, inc = self.sensor_of(town), self.incidents.get(town)
            lvl = v["level"]
            if order.index(v["alert"]) > order.index(v.get("_said", "verde")):  # the alert went up: say it
                msg = f"AEMET eleva a {v['alert'].upper()} el aviso en {town} ({lvl:.1f} m)"
                if v["alert"] == "rojo":
                    msg += " · ES-Alert enviado a los móviles de la zona"
                notices[town] = msg
            v["_said"] = v["alert"]
            if not v.get("_rising") and v["alert"] == "verde" and lvl >= 0.5 and self.trend(town) == "subiendo":
                v["_rising"] = True  # the pre-alert: the sensor sees the water coming before any threshold
                notices[town] = f"AEMET: el nivel empieza a subir en {town} ({lvl:.1f} m) · vigilancia"
            if not inc and lvl >= 1.2:
                n = len(self.incidents) + 1
                self.incidents[town] = {"id": f"INC-{n:03d}-{CODE[town]}", "town": town, "status": "activa",
                                        "opened": now()}
                notices[town] = notices.get(town) or f"Incidencia INC-{n:03d}-{CODE[town]} abierta en {town}"
            elif inc and inc["status"] == "activa" and lvl < 1.5 and self.trend(town) == "bajando" \
                    and not any(r["status"] != "rescatado" for r in self.trapped.values() if r["town"] == town):
                inc["status"] = "controlada"
                notices[town] = f"{inc['id']} controlada: el agua baja en {town}"
            elif inc and inc["status"] == "controlada" and lvl < 1.0:
                inc["status"], inc["closed"] = "cerrada", now()
                notices[town] = f"{inc['id']} cerrada"
        # Every town reports each tick while its water moves; calm towns only now and then.
        moving = {t for t in TOWNS if self.trend(t) != "estable"} | set(notices)
        if not moving or random.random() < 0.3:
            moving.add(max(self.sensors.values(), key=lambda v: abs(v["level"] - v["sent"]))["town"])
        for town in moving:
            v = self.sensor_of(town)
            v["sent"] = v["level"]
            sid = next(k for k, x in self.sensors.items() if x is v)
            inc = self.incidents.get(town)
            self.emit({"type": "water_level", "sensor": sid, "town": town, "lat": v["lat"], "lon": v["lon"],
                       "value": round(v["level"], 2), "unit": "m", "alert": v["alert"], "trend": self.trend(town),
                       "incident": inc and inc["id"], "incident_status": inc and inc["status"],
                       "source": "AEMET/CHJ (simulado)"}, notices.get(town))

    # --- Fase 2: roads ------------------------------------------------------------------------

    def road_status(self):
        """A road follows the alert of the worst town it crosses, and is cut only at its own height."""
        rank = {a: i for i, (a, _) in enumerate(reversed(ALERTS))}  # verde 0 .. rojo 3
        for road, (path, towns) in ROADS.items():
            lat, lon = path[len(path) // 2]
            st = self.roads[road]
            worst = max(towns, key=lambda t: (rank[self.sensor_of(t)["alert"]], self.level(t)))
            lvl, alert = self.level(worst), self.sensor_of(worst)["alert"]
            cut_at = ROAD_CUT[road]
            cur = st["status"]
            if cur in ("cortada", "solo emergencias"):
                # Once cut, it stays cut until the water is well under its height; then emergencies only,
                # and it does not reopen to the public until the zone is back to yellow and has been cleaned.
                if cur == "cortada":
                    new = "cortada" if lvl >= cut_at - 0.4 else "solo emergencias"
                elif lvl >= cut_at and alert == "rojo":
                    new = "cortada"
                elif rank[alert] <= 1 and self.ticks - st["since"] >= 8:
                    new = "precaución" if alert == "amarillo" else "abierta"
                else:
                    new = cur
            elif alert == "rojo" and lvl >= cut_at:
                new = "cortada"
            else:
                new = {"rojo": "paso restringido", "naranja": "paso restringido",
                       "amarillo": "precaución", "verde": "abierta"}[alert]
            if new == cur:
                continue
            reason = {
                "precaución": f"aviso amarillo en {worst}: agua en cunetas ({lvl:.1f} m)",
                "paso restringido": f"aviso {alert} en {worst}: agua en calzada ({lvl:.1f} m), un carril",
                "cortada": f"aviso rojo en {worst}: {lvl:.1f} m, la calzada queda bajo el agua (cota {cut_at} m)",
                "solo emergencias": f"el agua baja en {worst} ({lvl:.1f} m); lodo y vehículos arrastrados",
                "abierta": f"aviso desactivado en {worst}" + (", calzada limpia" if cur == "solo emergencias" else ""),
            }[new]
            st.update(status=new, since=self.ticks, near=worst, reason=reason,
                      incident=self.incident(worst) or st["incident"])
            self.emit({"type": "road_status", "road": road, "near": worst, "lat": lat, "lon": lon,
                       "path": path, "status": new, "previous": cur, "reason": reason, "incident": st["incident"],
                       "source": "DGT/Guardia Civil (simulado)"},
                      {"cortada": f"CORTE TOTAL de la {road}: {reason}",
                       "paso restringido": f"Paso restringido en la {road} ({worst})" if cur != "cortada" else None,
                       "solo emergencias": f"{road}: solo vehículos de emergencia",
                       "abierta": f"{road} reabierta al tráfico" if cur == "solo emergencias" else None}.get(new))
            if new == "cortada":  # the cut floods homes and garages next to it (one open request per town)
                self.need(worst, "bombas de achique", random.randint(4, 12), "emergencia",
                          "Protección Civil local", related=road, why=f"corte de la {road}")

    # --- Fase 3: 112 reports --------------------------------------------------------------------

    def trapped_people(self):
        for town in TOWNS:
            lvl = self.level(town)
            if lvl < 2.0 or not self.incident(town):
                continue
            p = 0.035 * (lvl - 1.4) * (0.4 if self.trend(town) == "bajando" else 1.0)
            if random.random() > p:
                continue
            if lvl > 3.0:
                situation, prio = "refugiados en la azotea", "P1"
            elif lvl > 2.2:
                situation, prio = random.choice(["planta baja inundada", "persona mayor sin movilidad"]), "P1"
            else:
                situation = random.choice(["vehículo atrapado", "garaje", "bajo comercial inundado"])
                prio = "P2" if lvl > 2.0 else "P3"
            self.report_trapped({"town": town, "people": random.randint(1, 3 if prio == "P3" else 6),
                                 "priority": prio, "situation": situation, "water_m": round(lvl, 1)})

    def report_trapped(self, rep):
        town = rep.get("town") if rep.get("town") in TOWNS else "Paiporta"
        lat, lon = jitter(*TOWNS[town][:2])
        cut = self.cut_roads(town)
        rep = {"type": "trapped_people", "id": f"112-{uuid.uuid4().hex[:6]}", "lat": lat, "lon": lon,
               "people": 1, "priority": "P2", "situation": "sin datos", "source": "112 CV (simulado)",
               **rep, "town": town, "incident": self.incident(town), "status": "activo", "team": None,
               "access": f"solo UME (cortada {', '.join(cut)})" if cut else "por carretera",
               "_cut": bool(cut), "_at": self.ticks, "ts": rep.get("ts") or now()}
        self.trapped[rep["id"]] = rep
        if len(self.trapped) > 100:
            self.trapped.pop(next(iter(self.trapped)))
        self.emit(dict(rep), f"112 recibe aviso {rep['priority']}: {rep['people']} persona(s), "
                             f"{rep['situation']} en {town}")
        return public(rep)

    # --- Fase 4: supplies ---------------------------------------------------------------------

    def need(self, town, item, qty, stage, by, related=None, why=None):
        if any(n["town"] == town and n["item"] == item and n["status"] == "abierta" for n in self.needs.values()):
            return
        lat, lon = jitter(*TOWNS[town][:2])
        nid = f"NEED-{uuid.uuid4().hex[:6]}"
        self.needs[nid] = {"type": "supply_needs", "id": nid, "town": town, "lat": lat, "lon": lon,
                           "item": item, "quantity": qty, "stage": stage, "reported_by": by,
                           "status": "abierta", "incident": self.incident(town), "related": related,
                           "reason": why, "source": "Plataforma voluntariado (simulado)",
                           "_until": self.ticks + random.randint(12, 30)}
        if len(self.needs) > 100:
            self.needs.pop(next(iter(self.needs)))
        self.emit(dict(self.needs[nid]), f"{by} pide {qty} × {item} en {town}" + (f" ({why})" if why else ""))

    def supply_needs(self):
        for n in self.needs.values():
            if n["status"] == "abierta" and self.ticks >= n["_until"]:
                n.update(status="cubierta", covered_by=random.choice(["voluntarios", "ONG", "Cruz Roja"]), ts=now())
                self.emit(dict(n))
        # Recovery: towns where the water has gone down need to clean up.
        if self.milestone >= 5 and random.random() < 0.2:
            dry = [t for t in TOWNS if self.peak(t) >= 1.5 and self.level(t) < 1.2]
            if dry:
                town = random.choice(dry)
                self.need(town, random.choice(NEEDS_CLEANUP), int(random.randint(20, 60) * self.peak(town)),
                          "limpieza", random.choice(["voluntarios", "ONG", "ayuntamiento"]),
                          why="el agua se ha retirado")

    # --- Fase 5: rescue teams ------------------------------------------------------------------

    def rescue_teams(self):
        active = [r for r in self.trapped.values() if r["status"] != "rescatado"]
        if not self.ume_active:
            if self.milestone == 4 and self.ticks - self.milestone_at >= PHASE_GAP and active:
                self.ume_active = True
                for i, t in enumerate(self.teams.values()):
                    t.update(status="disponible", ts=now())
                    self.emit({"type": "rescue_teams", **t, "reason": "activación de la UME por la Generalitat",
                               "source": "UME/CECOPI (simulado)"},
                              None if i else f"La Generalitat activa la UME: {len(self.teams)} equipos movilizados")
            return
        for t in self.teams.values():
            rep = self.trapped.get(t["target"])
            if t["status"] == "desplegado" and self.ticks >= t["_until"]:
                t.update(status="en intervención", _until=self.ticks + random.randint(3, 6), ts=now())
                self.emit({"type": "rescue_teams", **t, "source": "UME/CECOPI (simulado)"})
            elif t["status"] == "en intervención" and self.ticks >= t["_until"]:
                if rep:
                    rep.update(status="rescatado", by=t["unit"], ts=now())
                    self.emit(dict(rep), f"{t['id']} rescata a {rep['people']} persona(s) en {rep['town']}")
                    if random.random() < 0.7:  # the people evacuated need something
                        self.need(rep["town"], random.choice(NEEDS_RESCUED), rep["people"] * random.randint(3, 6),
                                  "emergencia", random.choice(["Cruz Roja", "voluntarios"]), related=rep["id"],
                                  why=f"{rep['people']} persona(s) evacuada(s) de {rep['situation']}")
                t.update(status="disponible", last_target=t["target"], target=None, ts=now())
                self.emit({"type": "rescue_teams", **t, "source": "UME/CECOPI (simulado)"})
        # Dispatch: P1 first, then the oldest; cut-off places only with UME units.
        waiting = sorted((r for r in active if r["status"] == "activo"),
                         key=lambda r: (PRIORITY.get(r["priority"], 3), r["_at"]))
        for rep in waiting:
            free = [t for t in self.teams.values() if t["status"] == "disponible"
                    and (TEAMS[t["id"]][1] or not rep["_cut"])]
            if not free:
                continue
            t = random.choice(free)
            eta = random.randint(3, 6)
            t.update(status="desplegado", target=rep["id"], incident=rep["incident"], town=rep["town"],
                     lat=rep["lat"], lon=rep["lon"], eta_min=eta * 3, _until=self.ticks + eta, ts=now())
            self.emit({"type": "rescue_teams", **t, "priority": rep["priority"], "source": "UME/CECOPI (simulado)"},
                      f"{t['id']} sale hacia {rep['town']} ({rep['priority']}, {rep['id']})")
            rep.update(status="asignado", team=t["id"], ts=now())
            self.emit(dict(rep))

    # --- field nodes ---------------------------------------------------------------------------

    def field_telemetry(self, nodes=()):
        """One reading per deployed node (an agent subscribed to it), every tick."""
        for agent in sorted(nodes):
            node = f"NODO-{agent.upper()}"
            town = FIELD_TOWNS.get(agent) or list(TOWNS)[sum(map(ord, agent)) % len(TOWNS)]
            v = self.sensor_of(town)
            lvl, rise = v["level"], max(0.0, v["level"] - v["prev"])
            battery = self.battery.setdefault(agent, random.uniform(92, 100))
            self.battery[agent] = max(5.0, battery - random.uniform(0.05, 0.25))
            lat, lon = TOWNS[town][:2]
            ev = {"type": "field_telemetry", "node": node, "agent": agent, "town": town,
                  "lat": round(lat + 0.002, 5), "lon": round(lon - 0.002, 5),
                  "water_cm": max(0, int(lvl * 100 + random.uniform(-4, 4))),
                  "flow_ms": round(min(5.0, 0.2 + 0.7 * lvl + 15 * rise + random.uniform(-0.1, 0.1)), 2),
                  "battery": int(self.battery[agent]),
                  # Mobile coverage falls with the water: 4G, then the LoRa mesh, then satellite.
                  "link": "4G" if lvl < 1.5 else "LoRa" if lvl < 2.5 else "satélite",
                  "incident": self.incident(town), "source": "Nodo de campo desplegable (simulado)", "ts": now()}
            self.field[node] = ev
            self.emit(ev)

    def progress(self):
        """Each phase starts once its first event has happened, and never before the previous one."""
        cut = any(r["status"] == "cortada" for r in self.roads.values())
        if cut:
            self.reach(2, "Fase 2 · primera carretera cortada")
        if self.trapped:
            self.reach(3, "Fase 3 · primeros avisos al 112")
        if self.needs:
            self.reach(4, "Fase 4 · primeras solicitudes de suministros")
        if self.ume_active:
            self.reach(5, "Fase 5 · UME activada, equipos desplegados")
        if not cut and all(self.trend(t) != "subiendo" for t in TOWNS):
            self.reach(6, "Fase 6 · descenso y recuperación")

    # --- API -----------------------------------------------------------------------------------

    def tick(self, field_nodes=()):
        with self.lock:
            self.out = []
            self.advance()
            for feed in FEEDS:
                if feed == "field_telemetry":
                    self.field_telemetry(field_nodes)
                else:
                    getattr(self, feed)()
            self.progress()
            return self.out

    def inject(self, ev):
        with self.lock:
            self.out = []
            if ev["type"] == "trapped_people":
                self.report_trapped({k: v for k, v in ev.items() if k != "type"} | {"source": "manual"})
                return self.out
            return [ev]

    def scenario(self):
        with self.lock:
            return {"phase": self.phase(), "progress": round(self.s, 3), "elapsed_s": round(self.elapsed),
                    "paused": control["paused"], "speed": control["speed"],
                    "duration_s": DURATION, "levels": {t: round(self.level(t), 2) for t in TOWNS},
                    "roads": {r: st["status"] for r, st in self.roads.items()},
                    "incidents": {i["id"]: i["status"] for i in self.incidents.values()},
                    "trapped": {s: sum(1 for r in self.trapped.values() if r["status"] == s)
                                for s in ("activo", "asignado", "rescatado")},
                    "teams": {t["id"]: t["status"] for t in self.teams.values()}}

    def snapshot(self, feed, node=None):
        with self.lock:
            if feed == "water_level":
                return [{"sensor": s, "town": v["town"], "lat": v["lat"], "lon": v["lon"], "value": round(v["level"], 2),
                         "unit": "m", "alert": v["alert"], "incident": self.incident(v["town"])}
                        for s, v in self.sensors.items()]
            if feed == "road_status":
                return [{"road": r, "path": ROADS[r][0], **public(st)}
                        for r, st in self.roads.items()]
            if feed == "trapped_people":
                return [public(r) for r in self.trapped.values()]
            if feed == "supply_needs":
                return [public(n) for n in self.needs.values()]
            if feed == "rescue_teams":
                return [public(t) for t in self.teams.values()]
            if feed == "field_telemetry":
                return [ev for ev in self.field.values() if node in (None, ev["agent"])]
        return None


FEEDS = ["water_level", "road_status", "trapped_people", "supply_needs", "rescue_teams", "field_telemetry"]
world = World()
subs = {}  # id -> {"url", "feed", "node", delivery counters}
subs_lock = threading.Lock()
control = {"paused": False, "speed": 1.0}  # set from the map: pause to explain, speed up or slow down


def parse_event_type(event_type):
    """'water_level' -> (water_level, None); 'field_telemetry@campo-2' -> (field_telemetry, campo-2)."""
    feed, _, node = (event_type or "").partition("@")
    if feed == "field_telemetry":
        return feed, node or LEGACY_FIELD_NODE
    return feed, None


# The agent (ds-agent v0.4.0) calls unsubscribe with the {{__RUNTIME_JSON_...}} placeholder unresolved, so
# a finished transfer never unsubscribes. Its provider then answers 403 to every push: after GONE_AFTER of
# those in a row the subscription is dropped. A node that is down answers nothing (network error), so it
# keeps its subscription and resumes by itself when it comes back.
GONE_CODES = (403, 404, 410)
GONE_AFTER = int(os.environ.get("DANA_GONE_AFTER", "5"))


def send(url, event):
    req = urllib.request.Request(url, data=json.dumps(event).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=5).read()


def post(sid, url, event):
    code = None
    try:
        try:
            send(url, event)
        except urllib.error.URLError as e:
            if isinstance(e, urllib.error.HTTPError) or "timed out" in str(e):
                raise
            time.sleep(0.3)  # a transient Docker network blip (Errno 101): one retry
            send(url, event)
        ok, err = True, None
    except Exception as e:  # the agent may be restarting: keep going
        ok, err = False, str(e)[:160]
        code = getattr(e, "code", None)
        print(f"push to {url} failed: {e}", flush=True)
    with subs_lock:
        sub = subs.get(sid)
        if sub:
            stamp = time.time()
            if ok:
                sub.update(ok=sub["ok"] + 1, last_ok=stamp, streak=0, gone=0)
            else:
                gone = sub.get("gone", 0) + 1 if code in GONE_CODES else 0
                sub.update(failed=sub["failed"] + 1, last_error=err, last_error_at=stamp, streak=sub["streak"] + 1,
                           gone=gone)
                if gone >= GONE_AFTER:
                    del subs[sid]
                    print(f"dropped {sid}: {sub['feed']} -> {url} answers {code}: transfer finished", flush=True)


def broadcast(event):
    # Field readings go only to their own node; one injected by hand without `agent` goes to every node.
    node = event.get("agent") if event["type"] == "field_telemetry" else None
    with subs_lock:
        targets = [(sid, s["url"]) for sid, s in subs.items()
                   if s["feed"] == event["type"] and (node is None or s["node"] == node)]
    for sid, url in targets:
        threading.Thread(target=post, args=(sid, url, event), daemon=True).start()


def field_nodes():
    with subs_lock:
        return {s["node"] for s in subs.values() if s["node"]}


def subscriptions():
    t = time.time()
    age = lambda x: None if x is None else round(t - x, 1)  # noqa: E731
    with subs_lock:
        return [{"id": sid, "feed": s["feed"], "node": s["node"], "url": s["url"], "ok": s["ok"],
                 "failed": s["failed"], "failing_streak": s["streak"], "healthy": s["streak"] == 0,
                 "last_ok_s_ago": age(s["last_ok"]), "last_error_s_ago": age(s["last_error_at"]),
                 "last_error": s["last_error"]} for sid, s in subs.items()]


def simulator():
    while True:
        time.sleep(TICK / control["speed"])
        with subs_lock:
            listening = bool(subs)
        if not listening or control["paused"]:
            continue  # the flood waits for the demo, or for the presenter
        for ev in world.tick(field_nodes()):
            broadcast(ev)


class Handler(BaseHTTPRequestHandler):
    def reply(self, code, body):
        raw = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def body(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        try:
            return json.loads(raw or b"{}")
        except ValueError:
            return {}

    def do_GET(self):  # noqa: N802
        path, _, query = self.path.partition("?")
        path = path.strip("/")
        params = dict(urllib.parse.parse_qsl(query))
        if path in ("", "health"):
            return self.reply(200, {"ok": True, "feeds": FEEDS, "subscriptions": len(subs)})
        if path == "scenario":
            return self.reply(200, world.scenario())
        if path == "subscriptions":
            return self.reply(200, subscriptions())
        data = world.snapshot(path, params.get("node"))
        if data is None:
            return self.reply(404, {"error": f"unknown feed {path!r}", "feeds": FEEDS})
        self.reply(200, data)

    def do_POST(self):  # noqa: N802
        path = self.path.split("?")[0].strip("/")
        if path == "subscriptions/subscribe":
            b = self.body()
            feed, node = parse_event_type(b.get("event_type"))
            if feed not in FEEDS or not b.get("url"):
                return self.reply(400, {"error": "need url and event_type", "feeds": FEEDS})
            sid = uuid.uuid4().hex[:12]
            with subs_lock:
                subs[sid] = {"url": b["url"], "feed": feed, "node": node, "ok": 0, "failed": 0, "streak": 0,
                             "last_ok": None, "last_error": None, "last_error_at": None}
            print(f"subscribed {sid}: {feed}{'@' + node if node else ''} -> {b['url']}", flush=True)
            return self.reply(200, {"subscription": {"data": {"ID": sid, "event_type": b.get("event_type")}}})
        if path.startswith("subscriptions/unsubscribe/"):
            sid = path.rsplit("/", 1)[-1]
            with subs_lock:
                gone = subs.pop(sid, None)
            print(f"unsubscribed {sid}", flush=True)
            return self.reply(200 if gone else 404, {"unsubscribed": sid, "found": bool(gone)})
        if path == "scenario/reset":
            with world.lock:
                world.reset()
            control.update(paused=False)
            print("scenario reset", flush=True)
            return self.reply(200, world.scenario())
        if path in ("scenario/pause", "scenario/resume"):
            control["paused"] = path.endswith("pause")
            print(f"scenario {'paused' if control['paused'] else 'resumed'}", flush=True)
            return self.reply(200, world.scenario())
        if path == "scenario/speed":
            control["speed"] = max(0.25, min(4.0, float(self.body().get("x", 1))))
            print(f"scenario speed x{control['speed']}", flush=True)
            return self.reply(200, world.scenario())
        if path == "incidents":
            ev = self.body()
            if ev.get("type") not in FEEDS:
                return self.reply(400, {"error": "type must be one of the feeds", "feeds": FEEDS})
            ev.setdefault("ts", now())
            ev.setdefault("source", "manual")
            out = world.inject(ev)
            for e in out:
                broadcast(e)
            return self.reply(202, {"pushed": out})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=simulator, daemon=True).start()
    print(f"DANA backend on :{PORT}, feeds {FEEDS}, episode {DURATION:.0f}s", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
