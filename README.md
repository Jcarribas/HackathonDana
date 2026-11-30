# DANA · Ephemeral emergency data space on Eunomia

An extension for [eunomia-deployment](https://github.com/EunomiaUPM/eunomia-deployment) that provisions, in minutes, an ephemeral Gaia-X data space for a flash flood (DANA) in l'Horta Sud, Valencia. Official actors (AEMET, 112, UME) and unofficial ones (volunteers, field nodes) share real-time data with a coordination centre (CECOPI). Every exchange goes through catalog → contract negotiation → transfer.

Built for the **Gaia-X España Hackathon** (ETSIT-UPM, 30 Nov 2026), challenge 2: *on-the-fly data spaces*.

## Requirements

You need to have installed **eunomia-deployment** from GitHub, and then add this repository to `eunomia-deployment/extensions`.

- Docker (Docker Desktop on Windows/macOS) with ~4 GB of free RAM
- Git
- Internet access the first time (images and map tiles)

## Installation

```bash
# 1. Install eunomia-deployment
git clone https://github.com/EunomiaUPM/eunomia-deployment.git
cd eunomia-deployment
./eunomia doctor

# 2. Add this repository as an extension
git clone <URL-OF-THIS-REPOSITORY> extensions/dana

# 3. Check that Eunomia loads it
./eunomia dana --help
```

On Windows use `.\eunomia.cmd` instead of `./eunomia`.

> Everything under `extensions/` is loaded automatically. Do **not** also point `EUNOMIA_EXTENSIONS` at this folder, or the extension is loaded twice.

## Quick start

```bash
./eunomia dana setup            # backend + authority + every actor + catalogs (timed)
./eunomia dana join campo-1     # a field node joins on the fly (timed)
./eunomia dana events --consumer cecopi --from aemet --from sos112 --from ume --from voluntarios --from campo-1
```

Open the live map at **http://127.0.0.1:1290/**.

Everything from scratch in one line (this **deletes** all instances):

```bash
./eunomia down -y && ./eunomia dana setup && ./eunomia dana join campo-1 && ./eunomia dana events --consumer cecopi --from aemet --from sos112 --from ume --from voluntarios --from campo-1
```

## Commands

| Command | What it does |
|---|---|
| `dana setup [actors…]` | Starts the backend and the authority, adds every actor (wallet + credentials) and publishes its catalog. Prints the total provisioning time. |
| `dana join <name> [feeds…]` | A contingency node joins the running data space and publishes its feeds (default `field_telemetry`). |
| `dana events --consumer <agent> --from <agent>[:feed] …` | Negotiates a push transfer with every provider and shows the events on the live map. Ctrl+C completes the transfers. |
| `dana inject <feed> '<json>'` | Injects an event by hand. A 112 report goes through the full rescue cycle. |
| `dana scenario [--reset]` | Shows the flood phase, water levels, roads, incidents and teams. `--reset` restarts the flood. |
| `dana publish <agent> [feeds…]` | Publishes feeds in any agent's catalog. |
| `dana up` / `dana down` | Starts or removes the simulator backend. |
| `dana test --consumer <a> --provider <b>` | End-to-end test: pull + push. |

Useful Eunomia commands: `./eunomia ls`, `./eunomia status <name>`, `./eunomia logs <name> --tail 50`, `./eunomia stop authority` / `./eunomia up authority`.

## Actors

| Agent | Type | Publishes | ODRL policy |
|---|---|---|---|
| `aemet` | official | `water_level`: river and ravine levels, alert, trend | `official` (purpose: emergency-response) |
| `sos112` | official | `trapped_people`: geolocated 112 reports with priority | `sensitive` (also prohibits `distribute`) |
| `ume` | official | `road_status`, `rescue_teams` | `official` |
| `voluntarios` | unofficial | `supply_needs` | `open` |
| `campo-1` | unofficial, joins on the fly | `field_telemetry` | `open` |
| `cecopi` | official coordination centre | — (consumes everything) | — |

The topology is defined in `catalog.py` → `ACTORS`. Any agent can publish and consume; agent names must start with a letter.

## Architecture

```
  PROVIDER ORGANISATIONS            DATA SPACE (Eunomia)                CONSUMER ORGANISATION
 ┌──────────────────────┐   ┌──────────────────────────────────────┐   ┌──────────────────────┐
 │ backend (simulator)  │◀─▶│ aemet · sos112 · ume · voluntarios ·  │   │ live.py :1290        │
 │ :1520, private       │   │ campo-1  ◀══ DSP contracts ══▶ cecopi │──▶│ → live map (SSE)     │
 └──────────────────────┘   │        authority (Heimdall, eco)      │   └──────────────────────┘
                            └──────────────────────────────────────┘
```

- **Authority (Heimdall):** onboards every agent and issues its verifiable credentials (DataSpaceParticipant + Gaia-X label). It is not involved in the data path.
- **Agents (DS-Agent + Fafnir wallet + Postgres + Redis):** each one represents one organisation: catalog, ODRL policies, DSP negotiation and transfers.
- **Backend:** the providers' internal systems. Only each provider agent reaches it, through its connector; consumers never see its URL.
- **Live map:** the consumer's application. It receives what `cecopi` gets through its contracts.

### What happens on `dana events`

For every provider:

1. **GNAP login.** `cecopi` presents its credentials; the provider checks the authority's signature and grants a token.
2. **Catalog.** `cecopi` fetches the provider's datasets and policies.
3. **Negotiation.** DSP, 8 states, ending in an agreement (`urn:agreement:…`).
4. **Push transfer.** `cecopi` asks for `HTTP_PUSH` with its endpoint (`host.docker.internal:1290/events`) as the data address.
5. **Subscription.** The provider's push connector subscribes to the backend.
6. **Data.** backend → provider agent → `cecopi` → `live.py` → map, on every tick.

## The simulated flood

`service/backend.py` (Python stdlib, no dependencies) runs one causal flood scenario instead of random data. Its clock only runs while someone is subscribed:

1. **Water rises.** Paiporta and Catarroja are hit first, then the wave spreads through l'Horta Sud and inland.
2. **Roads are cut.**
3. **112 reports** appear where the water is.
4. **Supplies** are requested.
5. **UME is activated** and assigns teams to reports, P1 first.
6. **Descent and recovery.**

Every flooded town opens an incident (`INC-…`), and related events point at each other (`incident`, `target`, `team`, `related`).

The data is **simulated**; the towns and roads are real. Since data sources sit behind connectors, real feeds (SAIH Júcar, AEMET OpenData, DGT DATEX II) can be plugged in by pointing a connector at them.

Settings (environment variables): `DANA_TICK` (default 2 s), `DANA_DURATION` (default 420 s), `DANA_BACKEND_PORT` (default 1520), `DANA_BACKEND_DOCKER_URL` (backend URL as seen from the agents, for multi-host setups), `DANA_AUTHORITY` (default `authority`).

## Demo: a use case end to end

Once UME is active (check with `dana scenario`), inject a P1 report:

```bash
./eunomia dana inject trapped_people '{"town":"Paiporta","people":4,"priority":"P1","situation":"family on a rooftop (DEMO)"}'
```

On PowerShell, escape the inner quotes: `'{\"town\":\"Paiporta\", …}'`.

The report reaches `cecopi` through `sos112`. A UME team is deployed, intervenes and rescues the people, and a supply need is raised. Each step arrives through a different agent and a different contract.

**Resilience test:** run `./eunomia stop authority` while `events` is open. Data keeps flowing, because exchanges are peer to peer once agents are onboarded; only new agents cannot join until the authority is back.

## Consoles

- Live map: http://127.0.0.1:1290/
- Each agent: `http://127.0.0.1:<port>/admin` (`eunomia` / `eunomia`). It shows the catalog, agreements, transfers, peers and wallet. Ports are listed by `./eunomia ls`.
- Authority: `http://127.0.0.1:1600/admin`

## Files

| File | Content |
|---|---|
| `__init__.py` | The `dana` CLI commands and the end-to-end test |
| `catalog.py` | Scenario configuration: actors, feeds, ODRL policies, connector templates |
| `publish.py` | Creates dataset → policy → pull/push distributions → connectors in an agent |
| `live.py` | Push sink on `:1290`, negotiation of the push flows, SSE stream for the map |
| `map.html` | Live map (Leaflet + OpenStreetMap) |
| `service/backend.py` | Flood scenario simulator, the data source behind the connectors |
| `service/docker-compose.yaml` | Runs the simulator in Docker on port 1520 |
