"""What each actor of the emergency publishes, and under which policy.

Edit ACTORS to change the topology: any agent name can publish any feed.
"""

import os

# Where the agents (from inside their containers) reach the DANA backend.
# On one laptop the default works; across laptops, set the backend host's IP.
BACKEND_DOCKER_URL = os.environ.get(
    "DANA_BACKEND_DOCKER_URL", f"http://host.docker.internal:{os.environ.get('DANA_BACKEND_PORT', '1520')}"
)

FEEDS = {
    "water_level": {
        "title": "DANA - Nivel de agua en ramblas y barrancos",
        "description": "Telemetría de sensores de nivel (m) con nivel de alerta, en tiempo real.",
        "policy": "official",
    },
    "road_status": {
        "title": "DANA - Estado de carreteras",
        "description": "Cortes y restricciones de carreteras, actualizados en tiempo real.",
        "policy": "official",
    },
    "trapped_people": {
        "title": "DANA - Personas atrapadas (112)",
        "description": "Avisos geolocalizados de personas atrapadas, con prioridad. Datos personales: no redistribuir.",
        "policy": "sensitive",
    },
    "supply_needs": {
        "title": "DANA - Necesidades de suministros",
        "description": "Necesidades de material y suministros reportadas por voluntarios, ONG y ayuntamientos.",
        "policy": "open",
    },
    "rescue_teams": {
        "title": "DANA - Equipos de rescate desplegados",
        "description": "Estado de los equipos (UME, bomberos, Cruz Roja): asignación a avisos del 112 e intervenciones.",
        "policy": "official",
    },
    "field_telemetry": {
        "title": "DANA - Telemetría de nodo de campo",
        "description": "Nodo desplegable (LoRa/satélite/4G): calado y velocidad del agua en el punto.",
        "policy": "open",
    },
}

# actor -> feeds it publishes. Official: aemet, sos112, ume, cecopi. Unofficial: voluntarios, campo-*.
# (Agent names must start with a letter.) cecopi, the coordination centre, publishes nothing: it is the
# consumer that negotiates every feed of every other actor (an agent cannot negotiate with itself).
ACTORS = {
    "aemet": ["water_level"],
    "sos112": ["trapped_people"],
    "ume": ["road_status", "rescue_teams"],
    "voluntarios": ["supply_needs"],
    "cecopi": [],
}
CONSUMER = "cecopi"
FIELD_FEED = "field_telemetry"  # what a node that joins on the fly publishes

POLICIES = {
    "official": {
        "odrlOffer": {
            "permission": [{"action": "use", "constraint": [
                {"leftOperand": "purpose", "operator": "isA", "rightOperand": "emergency-response"}]}],
            "obligation": [],
            "prohibition": [],
        },
        "description": "Uso para respuesta a la emergencia.",
    },
    "sensitive": {
        "odrlOffer": {
            "permission": [{"action": "use", "constraint": [
                {"leftOperand": "purpose", "operator": "isA", "rightOperand": "emergency-response"}]}],
            "obligation": [],
            "prohibition": [{"action": "distribute", "constraint": []}],
        },
        "description": "Solo respuesta a la emergencia. Prohibido redistribuir (datos personales).",
    },
    "open": {
        "odrlOffer": {"permission": [{"action": "use", "constraint": []}], "obligation": [], "prohibition": []},
        "description": "Cualquier participante admitido puede usarlo.",
    },
}

PULL_TEMPLATE = {
    "authentication": {"type": "NO_AUTH"},
    "interaction": {
        "mode": "PULL",
        "dataAccess": {
            "protocol": "HTTP",
            "urlTemplate": "{{__ACCESS_URL__}}",
            "method": "{{__ACCESS_METHODS__}}",
            "headers": "{{__ACCESS_HEADERS__}}",
        },
    },
    "parameters": [
        {"paramType": "STRING", "name": "ACCESS_URL", "title": "URL", "required": True},
        {"paramType": "VEC<STRING>", "name": "ACCESS_METHODS", "title": "Methods", "required": True},
        {"paramType": "MAP<STRING,STRING>", "name": "ACCESS_HEADERS", "title": "Headers", "required": True},
    ],
}

PUSH_TEMPLATE = {
    "authentication": {"type": "NO_AUTH"},
    "interaction": {
        "mode": "PUSH",
        "subscribe": {
            "protocol": "HTTP",
            "urlTemplate": "{{__SUB_URL__}}",
            "method": "POST",
            "headers": {"Content-Type": "application/json"},
            "bodyTemplate": "{\"url\": \"{{__SYS_OWN_URL_DOCKER__}}{{__RUNTIME_INGRESS__}}\", \"event_type\": \"{{__EVENT_TYPE__}}\"}",
        },
        "unsubscribe": {
            "protocol": "HTTP",
            "urlTemplate": "{{__UNSUB_URL__}}/{{__RUNTIME_JSON_{.subscription.data.ID}__}}",
            "method": "POST",
            "headers": {},
            "bodyTemplate": "{}",
        },
    },
    "parameters": [
        {"paramType": "STRING", "name": "SUB_URL", "title": "Subscription URL", "required": True},
        {"paramType": "STRING", "name": "UNSUB_URL", "title": "Unsubscription base URL", "required": True},
        {"paramType": "STRING", "name": "EVENT_TYPE", "title": "Event type", "required": True},
    ],
}
