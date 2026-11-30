"""`eunomia dana publish <agent> [feed ...]`: an actor's feeds, pull and push, in its catalog."""

import copy

from eunomia.ext import catalog as ext_catalog
from eunomia.ext import log

from . import catalog as C


def publish(agent, feeds=None, force=False):
    feeds = feeds or C.ACTORS.get(agent.name) or []
    if not feeds:
        raise log.fail(f"No feeds for {agent.name!r}. Name them: eunomia dana publish {agent.name} <feed>. "
                       f"Feeds: {', '.join(C.FEEDS)}")
    unknown = [f for f in feeds if f not in C.FEEDS]
    if unknown:
        raise log.fail(f"Unknown feeds {unknown}. Feeds: {', '.join(C.FEEDS)}")

    cat = ext_catalog.Catalog(agent.url)
    existing = {d.get("dctTitle") for d in cat.datasets()}
    pull_tpl = cat.template(copy.deepcopy(C.PULL_TEMPLATE))
    push_tpl = cat.template(copy.deepcopy(C.PUSH_TEMPLATE))
    backend = C.BACKEND_DOCKER_URL

    for feed in feeds:
        spec = C.FEEDS[feed]
        # A field node streams only its own readings: the backend routes `field_telemetry@<agent>`.
        event_type, query = (f"{feed}@{agent.name}", f"?node={agent.name}") if feed == C.FIELD_FEED else (feed, "")
        if spec["title"] in existing and not force:
            log.ok(f"{agent.name}: '{spec['title']}' ya está en el catálogo")
            continue

        dataset_id = cat.post("/catalog-agent/datasets", {
            "catalogId": cat.main_catalog_id(),
            "dctTitle": spec["title"],
            "dctDescription": spec["description"],
        })["id"]

        policy = copy.deepcopy(C.POLICIES[spec["policy"]])
        policy.update({"entityId": dataset_id, "entityType": "Dataset"})
        cat.post("/catalog-agent/odrl-policies", policy)

        data_service = cat.main_data_service_id()
        pull_id = cat.post("/catalog-agent/distributions", {
            "dctTitle": f"{spec['title']} - HTTP pull",
            "dctDescription": "Foto actual, bajo demanda.",
            "dcatAccessService": data_service,
            "datasetId": dataset_id,
            "dctFormats": "HTTP_PULL",
        })["id"]
        push_id = cat.post("/catalog-agent/distributions", {
            "dctTitle": f"{spec['title']} - HTTP push",
            "dctDescription": "Cada evento en tiempo real, empujado al endpoint del consumidor.",
            "dcatAccessService": data_service,
            "datasetId": dataset_id,
            "dctFormats": "HTTP_PUSH",
        })["id"]

        cat.post("/connector/instances", {
            "templateName": pull_tpl["name"], "templateVersion": pull_tpl["version"], "distributionId": pull_id,
            "metadata": {"description": f"GET {feed} del backend DANA", "ownerId": agent.name.upper()},
            "dryRun": False,
            "parameters": {"ACCESS_URL": f"{backend}/{feed}{query}", "ACCESS_METHODS": ["GET"],
                           "ACCESS_HEADERS": {"Accept": "application/json"}},
        })
        cat.post("/connector/instances", {
            "templateName": push_tpl["name"], "templateVersion": push_tpl["version"], "distributionId": push_id,
            "metadata": {"description": f"Suscripción a {feed} en el backend DANA", "ownerId": agent.name.upper()},
            "dryRun": False,
            "parameters": {"SUB_URL": f"{backend}/subscriptions/subscribe",
                           "UNSUB_URL": f"{backend}/subscriptions/unsubscribe", "EVENT_TYPE": event_type},
        })
        log.ok(f"{agent.name}: publicado '{spec['title']}' (pull + push, política {spec['policy']})")
    return 0
