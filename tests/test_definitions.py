import json
from pathlib import Path

import pytest

RABBITMQ = Path(__file__).parent.parent / "rabbitmq"
KEYS = {"ingestion": ("small", "medium", "large"),
        "postprocessing": ("carrier-segmentation", "insitu-aggregation", "rga-analysis", "mosaic-stitch")}


@pytest.mark.parametrize("kind", KEYS)
def test_the_definitions_fragment_follows_the_agreed_rules(kind):
    """Topology only, on vhost "/"; quorum queues with no other arguments; the only exchange it declares is its
    own dead-letter exchange, and it binds to the API's crucible.<kind> (declared in 10-crucible-api.json)."""
    fragment = json.loads((RABBITMQ / f"50-crucible-worker-{kind}.json").read_text())
    exchange, keys = f"crucible.{kind}", KEYS[kind]
    assert set(fragment) == {"exchanges", "queues", "bindings"}
    objects = [o for key in fragment for o in fragment[key]]
    assert {o["vhost"] for o in objects} == {"/"}
    assert [(e["name"], e["type"], e["durable"], e["arguments"]) for e in fragment["exchanges"]] == [
        (f"{exchange}.dlx", "direct", True, {})]
    queues = {q["name"]: q for q in fragment["queues"]}
    assert set(queues) == {f"{exchange}.{k}" for k in keys} | {f"{exchange}.{k}.failed" for k in keys}
    assert all(q["durable"] and not q["auto_delete"] and q["arguments"] == {"x-queue-type": "quorum"}
               for q in queues.values())
    bindings = {(b["source"], b["destination"], b["routing_key"]) for b in fragment["bindings"]}
    assert all(b["destination_type"] == "queue" for b in fragment["bindings"])
    assert bindings == ({(exchange, f"{exchange}.{k}", k) for k in keys}
                        | {(f"{exchange}.dlx", f"{exchange}.{k}.failed", k) for k in keys})
