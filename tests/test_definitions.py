import json
from pathlib import Path

FRAGMENT = Path(__file__).parent.parent / "rabbitmq" / "50-crucible-ingestion-worker.json"
TIERS = ("small", "medium", "large")


def test_the_definitions_fragment_follows_the_agreed_rules():
    """Topology only, on vhost "/"; quorum queues with no other arguments; the only exchange it declares is its
    own dead-letter exchange, and it binds to the API's crucible.ingestion (declared in 10-crucible-api.json)."""
    fragment = json.loads(FRAGMENT.read_text())
    assert set(fragment) == {"exchanges", "queues", "bindings"}
    objects = [o for key in fragment for o in fragment[key]]
    assert {o["vhost"] for o in objects} == {"/"}
    assert [(e["name"], e["type"], e["durable"], e["arguments"]) for e in fragment["exchanges"]] == [
        ("crucible.ingestion.dlx", "direct", True, {})]
    queues = {q["name"]: q for q in fragment["queues"]}
    assert set(queues) == {f"crucible.ingestion.{t}" for t in TIERS} | {f"crucible.ingestion.{t}.failed" for t in TIERS}
    assert all(q["durable"] and not q["auto_delete"] and q["arguments"] == {"x-queue-type": "quorum"}
               for q in queues.values())
    bindings = {(b["source"], b["destination"], b["routing_key"]) for b in fragment["bindings"]}
    assert all(b["destination_type"] == "queue" for b in fragment["bindings"])
    assert bindings == ({("crucible.ingestion", f"crucible.ingestion.{t}", t) for t in TIERS}
                        | {("crucible.ingestion.dlx", f"crucible.ingestion.{t}.failed", t) for t in TIERS})
