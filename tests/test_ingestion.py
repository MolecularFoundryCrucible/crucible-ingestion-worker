import json

import pytest
import requests

from crucible_worker import ingestion, runtime
from crucible_worker.config import load_config


class FakeChannel:
    def __init__(self):
        self.published, self.acked, self.declared, self.nacked, self.rejected = [], [], [], [], []
        self.missing = set()

    def basic_publish(self, exchange, routing_key, body):
        self.published.append((routing_key, json.loads(body)))

    def basic_ack(self, delivery_tag):
        self.acked.append(delivery_tag)

    def basic_nack(self, delivery_tag, requeue):
        self.nacked.append((delivery_tag, requeue))

    def basic_reject(self, delivery_tag, requeue):
        self.rejected.append((delivery_tag, requeue))

    def queue_declare(self, queue, passive=False):
        if queue in self.missing:
            import pika
            raise pika.exceptions.ChannelClosedByBroker(404, f"NOT_FOUND - no queue '{queue}'")
        self.declared.append((queue, passive) if passive else queue)


class FakeIngestions:
    def __init__(self, status="requested"):
        self.calls = []
        self.status = status

    def get(self, reqid):
        if isinstance(self.status, Exception):
            raise self.status
        return {"id": reqid, "status": self.status}

    def update(self, reqid, status=None, **fields):
        self.calls.append((reqid, status, fields))


class FakeClient:
    def __init__(self):
        self.ingestions = FakeIngestions()


class Method:
    delivery_tag = 7


def make_handler(tmp_path, monkeypatch, **env):
    monkeypatch.setattr(ingestion, "get_ingestion_githash", lambda: None)
    monkeypatch.setattr(ingestion, "version", lambda name: "0.2.0")
    base = {
        "WORKER_KIND": "ingestion", "CRUCIBLE_API_URL": "https://crucible.example/api/v3", "CRUCIBLE_API_KEY": "k",
        "RABBITMQ_HOST": "rabbit", "RABBITMQ_PASSWORD": "pw", "QUEUE": "ingestion-main-small",
        "STORAGE_MOUNTS": json.dumps({"mf-storage-prod": str(tmp_path)}),
    }
    base.update(env)
    client = FakeClient()
    sleeps = []
    return ingestion.Handler(load_config(base), client, sleep=sleeps.append), client, sleeps


def body(**fields):
    msg = {"filename": "mf-storage-prod/MF1/_files/abc", "reqid": 42, "dsid": "MF1",
           "ingestion_class": None, "file_name": "scan.h5"}
    msg.update(fields)
    return msg, json.dumps(msg).encode()


def statuses(client):
    return [status for _, status, _ in client.ingestions.calls]


def test_unresolvable_filename_is_file_not_found_and_requeued(tmp_path, monkeypatch):
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    ch = FakeChannel()
    msg, raw = body(filename="some-other-bucket/foo")
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["file not found"]
    assert ch.published == [("ingestion-main-small-failed", msg)]
    assert ch.acked == [7]


def test_missing_file_after_retries(tmp_path, monkeypatch):
    handler, client, sleeps = make_handler(tmp_path, monkeypatch)
    ch = FakeChannel()
    _, raw = body()
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["started", "file not found"]
    assert sleeps == [2, 4, 8, 16]
    assert ch.acked == [7] and ch.published == []


def test_successful_ingestion(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    seen = {}

    def fake_ingestion(**kwargs):
        seen.update(kwargs)
        return {"unique_id": "MF1"}, "SomeIngestor", True

    monkeypatch.setattr(ingestion, "data_ingestion", fake_ingestion)
    ch = FakeChannel()
    _, raw = body()
    handler(ch, Method(), None, raw)
    assert seen["dataset_to_process"] == f"{tmp_path}/MF1/_files/abc"
    assert seen["file_name"] == "scan.h5" and seen["include_file"] is False
    assert client.ingestions.calls[0] == (42, "started", {"ingestion_githash": "0.2.0"})
    assert client.ingestions.calls[-1] == (42, "complete", {"ingestion_githash": "0.2.0", "ingestion_class": "SomeIngestor"})
    assert ch.acked == [7]


@pytest.mark.parametrize("queue_env,expected", [({}, ["not-supported"]), ({"NOT_SUPPORTED_QUEUE": ""}, [])])
def test_unsupported_file(tmp_path, monkeypatch, queue_env, expected):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch, **queue_env)
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: (None, None, False))
    ch = FakeChannel()
    _, raw = body()
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["started", "not supported"]
    assert [q for q, _ in ch.published] == expected
    assert ch.acked == [7]


def test_parser_error_marks_failed_and_requeues(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch)

    def boom(**k):
        raise ValueError("bad file")

    monkeypatch.setattr(ingestion, "data_ingestion", boom)
    ch = FakeChannel()
    msg, raw = body()
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["started", "failed"]
    assert ch.published == [("ingestion-main-small-failed", msg)]
    assert ch.acked == [7]


def test_with_passive_queues_a_failed_job_is_rejected_for_the_broker_to_dead_letter(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch, QUEUE_DECLARE="passive")
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: (_ for _ in ()).throw(ValueError("bad file")))
    ch = FakeChannel()
    handler(ch, Method(), None, body()[1])
    assert statuses(client) == ["started", "failed"]
    assert ch.rejected == [(7, False)] and ch.published == [] and ch.acked == []


def test_dataset_not_yet_visible_is_retried(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, sleeps = make_handler(tmp_path, monkeypatch)
    attempts = []

    def flaky(**k):
        attempts.append(1)
        if len(attempts) < 3:
            response = requests.Response()
            response.status_code = 404
            raise requests.exceptions.HTTPError(response=response)
        return {"unique_id": "MF1"}, "SomeIngestor", True

    monkeypatch.setattr(ingestion, "data_ingestion", flaky)
    ch = FakeChannel()
    _, raw = body()
    handler(ch, Method(), None, raw)
    assert len(attempts) == 3 and sleeps == [2, 4]
    assert statuses(client) == ["started", "complete"]


def test_ingestion_version_prefers_git_commit(monkeypatch):
    monkeypatch.setattr(ingestion, "get_ingestion_githash", lambda: "abc123")
    assert ingestion.ingestion_version() == "abc123"
    monkeypatch.setattr(ingestion, "get_ingestion_githash", lambda: None)
    monkeypatch.setattr(ingestion, "version", lambda name: "0.2.0")
    assert ingestion.ingestion_version() == "0.2.0"


def test_connect_declares_work_failed_and_not_supported_queues(monkeypatch, tmp_path):
    import pika

    ch = FakeChannel()

    class FakeConnection:
        def __init__(self, params):
            self.params = params

        def channel(self):
            return ch

    monkeypatch.setattr(pika, "BlockingConnection", FakeConnection)
    cfg = load_config({"WORKER_KIND": "ingestion", "CRUCIBLE_API_URL": "u", "CRUCIBLE_API_KEY": "k", "RABBITMQ_HOST": "h",
                       "RABBITMQ_USER": "admin", "RABBITMQ_PASSWORD": "pw", "QUEUE": "ingestion-main-small"})
    connection, _ = runtime.connect(cfg)
    assert ch.declared == ["ingestion-main-small", "ingestion-main-small-failed", "not-supported"]
    assert connection.params.credentials.username == "admin"
    assert connection.params.virtual_host == "/"


def test_passive_connect_checks_only_the_work_queue_and_stops_when_it_is_missing(monkeypatch):
    import pika

    ch = FakeChannel()

    class FakeConnection:
        def __init__(self, params):
            self.closed = False

        def channel(self):
            return ch

        def close(self):
            self.closed = True

    monkeypatch.setattr(pika, "BlockingConnection", FakeConnection)
    cfg = load_config({"WORKER_KIND": "ingestion", "CRUCIBLE_API_URL": "u", "CRUCIBLE_API_KEY": "k", "RABBITMQ_HOST": "h", "RABBITMQ_PASSWORD": "pw",
                       "QUEUE": "crucible.ingestion.small", "QUEUE_DECLARE": "passive"})
    runtime.connect(cfg)
    assert ch.declared == [("crucible.ingestion.small", True)]
    ch.missing.add("crucible.ingestion.small")
    with pytest.raises(runtime.QueueMissing, match="crucible.ingestion.small is missing"):
        runtime.connect(cfg)


DIRECT = {"STORAGE_MOUNTS": "", "STORAGE_BACKEND": "s3", "STORAGE_BUCKETS": "crucible-files"}


def direct_handler(tmp_path, monkeypatch, **objects):
    import obstore
    from obstore.store import MemoryStore

    from crucible_worker.storage import ObjectStorage

    store = MemoryStore()
    for key, data in objects.items():
        obstore.put(store, key, data)
    handler, client, sleeps = make_handler(tmp_path, monkeypatch, WORK_DIR=str(tmp_path / "work"), **DIRECT)
    handler.storage = ObjectStorage(handler.config, make_store=lambda bucket: store)
    return handler, client, sleeps


def test_direct_read_downloads_under_the_original_name_and_cleans_up(tmp_path, monkeypatch):
    handler, client, _ = direct_handler(tmp_path, monkeypatch, **{"MF1/_files/abc": b"data"})
    seen = {}

    def fake_ingestion(**kwargs):
        path = kwargs["dataset_to_process"]
        seen["path"], seen["content"] = path, open(path, "rb").read()
        return {"unique_id": "MF1"}, "SomeIngestor", True

    monkeypatch.setattr(ingestion, "data_ingestion", fake_ingestion)
    ch = FakeChannel()
    _, raw = body(filename="crucible-files/MF1/_files/abc")
    handler(ch, Method(), None, raw)
    assert seen["content"] == b"data"
    assert seen["path"].startswith(str(tmp_path / "work")) and seen["path"].endswith("/scan.h5")
    assert statuses(client) == ["started", "complete"]
    assert list((tmp_path / "work").iterdir()) == []
    assert ch.acked == [7]


def test_direct_read_cleans_up_when_the_parser_fails(tmp_path, monkeypatch):
    handler, client, _ = direct_handler(tmp_path, monkeypatch, **{"MF1/_files/abc": b"data"})

    def boom(**k):
        raise ValueError("bad file")

    monkeypatch.setattr(ingestion, "data_ingestion", boom)
    ch = FakeChannel()
    _, raw = body(filename="crucible-files/MF1/_files/abc")
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["started", "failed"]
    assert list((tmp_path / "work").iterdir()) == []


def test_direct_read_missing_object_after_retries(tmp_path, monkeypatch):
    handler, client, sleeps = direct_handler(tmp_path, monkeypatch)
    ch = FakeChannel()
    _, raw = body(filename="crucible-files/MF1/_files/abc")
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["started", "file not found"]
    assert sleeps == [2, 4, 8, 16]
    assert ch.acked == [7] and ch.published == []


def test_direct_read_store_error_is_failed_not_file_not_found(tmp_path, monkeypatch):
    handler, client, sleeps = direct_handler(tmp_path, monkeypatch)

    def denied(bucket, key):
        raise PermissionError("access denied")

    handler.storage.exists = denied
    ch = FakeChannel()
    msg, raw = body(filename="crucible-files/MF1/_files/abc")
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["started", "failed"]
    assert sleeps == []
    assert ch.published == [("ingestion-main-small-failed", msg)] and ch.acked == [7]


def test_direct_read_refuses_buckets_not_configured(tmp_path, monkeypatch):
    handler, client, _ = direct_handler(tmp_path, monkeypatch)
    ch = FakeChannel()
    msg, raw = body(filename="someone-elses-bucket/MF1/_files/abc")
    handler(ch, Method(), None, raw)
    assert statuses(client) == ["file not found"]
    assert ch.published == [("ingestion-main-small-failed", msg)]


def test_a_mount_wins_over_direct_reads(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch, STORAGE_BACKEND="gcs", STORAGE_BUCKETS="mf-storage-prod")

    def no_direct(*a):
        raise AssertionError("the mount should be used")

    handler.storage.exists = handler.storage.download = no_direct
    seen = {}
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: (seen.update(k), ({"unique_id": "MF1"}, "I", True))[1])
    handler(FakeChannel(), Method(), None, body()[1])
    assert seen["dataset_to_process"] == f"{tmp_path}/MF1/_files/abc"
    assert statuses(client) == ["started", "complete"]


def test_a_completed_request_is_not_run_again(tmp_path, monkeypatch):
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    client.ingestions.status = "complete"

    def must_not_run(**k):
        raise AssertionError("a completed request must not be parsed again")

    monkeypatch.setattr(ingestion, "data_ingestion", must_not_run)
    ch = FakeChannel()
    handler(ch, Method(), None, body()[1])
    assert client.ingestions.calls == []
    assert ch.acked == [7] and ch.published == []


@pytest.mark.parametrize("status", ["started", "failed", "not supported", "file not found"])
def test_other_statuses_run_again(tmp_path, monkeypatch, status):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    client.ingestions.status = status
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: ({"unique_id": "MF1"}, "I", True))
    handler(FakeChannel(), Method(), None, body()[1])
    assert statuses(client) == ["started", "complete"]


def test_status_lookup_failure_does_not_block_the_job(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    client.ingestions.status = requests.exceptions.ConnectionError("api down")
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: ({"unique_id": "MF1"}, "I", True))
    handler(FakeChannel(), Method(), None, body()[1])
    assert statuses(client) == ["started", "complete"]


def test_an_ingestor_only_another_live_worker_has_is_requeued_after_a_delay(tmp_path, monkeypatch):
    handler, client, sleeps = make_handler(tmp_path, monkeypatch)
    handler.live_ingestors = lambda: ["NewerIngestor"]
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: pytest.fail("must not run here"))
    ch = FakeChannel()
    handler(ch, Method(), None, body(ingestion_class="NewerIngestor")[1])
    assert ch.nacked == [(7, True)] and ch.acked == []
    assert sleeps == [ingestion.REQUEUE_DELAY]
    assert client.ingestions.calls == []


def test_a_job_no_other_worker_takes_runs_here_after_the_requeue_limit(tmp_path, monkeypatch):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    handler.live_ingestors = lambda: ["NewerIngestor"]
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: (None, None, False))
    ch = FakeChannel()
    for _ in range(ingestion.MAX_REQUEUES + 1):
        handler(ch, Method(), None, body(ingestion_class="NewerIngestor")[1])
    assert len(ch.nacked) == ingestion.MAX_REQUEUES
    assert statuses(client) == ["started", "not supported"]


def _no_registration_endpoint():
    raise requests.exceptions.HTTPError("404")


@pytest.mark.parametrize("live", [lambda: [], _no_registration_endpoint])
def test_an_ingestor_no_live_worker_offers_runs_here_as_before(tmp_path, monkeypatch, live):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")
    handler, client, _ = make_handler(tmp_path, monkeypatch)
    handler.live_ingestors = live
    monkeypatch.setattr(ingestion, "data_ingestion", lambda **k: (None, None, False))
    ch = FakeChannel()
    handler(ch, Method(), None, body(ingestion_class="UnknownIngestor")[1])
    assert ch.nacked == []
    assert statuses(client) == ["started", "not supported"]
