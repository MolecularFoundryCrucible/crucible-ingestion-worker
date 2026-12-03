import json
import sys
import types
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import pytest

from crucible_worker.config import load_config


@dataclass(frozen=True)
class RunContext:
    run_id: int
    dataset_mfid: str
    pipeline: str
    parameters: dict
    requested_by: Any
    client: Any
    work_dir: Path
    local_file: Callable[[str], Path]


PIPELINES: dict = {}
sys.modules["crucible_postprocessing"] = types.SimpleNamespace(
    RunContext=RunContext, get_pipeline=PIPELINES.get, capabilities=lambda: [{"name": n} for n in PIPELINES])

from crucible_worker import postprocessing  # noqa: E402


class Runs:
    def __init__(self, status="queued"):
        self.status, self.calls = status, []

    def get(self, run_id):
        return {"id": run_id, "status": self.status}

    def update(self, run_id, status, error=None):
        self.calls.append((status, error))


class Datasets:
    def list_files(self, mfid):
        return [{"mfid": "F1", "filename": "scan.zip", "storage_path": f"mf-storage-prod/{mfid}/_files/abc"}]


class Client:
    def __init__(self, status="queued"):
        self.postprocessing, self.datasets = Runs(status), Datasets()


class Channel:
    def __init__(self):
        self.acked, self.rejected = [], []

    def basic_ack(self, delivery_tag):
        self.acked.append(delivery_tag)

    def basic_reject(self, delivery_tag, requeue):
        self.rejected.append((delivery_tag, requeue))


class Method:
    delivery_tag = 5


BODY = json.dumps({"run_id": 9, "dataset_mfid": "MF1", "dsid": "MF1", "pipeline": "rga_analysis",
                   "parameters": {"a": 1}, "requested_by": "u1"}).encode()


@pytest.fixture
def run(tmp_path):
    (tmp_path / "MF1" / "_files").mkdir(parents=True)
    (tmp_path / "MF1" / "_files" / "abc").write_text("data")

    def run(pipeline, status="queued", queue="q"):
        PIPELINES["rga_analysis"] = pipeline
        config = load_config({"WORKER_KIND": "postprocessing", "CRUCIBLE_API_URL": "u", "CRUCIBLE_API_KEY": "k",
                              "RABBITMQ_HOST": "h", "RABBITMQ_PASSWORD": "pw", "QUEUE": queue,
                              "QUEUE_DECLARE": "passive", "WORK_DIR": str(tmp_path / "work"),
                              "STORAGE_MOUNTS": json.dumps({"mf-storage-prod": str(tmp_path)})})
        client, channel = Client(status), Channel()
        handler = postprocessing.Handler(config, client)
        handler(channel, Method(), None, BODY)
        run.capabilities = handler.capabilities()
        return client.postprocessing.calls, channel
    return run


def test_a_run_reports_running_then_completed_and_reads_files_through_the_context(run):
    seen = {}

    def pipeline(ctx):
        seen.update(parameters=ctx.parameters, data=ctx.local_file("scan.zip").read_text(), work=ctx.work_dir.is_dir())

    calls, channel = run(pipeline)
    assert calls == [("running", None), ("completed", None)]
    assert seen == {"parameters": {"a": 1}, "data": "data", "work": True}
    assert channel.acked == [5]


def test_a_failed_run_reports_a_truncated_error_and_is_dead_lettered(run):
    def pipeline(ctx):
        raise ValueError("x" * 5000)

    calls, channel = run(pipeline)
    assert calls[-1] == ("failed", "x" * postprocessing.MAX_ERROR)
    assert channel.rejected == [(5, False)]


def test_a_finished_run_is_acknowledged_without_running(run):
    calls, channel = run(lambda ctx: pytest.fail("ran"), status="completed")
    assert calls == [] and channel.acked == [5]


def test_a_pipeline_queue_advertises_and_runs_only_its_pipeline(run):
    PIPELINES["carrier_segmentation"] = lambda ctx: None
    calls, channel = run(lambda ctx: pytest.fail("ran"), queue="crucible.postprocessing.carrier-segmentation")
    assert run.capabilities == [{"name": "carrier_segmentation"}]
    assert calls[-1][0] == "failed" and channel.rejected == [(5, False)]
