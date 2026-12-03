import json
import logging
import os
import tempfile
from importlib.metadata import version
from pathlib import Path
from typing import Callable, Optional

import crucible_postprocessing
from crucible_postprocessing import RunContext, get_pipeline

from .config import Config
from .runtime import give_up
from .storage import ObjectStorage, local_name, resolve_path

logger = logging.getLogger(__name__)

FINISHED = ("completed", "failed")
QUEUE_PREFIX = "crucible.postprocessing."
MAX_ERROR = 4000


class Handler:
    """Handles one postprocessing run message; used as the RabbitMQ consumer callback.

    Message fields: run_id, dataset_mfid, pipeline, parameters and requested_by.
    """

    kind = "postprocessing"
    package = "crucible-postprocessing"

    def __init__(self, config: Config, client, storage: Optional[ObjectStorage] = None):
        self.config = config
        self.client = client
        self.storage = storage or ObjectStorage(config)
        # The queue crucible.postprocessing.<routing key> carries one pipeline, named as its key with _ for -.
        self.pipeline = (config.queue[len(QUEUE_PREFIX):].replace("-", "_")
                         if config.queue.startswith(QUEUE_PREFIX) else None)

    @property
    def package_version(self) -> str:
        return version(self.package)

    def capabilities(self) -> list:
        return [c for c in crucible_postprocessing.capabilities() if self.pipeline in (None, c["name"])]

    def __call__(self, ch, method, props, body) -> None:
        try:
            message = json.loads(body.decode("utf-8").strip())
            run_id = message["run_id"]
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError):
            logger.error(f"Unparseable message, giving up: {body[:200]!r}")
            give_up(ch, method, body, self.config)
            return
        if self._finished(run_id):
            logger.info(f"Run {run_id} already finished; acknowledging the redelivered job without running it")
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return
        if self.pipeline not in (None, message.get("pipeline")):
            self._fail(ch, method, body, run_id, f"Pipeline {message.get('pipeline')!r} reached the queue of {self.pipeline}")
            return
        pipeline = get_pipeline(message.get("pipeline"))
        if pipeline is None:
            self._fail(ch, method, body, run_id, f"Pipeline {message.get('pipeline')!r} is not installed on this worker")
            return
        message_id = getattr(props, "message_id", None)
        logger.info(f"Run {run_id}: {message['pipeline']} on {message['dataset_mfid']}"
                    f"{f' ({message_id})' if message_id else ''}")
        try:
            self.client.postprocessing.update(run_id, "running")
            os.makedirs(self.config.work_dir, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=self.config.work_dir) as scratch:
                work_dir = Path(scratch) / "run"
                work_dir.mkdir()
                pipeline(RunContext(run_id=run_id, dataset_mfid=message["dataset_mfid"], pipeline=message["pipeline"],
                                    parameters=message.get("parameters") or {},
                                    requested_by=message.get("requested_by"), client=self.client,
                                    work_dir=work_dir,
                                    local_file=self._local_file(message["dataset_mfid"], Path(scratch) / "files")))
        except Exception as err:
            logger.exception(f"Run {run_id} failed")
            self._fail(ch, method, body, run_id, str(err) or type(err).__name__)
            return
        self.client.postprocessing.update(run_id, "completed")
        logger.info(f"Run {run_id} completed")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    def _fail(self, ch, method, body, run_id, error: str) -> None:
        try:
            self.client.postprocessing.update(run_id, "failed", error=error[:MAX_ERROR])
        except Exception as err:
            logger.warning(f"Could not report run {run_id} as failed: {err}")
        give_up(ch, method, body, self.config)

    def _finished(self, run_id) -> bool:
        try:
            return self.client.postprocessing.get(run_id).get("status") in FINISHED
        except Exception as err:
            logger.warning(f"Could not look up run {run_id}, running it: {err}")
            return False

    def _local_file(self, dataset_mfid: str, downloads: Path) -> Callable[[str], Path]:
        """A dataset's file by name, as a local path: the mounted file, or a download kept until the run ends."""
        def local_file(file_name: str) -> Path:
            record = next((f for f in self.client.datasets.list_files(dataset_mfid) if f.get("filename") == file_name),
                          None)
            if record is None or not record.get("storage_path"):
                raise FileNotFoundError(f"{file_name} is not a stored file of dataset {dataset_mfid}")
            mounted, _ = resolve_path(record["storage_path"], self.config.storage_mounts)
            if mounted is not None:
                return Path(mounted)
            remote = self.storage.locate(record["storage_path"])
            if remote is None:
                raise FileNotFoundError(f"Cannot read {record['storage_path']}: no mount covers it and its bucket "
                                        f"is not in STORAGE_BUCKETS")
            target = downloads / record["mfid"] / local_name(file_name, remote[1])
            if not target.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
                self.storage.download(*remote, str(target))
            return target
        return local_file
