import json
import logging
import os
import tempfile
import time
from contextlib import contextmanager
from importlib.metadata import version
from typing import Callable, Iterable, Iterator, Optional, Tuple

import requests

from crucible_ingestion import data_ingestion, set_client
from crucible_ingestion.ingestors.registry import SELECTABLE, capabilities
from crucible_ingestion.utils import get_ingestion_githash

from .config import Config
from .runtime import give_up
from .storage import ObjectStorage, file_exists, local_name, resolve_path

logger = logging.getLogger(__name__)

MAX_FILE_RETRIES = 5
MAX_INGEST_RETRIES = 5
REQUEUE_DELAY = 10
MAX_REQUEUES = 30

def ingestion_version() -> str:
    """The crucible-ingestion commit for a git install, else its package version."""
    return get_ingestion_githash() or version("crucible-ingestion")


class Handler:
    """Handles one ingestion job message; used as the RabbitMQ consumer callback.

    Message fields: filename (storage path), reqid (ingestion request), dsid
    (dataset), ingestion_class, and optionally file_name and storage_generation.
    """

    def __init__(self, config: Config, client, sleep: Callable[[float], None] = time.sleep,
                 storage: Optional[ObjectStorage] = None,
                 live_ingestors: Optional[Callable[[], Iterable[str]]] = None):
        self.config = config
        self.client = client
        self.sleep = sleep
        self.storage = storage or ObjectStorage(config)
        self.version = ingestion_version()
        self.live_ingestors = live_ingestors or self._fetch_live_ingestors
        self.requeues: dict = {}
        set_client(client)

    kind = "ingestion"
    package = "crucible-ingestion"

    @property
    def package_version(self) -> str:
        return version(self.package)

    def capabilities(self) -> list:
        return capabilities()

    def __call__(self, ch, method, props, body) -> None:
        try:
            message = json.loads(body.decode("utf-8").strip())
        except (UnicodeDecodeError, json.JSONDecodeError):
            logger.error(f"Unparseable message, giving up: {body[:200]!r}")
            give_up(ch, method, body, self.config)
            return
        reqid = message["reqid"]
        if self._already_complete(reqid):
            logger.info(f"Request {reqid} is already complete; acknowledging the redelivered job without running it")
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return
        requested = message.get("ingestion_class")
        if requested and requested not in SELECTABLE:
            running = self._running_ingestors()
            count = self.requeues.get(reqid, 0)
            if running is not None and requested in running and count < MAX_REQUEUES:
                if count == 0:
                    logger.warning(f"Request {reqid} asks for {requested}, which this worker lacks but another running "
                                   f"worker offers; returning it to the queue")
                self.requeues[reqid] = count + 1
                self.sleep(REQUEUE_DELAY)
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                return
            self.requeues.pop(reqid, None)
            if running is not None:
                logger.error(f"Request {reqid} asks for {requested}, which this worker lacks and no other worker took; "
                             f"failing it")
                self.client.ingestions.update(reqid, "failed", ingestion_githash=self.version)
                give_up(ch, method, body, self.config)
                return
        local_path, bucket = resolve_path(message["filename"], self.config.storage_mounts)
        remote = self.storage.locate(message["filename"]) if local_path is None else None
        if local_path is None and remote is None:
            logger.error(f"Cannot resolve {message['filename']}: no mount covers it and its bucket is not in STORAGE_BUCKETS")
            self.client.ingestions.update(reqid, status="file not found")
            give_up(ch, method, body, self.config)
            return

        message_id = getattr(props, "message_id", None)
        logger.info(f"received message {message}{f' ({message_id})' if message_id else ''} .. starting processing")
        self.client.ingestions.update(reqid, status="started", ingestion_githash=self.version)

        ingestion_class = None
        try:
            for attempt in range(1, MAX_FILE_RETRIES + 1):
                if remote:
                    found = self.storage.exists(*remote)
                else:
                    found = file_exists(local_path, bucket, self.config.storage_mounts, self.config.storage_exists_check)
                if found:
                    break
                if attempt < MAX_FILE_RETRIES:
                    logger.warning(f"[x] File not found, retry {attempt}/{MAX_FILE_RETRIES} for {body}")
                    self.sleep(2 ** attempt)
                else:
                    logger.error(f"[x] Received {body} but file not found after {MAX_FILE_RETRIES} attempts")
                    self.client.ingestions.update(reqid, status="file not found")
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    return

            with self._local_copy(message, local_path, remote) as path:
                for attempt in range(1, MAX_INGEST_RETRIES + 1):
                    try:
                        ds, ingestion_class, supported = data_ingestion(dataset_to_process=path,
                                                                        dsid=message["dsid"],
                                                                        ingestion_class=message["ingestion_class"],
                                                                        include_file=False,
                                                                        file_name=message.get("file_name"))
                        break
                    except requests.exceptions.HTTPError as err:
                        not_found = err.response is not None and err.response.status_code == 404
                        if not_found and attempt < MAX_INGEST_RETRIES:
                            logger.warning(f"[x] Dataset not yet visible, retry {attempt}/{MAX_INGEST_RETRIES}: {err}")
                            self.sleep(2 ** attempt)
                            continue
                        raise

            if not supported:
                self.client.ingestions.update(reqid, status="not supported", ingestion_githash=self.version)
                if self.config.not_supported_queue and self.config.queue_declare != "passive":
                    ch.basic_publish(exchange="", routing_key=self.config.not_supported_queue, body=json.dumps(message))
                logger.warning(f"[x] Received {body} and was not a supported file type - skipping")
            else:
                self.client.ingestions.update(reqid, status="complete", ingestion_githash=self.version,
                                              ingestion_class=ingestion_class)
                logger.info(f"[x] Received {body} and ingested with id: {ds['unique_id']}")
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as err:
            logger.error(f"[x] Received {body} but failed with error {err}")
            self.client.ingestions.update(reqid, "failed", ingestion_githash=self.version, ingestion_class=ingestion_class)
            give_up(ch, method, body, self.config)

    def _running_ingestors(self) -> Optional[set]:
        """The ingestors running workers offer, or None from an API that cannot say (the job then runs here)."""
        try:
            return set(self.live_ingestors())
        except Exception as err:
            logger.debug(f"Could not read the running ingestors: {err}")
            return None

    def _fetch_live_ingestors(self) -> list:
        response = requests.get(f"{self.config.api_url.rstrip('/')}/ingestors/details", timeout=10,
                                headers={"Authorization": f"Bearer {self.config.api_key}"})
        response.raise_for_status()
        # Before API 4.3.0 every listed ingestor had a live worker and items carried no "running".
        return [item["name"] for item in response.json() if item.get("running", True)]

    def _already_complete(self, reqid) -> bool:
        """Only a completed run has side effects worth guarding against (thumbnails are added again);
        other statuses may be retried on purpose."""
        try:
            return self.client.ingestions.get(reqid).get("status") == "complete"
        except Exception as err:
            logger.warning(f"Could not look up request {reqid}, running it: {err}")
            return False

    @contextmanager
    def _local_copy(self, message: dict, local_path: Optional[str], remote: Optional[Tuple[str, str]]) -> Iterator[str]:
        """The file as a local path: the mounted path, or a download that is deleted after the job."""
        if remote is None:
            yield local_path
            return
        os.makedirs(self.config.work_dir, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.config.work_dir) as scratch:
            path = os.path.join(scratch, local_name(message.get("file_name"), remote[1]))
            self.storage.download(*remote, path)
            yield path

