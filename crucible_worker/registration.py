import logging
import socket
import threading
import time
from importlib.metadata import version
from typing import Optional

import requests

logger = logging.getLogger(__name__)

DEFAULT_HEARTBEAT = 150
REQUEST_TIMEOUT = 5
DEREGISTER_TIMEOUT = 3
DEREGISTER_BACKOFF = (0.5, 1)


def registration_body(config, handler) -> dict:
    body = {"kind": handler.kind,
            "capabilities": handler.capabilities(),
            "buckets": sorted(set(config.storage_buckets) | set(config.storage_mounts)),
            "worker_version": version("crucible-worker"),
            "package_version": handler.package_version}
    if config.deployment:
        body.update(deployment=config.deployment, scales_to_zero=config.scales_to_zero)
    return body


class Registration:
    """Registers what this worker can run with the API (PUT /workers/{worker_id}) and renews the
    registration every heartbeat_seconds the API asks for, until stopped. Jobs never depend
    on it: a refused or failed call is logged and tried again at the next heartbeat."""

    def __init__(self, config, body: dict, worker_id: Optional[str] = None, session=None):
        self.url = f"{config.api_url.rstrip('/')}/workers/{worker_id or socket.gethostname()}"
        self.body = body
        self.session = session or requests.Session()
        self.session.headers["Authorization"] = f"Bearer {config.api_key}"
        self.stopped = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.stopper: Optional[threading.Thread] = None
        self.lock = threading.Lock()
        self.last_status = None
        self.reported_ignored = False
        self.accepted = False

    def register(self) -> float:
        """One registration call; returns the seconds until the next."""
        try:
            response = self.session.put(self.url, json=self.body, timeout=REQUEST_TIMEOUT)
            status = response.status_code
            if not response.ok:
                self._log_refusal(status, response.text[:200])
                return DEFAULT_HEARTBEAT
            self.accepted = True
            data = response.json()
            heartbeat = data.get("heartbeat_seconds") or DEFAULT_HEARTBEAT
            ignored = data.get("ignored") or []
        except Exception as err:
            self._log_refusal(type(err).__name__, str(err)[:200])
            return DEFAULT_HEARTBEAT
        if self.last_status != status:
            logger.info(f"Registered with the API as {self.url.rsplit('/', 1)[1]} "
                        f"({len(self.body['capabilities'])} {self.body['kind']} capabilities)")
        self.last_status = status
        if not self.reported_ignored:
            for item in ignored:
                logger.warning(f"The API ignored {item.get('field')} of {item.get('name')}: {item.get('reason')}")
            self.reported_ignored = True
        return heartbeat

    def _log_refusal(self, status, detail: str) -> None:
        if status == self.last_status:
            return
        self.last_status = status
        # 404 and 405 mean an API without worker registration; anything else is worth a look.
        level = logging.DEBUG if status in (404, 405) else logging.WARNING
        hint = ""
        if status == 403:
            role = " with the platform admin role" if self.body.get("kind") == "postprocessing" else ""
            hint = f"; CRUCIBLE_API_KEY must belong to a service account{role}"
        logger.log(level, f"Worker registration not accepted ({status}): {detail}{hint}")

    def _run(self) -> None:
        while not self.stopped.is_set():
            self.stopped.wait(self.register())

    def start(self) -> None:
        self.thread = threading.Thread(target=self._run, name="registration", daemon=True)
        self.thread.start()

    def stop(self) -> threading.Thread:
        """Deregisters in a thread, so a signal handler can call it; later calls return the same thread."""
        with self.lock:
            if self.stopper is None:
                self.stopper = threading.Thread(target=self._deregister, name="deregistration", daemon=True)
                self.stopper.start()
        return self.stopper

    def _deregister(self) -> None:
        self.stopped.set()
        if self.thread is not None:
            # Waiting out a PUT in flight keeps it from landing after the DELETE and registering a stopped worker.
            self.thread.join(timeout=REQUEST_TIMEOUT + 1)
        # Kept within the shutdown grace period: an API rollout can drop a single attempt.
        for delay in (*DEREGISTER_BACKOFF, None):
            try:
                response = self.session.delete(self.url, timeout=DEREGISTER_TIMEOUT)
                if response.ok or response.status_code == 404:
                    return
                error = f"{response.status_code} {response.text[:200]}"
            except Exception as err:
                error = f"{type(err).__name__}: {str(err)[:200]}"
            if delay is not None:
                time.sleep(delay)
        logger.warning(f"Deregistration failed ({error}); the API expires the registration within 10 minutes")
