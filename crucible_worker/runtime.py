import functools
import importlib
import logging
import os
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Callable, Optional

from .config import Config, load_config
from .registration import Registration, registration_body

logger = logging.getLogger(__name__)

HANDLERS = {"ingestion": "crucible_worker.ingestion", "postprocessing": "crucible_worker.postprocessing"}


def give_up(ch, method, body: bytes, config: Config) -> None:
    """Ends a job that cannot succeed. With passive queues the message is rejected and the broker
    dead-letters it, keeping its properties; otherwise it is copied to FAILED_QUEUE."""
    if config.queue_declare == "passive":
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
    else:
        ch.basic_publish(exchange="", routing_key=config.failed_queue, body=body)
        ch.basic_ack(delivery_tag=method.delivery_tag)



class ThreadSafeChannel:
    """Channel calls made from a job thread, run on the connection's thread in order."""

    def __init__(self, connection, channel):
        self._connection = connection
        self._channel = channel

    def basic_publish(self, exchange, routing_key, body) -> None:
        self._connection.add_callback_threadsafe(
            functools.partial(self._channel.basic_publish, exchange=exchange, routing_key=routing_key, body=body))

    def basic_ack(self, delivery_tag) -> None:
        self._connection.add_callback_threadsafe(functools.partial(self._channel.basic_ack, delivery_tag=delivery_tag))

    def basic_nack(self, delivery_tag, requeue) -> None:
        self._connection.add_callback_threadsafe(
            functools.partial(self._channel.basic_nack, delivery_tag=delivery_tag, requeue=requeue))

    def basic_reject(self, delivery_tag, requeue) -> None:
        self._connection.add_callback_threadsafe(
            functools.partial(self._channel.basic_reject, delivery_tag=delivery_tag, requeue=requeue))


class Consumer:
    """Runs each job in a thread so the connection keeps serving heartbeats, and
    drains the running job on shutdown."""

    def __init__(self, connection, channel, handler: Callable, config: Config,
                 clock: Callable[[], float] = time.monotonic):
        self.connection = connection
        self.channel = channel
        self.handler = handler
        self.config = config
        self.clock = clock
        self.job: Optional[threading.Thread] = None
        self.stopping = False

    def on_message(self, ch, method, props, body) -> None:
        proxy = ThreadSafeChannel(self.connection, ch)
        self.job = threading.Thread(target=self._run, args=(proxy, method, props, body), name="job", daemon=True)
        self.job.start()

    def _run(self, proxy, method, props, body) -> None:
        try:
            self.handler(proxy, method, props, body)
        except Exception:
            logger.exception("Unhandled error, giving up on the message")
            give_up(proxy, method, body, self.config)

    def _beat(self) -> None:
        if self.config.health_file:
            Path(self.config.health_file).touch()
        self.connection.call_later(self.config.health_interval, self._beat)

    def request_stop(self, *_) -> None:
        if not self.stopping:
            self.stopping = True
            logger.info("Shutdown requested; no new jobs, finishing the current one")
            self.connection.add_callback_threadsafe(self.channel.stop_consuming)

    def run(self) -> None:
        self._beat()
        self.channel.basic_consume(queue=self.config.queue, auto_ack=False, on_message_callback=self.on_message)
        self.channel.start_consuming()
        deadline = self.clock() + self.config.shutdown_timeout
        while self.job is not None and self.job.is_alive() and self.clock() < deadline:
            self.connection.process_data_events(time_limit=1)
        self.connection.process_data_events(time_limit=0)
        if self.job is not None and self.job.is_alive():
            logger.warning(f"Job still running after {self.config.shutdown_timeout}s; it will be redelivered")
        self.connection.close()


class QueueMissing(RuntimeError):
    pass


def connect(config: Config):
    import pika

    parameters = pika.ConnectionParameters(host=config.rabbitmq_host,
                                           port=config.rabbitmq_port,
                                           virtual_host=config.rabbitmq_vhost,
                                           credentials=pika.PlainCredentials(config.rabbitmq_user,
                                                                             config.rabbitmq_password),
                                           heartbeat=config.rabbitmq_heartbeat)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    if config.queue_declare == "passive":
        try:
            channel.queue_declare(queue=config.queue, passive=True)
        except pika.exceptions.ChannelClosedByBroker as err:
            connection.close()
            # A user without configure permission gets 403, not 404, for a queue that does not exist.
            raise QueueMissing(f"Queue {config.queue} is missing, or {config.rabbitmq_user} may not read it "
                               f"({err.reply_code} {err.reply_text}); load the definitions that declare it "
                               f"and grant read on it, or set QUEUE_DECLARE=declare") from None
        return connection, channel
    for queue in (config.queue, config.failed_queue, config.not_supported_queue):
        if queue:
            channel.queue_declare(queue=queue)
    return connection, channel



def register(config, handler, session=None) -> int:
    """Declares the deployment's capabilities once, without consuming, for a deployment at zero replicas."""
    if not config.deployment:
        logger.error("WORKER_DEPLOYMENT is required to register a deployment")
        return 1
    registration = Registration(config, registration_body(config, handler), session=session)
    registration.register()
    registration.stop().join()
    return 0 if registration.accepted else 1


def main(env=os.environ, argv=None) -> None:
    from crucible import CrucibleClient

    argv = sys.argv[1:] if argv is None else argv
    if argv not in ([], ["register"]):
        raise SystemExit(f"Usage: python -m crucible_worker [register]; got {' '.join(argv)}")
    config = load_config(env)
    logging.basicConfig(level=config.log_level)
    client = CrucibleClient(api_url=config.api_url, api_key=config.api_key)
    handler = importlib.import_module(HANDLERS[config.worker_kind]).Handler(config, client)
    if argv == ["register"]:
        raise SystemExit(register(config, handler))
    try:
        connection, channel = connect(config)
    except QueueMissing as err:
        logger.error(str(err))
        raise SystemExit(1) from None
    channel.basic_qos(prefetch_count=config.prefetch_count)
    consumer = Consumer(connection, channel, handler, config)
    try:
        registration = Registration(config, registration_body(config, handler))
        registration.start()
    except Exception as err:
        registration = None
        logger.warning(f"Not registering with the API: {err}")

    def stop(*_) -> None:
        consumer.request_stop()
        # Deregistering now, not after the drain, keeps the retries inside the pod's grace period.
        if registration is not None:
            registration.stop()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    logger.info(f"[*] Waiting for messages on {config.queue} ({handler.package} {handler.package_version})")
    try:
        consumer.run()
    finally:
        if registration is not None:
            registration.stop().join()
