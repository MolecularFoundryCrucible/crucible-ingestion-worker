# Crucible worker

Runs the jobs a [Crucible](https://github.com/MolecularFoundryCrucible/crucible-api) server queues in RabbitMQ. One runtime serves two kinds of job, chosen by `WORKER_KIND`:

- **ingestion**: runs [crucible-ingestion](https://github.com/MolecularFoundryCrucible/crucible-ingestion) parsers on an uploaded file and writes its scientific metadata and thumbnails back through the API.
- **postprocessing**: runs a [crucible-postprocessing](https://github.com/MolecularFoundryCrucible/crucible-postprocessing) pipeline on a dataset and reports the run's status to the API.

Both kinds share the connection to the broker, acknowledgement after the work, dead-lettering, graceful shutdown, registration with the API and read access to storage. Everything a worker writes goes through the API; it only ever reads from storage.

```
request ──▶ Crucible API ──job──▶ RabbitMQ ──▶ worker ──reads──▶ file store
                ▲                                 │
                └──── results and status ─────────┘
```

A full quick start for a single-host installation is not written yet. This page covers the image, the configuration and how the worker reaches files. [docs/design.md](docs/design.md) explains the design, and [CHANGELOG.md](CHANGELOG.md) lists changes by release.

## Images

```
ghcr.io/molecularfoundrycrucible/crucible-worker-ingestion:X.Y.Z
ghcr.io/molecularfoundrycrucible/crucible-worker-postprocessing:X.Y.Z
```

Each release publishes both, tagged `X.Y.Z` and `X.Y`; each image sets `WORKER_KIND` and carries only its own library. The label `gov.lbl.crucible.ingestion.version` or `gov.lbl.crucible.postprocessing.version` gives the bundled library version, which the worker also logs at startup. Pin the image by digest in production. Releases before 0.7.0 were published as `crucible-ingestion-worker`.

The image runs as uid 10001. It works on a read-only root filesystem as long as `/tmp` is writable, and `/tmp` (or `WORK_DIR`) needs room for the largest file the worker downloads.

## How the worker reaches files

An ingestion job names its file as `bucket/key`; a pipeline asks for a dataset's file by name, and the worker looks up its `bucket/key` in the API. For each file the worker uses the first of these that applies:

1. **A mounted directory.** `STORAGE_MOUNTS` maps the bucket to a directory where the deployment mounts it (the Cloud Storage FUSE driver on GKE, the Mountpoint for Amazon S3 driver, or a host mount). The worker reads the file in place.
2. **The store directly.** `STORAGE_BACKEND` is `gcs` or `s3` and the bucket is listed in `STORAGE_BUCKETS`. The worker downloads the file to `WORK_DIR` under its original name and deletes it after the job. Google Cloud Storage uses Application Default Credentials (Workload Identity on GKE). An S3-compatible store uses `S3_ENDPOINT_URL` and a key, or the platform's credentials when no key is given.

A file in any other bucket is refused: ingestion reports it as `file not found`, after retrying a missing file with backoff, and a pipeline fails. A storage error such as a wrong key ends the job as `failed`.

## Configuration

Configuration comes only from environment variables. Each secret is given exactly one way: as the variable itself, as `<NAME>_FILE` with the path of a file holding it (Docker and Kubernetes secrets), or as `<NAME>_VERSION` with a Google Secret Manager version path.

| Variable | Default | Purpose |
| --- | --- | --- |
| `WORKER_KIND` | set by the image | `ingestion` or `postprocessing` |
| `CRUCIBLE_API_URL` | required | API base URL, for example `https://crucible.example.org/api/v3` |
| `CRUCIBLE_API_KEY` | required, secret | API key the worker acts as |
| `RABBITMQ_HOST` | required | Broker host |
| `RABBITMQ_PORT` | `5672` | Broker port |
| `RABBITMQ_USER` | `guest` | Broker user |
| `RABBITMQ_PASSWORD` | required, secret | Broker password |
| `RABBITMQ_VHOST` | `/` | Broker virtual host |
| `RABBITMQ_HEARTBEAT` | `60` | Connection heartbeat, in seconds |
| `QUEUE` | required | Queue to consume, for example `crucible.ingestion.small` or `crucible.postprocessing.rga-analysis` |
| `QUEUE_DECLARE` | `declare` | `passive` to use queues the broker's definitions declare (see Queues); `declare` creates transient queues, which RabbitMQ 4 refuses |
| `FAILED_QUEUE` | `<QUEUE>-failed` | Where failed jobs are copied; `declare` only |
| `NOT_SUPPORTED_QUEUE` | `not-supported` | Where unsupported files are copied, empty to turn off; ingestion and `declare` only |
| `PREFETCH_COUNT` | `1` | Jobs held at once |
| `STORAGE_MOUNTS` | empty | JSON object of bucket to directory, for example `{"crucible-files": "/mnt/files"}` |
| `STORAGE_EXISTS_CHECK` | empty | `gcs` to confirm a mounted file in GCS when the mount's listing may be stale |
| `STORAGE_BACKEND` | empty | `gcs` or `s3` to read files straight from the store |
| `STORAGE_BUCKETS` | required with a backend | Comma-separated buckets the worker may read directly |
| `S3_ENDPOINT_URL` | empty | S3-compatible endpoint, for example `http://seaweedfs:8333`; empty for AWS |
| `S3_REGION` | `us-east-1` | S3 region |
| `S3_ACCESS_KEY_ID` | empty, secret | S3 key ID, given together with the secret key |
| `S3_SECRET_ACCESS_KEY` | empty, secret | S3 secret key |
| `WORK_DIR` | `/tmp/work` | Where downloaded files and a pipeline's scratch directory are kept during a job |
| `SHUTDOWN_TIMEOUT` | `25` | Seconds a running job may finish after SIGTERM |
| `HEALTH_FILE` | `/tmp/worker-alive` | File touched while connected; empty to turn off |
| `HEALTH_INTERVAL` | `15` | Seconds between touches |
| `LOG_LEVEL` | `INFO` | Log level |

## Queues

The broker's topology comes from RabbitMQ definitions that each component ships in its image under `/usr/share/crucible/rabbitmq/`. Each worker image ships its own file:

- [`50-crucible-worker-ingestion.json`](rabbitmq/50-crucible-worker-ingestion.json) declares the quorum queues `crucible.ingestion.{small,medium,large}`, bound to the API's `crucible.ingestion` exchange by size tier, their dead-letter queues `crucible.ingestion.<tier>.failed`, and the exchange `crucible.ingestion.dlx` that routes to them.
- [`50-crucible-worker-postprocessing.json`](rabbitmq/50-crucible-worker-postprocessing.json) declares the same for pipelines: `crucible.postprocessing.<key>` bound to `crucible.postprocessing` by the pipeline's routing key (`carrier-segmentation`, `insitu-aggregation`, `rga-analysis`, `mosaic-stitch`), `crucible.postprocessing.<key>.failed`, and `crucible.postprocessing.dlx`.

Both need crucible-api's `10-crucible-api.json` loaded first, and the deployment's own definitions (vhost, users, policies) before both: RabbitMQ imports a definitions directory one file at a time in name order.

With `QUEUE_DECLARE=passive` the worker only checks that `QUEUE` exists, and exits with an error if it does not. A job that fails is reported to the API and rejected, and the broker dead-letters it with its original properties. The deployment's policy sets the rest, for example for ingestion:

```
rabbitmqctl set_policy --apply-to queues ingestion '^crucible\.ingestion\.(small|medium|large)$' \
  '{"dead-letter-exchange": "crucible.ingestion.dlx", "delivery-limit": 50,
    "dead-letter-strategy": "at-least-once", "overflow": "reject-publish"}'
```

Set the delivery limit explicitly, since RabbitMQ 4 defaults it to 20. It counts deliveries that end without an acknowledgement, such as a worker crashing on a message, so a message that keeps killing workers is dead-lettered; on RabbitMQ 4.4 the worker's own returns of a job meant for another worker (at most 30 per worker) do not count. Set `consumer_timeout` longer than the slowest job, since a job is acknowledged only when it ends.

A passive check of a missing queue fails with 404, or with 403 when the user has no configure permission, as a least-privilege worker user should not; the worker reports both as a missing or unreadable queue.

With `QUEUE_DECLARE=declare`, the default for brokers that predate these definitions, the worker declares `QUEUE`, `FAILED_QUEUE` and `NOT_SUPPORTED_QUEUE` as transient queues and copies failed jobs itself.

## Registration with the API

The worker tells the API what it can run, so the API offers only what live workers can do. At startup it sends `PUT /workers/{hostname}` with its kind, its library's `capabilities()` (the selectable ingestors, or the installed pipelines), the buckets it reads (`STORAGE_BUCKETS` and `STORAGE_MOUNTS`) and both versions, renews it every `heartbeat_seconds` the API returns (150 s by default), and sends `DELETE` (up to 3 tries) as soon as it is asked to stop. The API forgets a worker 10 minutes after its last renewal. The hostname is the worker id: the pod name on Kubernetes; set a distinct `hostname:` per container elsewhere if they could collide.

`CRUCIBLE_API_KEY` must belong to a service account for the API to accept the registration, and for a postprocessing worker one with the platform admin role. Jobs never depend on it: an API without the endpoint (404 or 405) is retried quietly, any other refusal is logged once as a warning, and metadata the API ignored is logged once.

An ingestion job naming an ingestor this worker lacks, while another live worker offers it (during a rollout, for example), goes back to the queue after 10 s, up to 30 times per worker. When no live worker offers it, or no other worker takes it by then, the worker runs the job as before.

## Postprocessing runs

A postprocessing job carries a `run_id`, a dataset and a pipeline name. The worker skips a run the API already reports as finished, so a redelivered message runs at most once more while its run is still open, and pipelines are written to be safe to repeat. It reports the run as `running`, calls the pipeline from crucible-postprocessing with the run's parameters, a scratch directory and access to the dataset's files, then reports `completed`; an exception reports `failed` with its message, cut to 4000 characters, and dead-letters the job. A pipeline that is not installed in the image fails the same way. A worker on `crucible.postprocessing.<key>` registers and runs only the pipeline named by that key, with `_` for `-`, so one image serves a Deployment per pipeline, each sized for its pipeline; a message for another pipeline fails.

## Running

One ingestion worker against an existing API and RabbitMQ, reading an S3-compatible store with keys from files:

```
docker run -d --name crucible-worker-ingestion \
  -e CRUCIBLE_API_URL=https://crucible.example.org/api/v3 \
  -e CRUCIBLE_API_KEY_FILE=/run/secrets/api_key \
  -e RABBITMQ_HOST=rabbitmq.example.org \
  -e RABBITMQ_USER=ingestion \
  -e RABBITMQ_PASSWORD_FILE=/run/secrets/rabbitmq_password \
  -e QUEUE=crucible.ingestion.small \
  -e QUEUE_DECLARE=passive \
  -e STORAGE_BACKEND=s3 \
  -e STORAGE_BUCKETS=crucible-files \
  -e S3_ENDPOINT_URL=https://s3.example.org \
  -e S3_ACCESS_KEY_ID_FILE=/run/secrets/s3_access_key_id \
  -e S3_SECRET_ACCESS_KEY_FILE=/run/secrets/s3_secret_access_key \
  -v "$PWD/secrets:/run/secrets:ro" \
  --restart unless-stopped \
  ghcr.io/molecularfoundrycrucible/crucible-worker-ingestion:X.Y.Z
```

The worker exits when it loses the broker, so run it under something that restarts it (`--restart unless-stopped`, or a Kubernetes Deployment).

On Kubernetes, check liveness with the heartbeat file's age, which needs no extra binaries:

```
livenessProbe:
  exec:
    command: ["sh", "-c", "test $(( $(date +%s) - $(stat -c %Y /tmp/worker-alive) )) -lt 120"]
  initialDelaySeconds: 60
  periodSeconds: 30
```

Give the pod a termination grace period longer than `SHUTDOWN_TIMEOUT`, and longer than the slowest job you want to finish rather than redeliver.

## Development

```
uv sync --all-extras
uv run pytest
```

`docker build --target ingestion .` or `--target postprocessing` builds one image. `CRUCIBLE_INGESTION_SPEC` builds the ingestion image against another crucible-ingestion, such as a pre-release or a branch: `docker build --target ingestion --build-arg CRUCIBLE_INGESTION_SPEC=crucible-ingestion==0.3.0a1 .`. Releases are built from `uv.lock`; [docs/releasing.md](docs/releasing.md) covers the changelog and cutting a release.
