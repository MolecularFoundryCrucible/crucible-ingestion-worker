# Crucible worker

Consumes jobs a [Crucible API](https://github.com/MolecularFoundryCrucible/crucible-api) queues in RabbitMQ. `WORKER_KIND` selects the job:

- `ingestion` runs [crucible-ingestion](https://github.com/MolecularFoundryCrucible/crucible-ingestion) parsers on an uploaded file.
- `postprocessing` runs a [crucible-postprocessing](https://github.com/MolecularFoundryCrucible/crucible-postprocessing) pipeline on a dataset.

The worker reads files from storage and writes results only through the API. Running it: [docs/operations.md](docs/operations.md). Design: [docs/design.md](docs/design.md). Changes: [CHANGELOG.md](CHANGELOG.md).

## Images

`ghcr.io/molecularfoundrycrucible/crucible-worker-ingestion` and `ghcr.io/molecularfoundrycrucible/crucible-worker-postprocessing`, tagged `X.Y.Z` and `X.Y`. Pin by digest. Releases before 0.7.0 were `crucible-ingestion-worker`. The images run as uid 10001 and need a writable `WORK_DIR` large enough for the largest downloaded file; `/work` is an empty directory for a volume.

## Configuration

Environment variables only. A secret can also be given as `<NAME>_FILE` (path to a file) or `<NAME>_VERSION` (Google Secret Manager version).

| Variable | Default | Purpose |
| --- | --- | --- |
| `WORKER_KIND` | set by image | `ingestion` or `postprocessing` |
| `WORKER_DEPLOYMENT` | empty | Deployment the worker registers under |
| `WORKER_SCALES_TO_ZERO` | `false` | `true` if the deployment scales to zero replicas |
| `CRUCIBLE_API_URL` | required | API base URL |
| `CRUCIBLE_API_KEY` | required, secret | Service account key; admin role for postprocessing |
| `RABBITMQ_HOST` | required | Broker host |
| `RABBITMQ_PORT` | `5672` | Broker port |
| `RABBITMQ_USER` | `guest` | Broker user |
| `RABBITMQ_PASSWORD` | required, secret | Broker password |
| `RABBITMQ_VHOST` | `/` | Virtual host |
| `RABBITMQ_HEARTBEAT` | `60` | Heartbeat, seconds |
| `QUEUE` | required | Queue to consume |
| `QUEUE_DECLARE` | `declare` | `passive` to use queues from the broker definitions |
| `FAILED_QUEUE` | `<QUEUE>-failed` | Failed jobs, `declare` only |
| `NOT_SUPPORTED_QUEUE` | `not-supported` | Unsupported files, ingestion and `declare` only |
| `PREFETCH_COUNT` | `1` | Jobs held at once |
| `STORAGE_MOUNTS` | empty | JSON map of bucket to mounted directory |
| `STORAGE_EXISTS_CHECK` | empty | `gcs` to confirm mounted files in GCS |
| `STORAGE_BACKEND` | empty | `gcs` or `s3` to download files directly |
| `STORAGE_BUCKETS` | required with a backend | Buckets readable directly, comma-separated |
| `S3_ENDPOINT_URL` | empty | S3-compatible endpoint; empty for AWS |
| `S3_REGION` | `us-east-1` | S3 region |
| `S3_ACCESS_KEY_ID` | empty, secret | S3 key ID |
| `S3_SECRET_ACCESS_KEY` | empty, secret | S3 secret key |
| `WORK_DIR` | `/tmp/work` | Downloads and pipeline scratch space |
| `SHUTDOWN_TIMEOUT` | `25` | Seconds a job may finish after SIGTERM |
| `HEALTH_FILE` | `/tmp/worker-alive` | Touched while connected; empty to disable |
| `HEALTH_INTERVAL` | `15` | Seconds between touches |
| `LOG_LEVEL` | `INFO` | Log level |

A file is read from a mount in `STORAGE_MOUNTS` if one covers its bucket, otherwise downloaded when its bucket is in `STORAGE_BUCKETS`, otherwise refused.

## Queues

Each image ships RabbitMQ definitions for its quorum queues and dead-lettering under `/usr/share/crucible/rabbitmq/` ([ingestion](rabbitmq/50-crucible-worker-ingestion.json), [postprocessing](rabbitmq/50-crucible-worker-postprocessing.json)). Load them after crucible-api's and set `QUEUE_DECLARE=passive`; [docs/operations.md](docs/operations.md#queues) has the policy to apply.

## Running

```
docker run -d --restart unless-stopped \
  -e CRUCIBLE_API_URL=https://crucible.example.org/api/v3 \
  -e CRUCIBLE_API_KEY_FILE=/run/secrets/api_key \
  -e RABBITMQ_HOST=rabbitmq.example.org \
  -e RABBITMQ_PASSWORD_FILE=/run/secrets/rabbitmq_password \
  -e QUEUE=crucible.ingestion.small -e QUEUE_DECLARE=passive \
  -e STORAGE_BACKEND=s3 -e STORAGE_BUCKETS=crucible-files \
  -v "$PWD/secrets:/run/secrets:ro" \
  ghcr.io/molecularfoundrycrucible/crucible-worker-ingestion:X.Y.Z
```

The worker exits when it loses the broker; run it under a restart policy. For Kubernetes, see [docs/operations.md](docs/operations.md#kubernetes).

## Development

```
uv sync --all-extras
uv run pytest
docker build --target ingestion .   # or --target postprocessing
```

Releasing: [docs/releasing.md](docs/releasing.md).
