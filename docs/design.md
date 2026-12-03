# Design

Why the worker is built the way it is. How to run it: [operations.md](operations.md).

## Scope

The worker runs the jobs a Crucible API queues in RabbitMQ: ingestion (a crucible-ingestion parser on an uploaded file) and postprocessing (a crucible-postprocessing pipeline on a dataset). It is a generic component of any Crucible deployment, on any storage the API supports, on one Docker host or on Kubernetes. Site configuration, the Molecular Foundry's included, lives in each site's deployment, never here.

Out of scope: the job contract (the API owns it), RabbitMQ itself, a Helm chart, and a shared runtime library.

## Layout

- `runtime.py`: connection, queue check, consume loop, acknowledgement, dead-lettering, health file, shutdown.
- `registration.py`, `storage.py`, `config.py`: shared by both kinds.
- `ingestion.py`, `postprocessing.py`: one `Handler` per kind, chosen by `WORKER_KIND`.

Each image installs one handler's library as an extra, so the two libraries never share an environment. Libraries do the work and never touch the broker.

## Decisions

**Messaging.** Each job runs in a thread so the connection keeps sending heartbeats; a long job inside the callback would let the broker drop the connection and redeliver the message mid-job (pika issue #418). The worker acknowledges only after the final status reaches the API, and holds one job at a time (`prefetch_count=1`) so idle replicas get the next one.

**Queues.** Quorum queues with a delivery limit and at-least-once dead-lettering, so a message that keeps crashing workers is parked instead of looping. Topology comes from definitions each component ships (the API its exchanges, the worker its queues), tunables from deployment policies, and the worker declares passively. The queue names are new so a broker can cut over beside the old classic queues, whose type cannot change in place.

**One queue per process.** Each Deployment consumes one queue: ingestion tiers differ only in queue and resources, and each pipeline gets its own Deployment sized for it. A postprocessing worker advertises and runs only its queue's pipeline.

**Redelivery.** A job can run twice. The worker skips an ingestion request already `complete` or `failed` and a postprocessing run already `completed` or `failed`, so work the API retired never runs. Pipelines must be safe to repeat; crucible-ingestion is partly so (child datasets and metadata are de-duplicated, thumbnails are not).

**Storage.** The worker never writes to storage. It reads a mounted directory in place, or downloads from GCS or S3 under its own identity. Direct reads use `obstore`, one compiled library for both stores; `gcsfs`, `s3fs` and boto3 were rejected because botocore pins `python-dateutil` below 3, which would downgrade the parsers' environment. Credentials may reach more than a mount does, so direct reads are limited to `STORAGE_BUCKETS`.

**Configuration.** Environment variables only, with each secret given as a value, a file or a Google Secret Manager version. No bucket, secret or host of any site is in the code.

**Registration.** The worker registers what it can run (`PUT /workers/{hostname}`), so the API lists only what live workers offer. It is advisory: jobs never wait on it.

**Images.** The tag is the worker's version; the bundled library's version is a label and is logged at startup. Builds install the library locked in `uv.lock`, so a tag is reproducible. Library updates are reviewed Dependabot bumps. There is no `:latest`; deployments pin a digest.

## Postprocessing interface

crucible-postprocessing provides:

- `capabilities()`: the installed pipelines, as `{name, description, parameters_schema}`.
- `get_pipeline(name)`: the pipeline callable, or `None`.
- `RunContext`: the run id, dataset, pipeline, parameters, requester, an API client, a scratch `work_dir`, and `local_file(file_name)`, which the worker backs with its storage access.

A pipeline raises to fail.

## Planned

- Signed links: read files through a short-lived link from the API (`GET /files/{file_mfid}/download_link`), for workers outside the store's network. Needs `file_mfid` in the job and a server address the worker can reach.
- Partial reads: crucible-ingestion ingestors read through `open()` (byte ranges) or `local_path()` (a full download), so most read only the headers of large files. Then measure signed links against the Foundry's gcsfuse mounts to decide whether to keep the mounts.
- Rerun safety in crucible-ingestion: skip existing thumbnails.
- A `contract_version` in each job, so a worker can refuse a message it does not understand.
- A single-host quick start: a Docker Compose overlay in crucible-api's bundle adding RabbitMQ and the worker.
