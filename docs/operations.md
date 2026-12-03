# Operating the worker

How to run the worker and what it does with each job. Settings are listed in the [README](../README.md#configuration).

## Queues

Each image ships its RabbitMQ definitions under `/usr/share/crucible/rabbitmq/`:

| File | Queues | Bound to |
| --- | --- | --- |
| `50-crucible-worker-ingestion.json` | `crucible.ingestion.{small,medium,large}` | `crucible.ingestion`, by size tier |
| `50-crucible-worker-postprocessing.json` | `crucible.postprocessing.<key>` | `crucible.postprocessing`, by pipeline |

Each queue is a quorum queue with a `<queue>.failed` dead-letter queue and a `.dlx` exchange. Pipeline keys are `carrier-segmentation`, `insitu-aggregation`, `rga-analysis` and `mosaic-stitch`.

RabbitMQ imports a definitions directory in name order, so load the deployment's own file (vhost, users, policies) first, then crucible-api's `10-crucible-api.json`, then the worker's.

Set `QUEUE_DECLARE=passive`. The worker then only checks that `QUEUE` exists, and exits if it is missing (a 404, or a 403 for a user without configure permission). A failed job is reported to the API and rejected, and the broker dead-letters it.

Set the dead-letter exchange and delivery limit by policy:

```
rabbitmqctl set_policy --apply-to queues ingestion '^crucible\.ingestion\.(small|medium|large)$' \
  '{"dead-letter-exchange": "crucible.ingestion.dlx", "delivery-limit": 50,
    "dead-letter-strategy": "at-least-once", "overflow": "reject-publish"}'
```

- Set `delivery-limit` explicitly; RabbitMQ 4 defaults it to 20. It catches a message that keeps crashing workers.
- A `message-ttl` is optional. With scale to zero, keep it above the longest wait for a pod to start and drain the backlog, or waiting jobs are dead-lettered.
- Delete the queue of a retired pipeline when you remove its deployment.
- Set the broker's `consumer_timeout` above the slowest job, since a job is acknowledged only when it ends.

`QUEUE_DECLARE=declare` is for brokers without these definitions: the worker declares `QUEUE`, `FAILED_QUEUE` and `NOT_SUPPORTED_QUEUE` as transient queues and copies failed jobs itself. RabbitMQ 4 refuses transient queues.

## Files

The worker only reads storage. For each file it uses the first that applies:

1. A directory in `STORAGE_MOUNTS` for the file's bucket: read in place.
2. A bucket in `STORAGE_BUCKETS` with `STORAGE_BACKEND` set: downloaded to `WORK_DIR` and deleted when the job ends. GCS uses Application Default Credentials (Workload Identity on GKE); S3 uses `S3_ENDPOINT_URL` and a key, or the platform's credentials.
3. Anything else is refused.

`WORK_DIR` must hold the largest file the worker downloads. A missing file is retried 5 times with backoff, then reported as `file not found`; any other storage error ends the job as `failed`.

## Registration

At startup the worker sends `PUT /workers/{hostname}` with its kind, its capabilities (ingestors or pipelines), the buckets it reads and its versions. It renews every `heartbeat_seconds` the API returns (150 by default) and sends `DELETE`, retried up to 3 times, as soon as it is asked to stop. The API drops a worker 10 minutes after its last renewal.

- The hostname is the worker id. On Kubernetes it is the pod name; elsewhere give each container a distinct hostname.
- `CRUCIBLE_API_KEY` must belong to a service account; a postprocessing worker's needs the platform admin role.
- Jobs never wait on registration. An API without the endpoint is retried quietly; any other refusal is logged once.

### Deployments and scale to zero

With crucible-api 4.3.0 or later (an older API refuses the registration), set `WORKER_DEPLOYMENT` (on Kubernetes, the Deployment's name) and the API keeps what the deployment declares after its pods are gone. Set `WORKER_SCALES_TO_ZERO=true` on a deployment that scales to zero, so the API accepts its work with no pod running.

A deployment at zero replicas starts no pod when upgraded, so run `python -m crucible_worker register` after each deploy, with the same image and environment, for example as a post-upgrade hook Job. It registers once, removes its own pod entry and exits non-zero if the API refused it. A Compose deployment needs no hook.

Remove a decommissioned deployment from the API with `DELETE /workers/deployments/{name}`.

### Ingestors a worker lacks

An ingestion job that names an ingestor this worker lacks is requeued every 10 s, up to 30 times per worker, while another running worker offers it. Otherwise the request is marked `failed` and dead-lettered. With an API that cannot list running ingestors, the job runs here as before.

## Postprocessing runs

A worker on `crucible.postprocessing.<key>` registers and runs only the pipeline named by the key, with `_` for `-`. Run one Deployment per pipeline, sized for it. A message for another pipeline, or for a pipeline not installed, fails.

For each run the worker:

1. Acknowledges and skips it if the API reports it `completed` or `failed`.
2. Reports `running` and calls the pipeline with the run's parameters, a scratch directory and access to the dataset's files.
3. Reports `completed`, or on an exception reports `failed` with the message cut to 4000 characters and dead-letters the job.

A redelivered message can run an open run again, so pipelines must be safe to repeat.

## Kubernetes

- Liveness: check the age of `HEALTH_FILE`; no extra binaries needed.

  ```
  livenessProbe:
    exec:
      command: ["sh", "-c", "test $(( $(date +%s) - $(stat -c %Y /tmp/worker-alive) )) -lt 120"]
    initialDelaySeconds: 60
    periodSeconds: 30
  ```

- Shutdown: on SIGTERM the worker deregisters, stops consuming and lets the running job finish within `SHUTDOWN_TIMEOUT`. Set `terminationGracePeriodSeconds` above it, and above the slowest job you want to finish rather than redeliver.
- Scaling: workers idle at low CPU while waiting on I/O, so scale on queue length (KEDA's RabbitMQ scaler), not CPU. With `PREFETCH_COUNT=1`, queue length per replica measures the backlog.
- Root filesystem: can be read-only if `/tmp` is writable. To keep downloads off a RAM-backed `/tmp`, mount a volume at `/work` (empty, owned by uid 10001 in the image) and set `WORK_DIR=/work`.
