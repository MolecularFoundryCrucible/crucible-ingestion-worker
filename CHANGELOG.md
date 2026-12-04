# Changelog

Changes that affect operators of the worker. How to write entries and cut a release: [docs/releasing.md](docs/releasing.md).

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and releases follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.1] - 2026-12-03

Thumbnails for Bio-Logic EC-Lab files by technique. crucible-ingestion 0.3.9, crucible-postprocessing 0.1.0.

### Changed

- Bio-Logic `.mpt` ingestion draws thumbnails by technique (current and potential vs time, current vs potential by cycle, or a Nyquist plot) and replaces them on re-ingestion.

### Fixed

- Attolight cathodoluminescence and `.sur` ingestion recognise files from their original name, not the storage path.

## [0.8.0] - 2026-12-03

Registration under deployments for scale to zero, retired work skipped, and postprocessing logs at INFO. crucible-ingestion 0.3.7, crucible-postprocessing 0.1.0.

### Upgrade notes

- Upgrade crucible-api to 4.3.0 before setting `WORKER_DEPLOYMENT`.

### Added

- `WORKER_DEPLOYMENT` and `WORKER_SCALES_TO_ZERO` register the worker under a deployment that the API keeps while it has no pods; needs crucible-api 4.3.0.
- `python -m crucible_worker register` declares a deployment once without consuming, for a deployment at zero replicas.
- An empty `/work` owned by the worker in both images, for a volume to use as `WORK_DIR` with a read-only root filesystem.

### Changed

- A job whose ingestion request is already `failed`, for example retired by the API, is acknowledged without running, as a `complete` one already was.
- An ingestion job naming an ingestor this worker lacks is failed when no other running worker offers it, instead of falling back to automatic selection.

### Fixed

- The postprocessing worker logs at `LOG_LEVEL` (INFO by default); it logged only warnings.

## [0.7.1] - 2026-12-03

Rigaku XRD-120 and SRI GC-EC ingestion. crucible-ingestion 0.3.7, crucible-postprocessing 0.1.0.

### Added

- Ingestion of Rigaku SmartLab XRD-120 `.ras` files (`RigakuSmartLab120Ingestor`) and SRI PeakSimple GC-EC control files and chromatograms (`GCControlFileIngestor`, `GCChromatogramIngestor`).

## [0.7.0] - 2026-12-02

Renamed to crucible-worker, with a postprocessing worker beside the ingestion worker. crucible-ingestion 0.3.6, crucible-postprocessing 0.1.0.

### Breaking changes

- Renamed to crucible-worker. The ingestion image is now `ghcr.io/molecularfoundrycrucible/crucible-worker-ingestion` and its RabbitMQ definitions `50-crucible-worker-ingestion.json`.
- `WORKER_KIND` (`ingestion` or `postprocessing`) is required; each image sets it.

### Upgrade notes

- Pull `crucible-worker-ingestion` in place of `crucible-ingestion-worker`.
- Load `50-crucible-worker-ingestion.json` in place of `50-crucible-ingestion-worker.json`.
- Give postprocessing workers the API key of a service account with the platform admin role.
- Set `WORKER_KIND` when running the worker outside its images.

### Added

- Postprocessing: `WORKER_KIND=postprocessing` runs crucible-postprocessing 0.1.0 pipelines (`rga_analysis`, `carrier_segmentation`, `insitu_aggregation`) and reports each run to the API. Published as `ghcr.io/molecularfoundrycrucible/crucible-worker-postprocessing`, with its quorum queues, dead-letter queues and dead-letter exchange in `50-crucible-worker-postprocessing.json`.

## [0.6.0] - 2026-12-01

Quorum queues from broker definitions with dead-lettering, and sturdier deregistration. crucible-ingestion 0.3.6.

### Added

- RabbitMQ definitions for the worker's quorum queues, dead-letter queues and dead-letter exchange, in the image at `/usr/share/crucible/rabbitmq/50-crucible-ingestion-worker.json` and attached to each release.
- `QUEUE_DECLARE=passive` uses the queue the broker's definitions declare and exits if it is missing. A failed job is then rejected for the broker to dead-letter, keeping its properties, instead of being copied to `FAILED_QUEUE`; `FAILED_QUEUE` and `NOT_SUPPORTED_QUEUE` apply only to `QUEUE_DECLARE=declare`, the default.
- The message's `message_id`, when present, is logged when a job starts.

### Changed

- The worker deregisters as soon as it is asked to stop, before the current job drains, and retries the `DELETE` up to 3 times; a final failure is logged as a warning.
- crucible-ingestion 0.3.6.

## [0.5.0] - 2026-11-24

Registration of the worker's ingestors with the API. crucible-ingestion 0.3.5.

### Added

- The worker registers its ingestors, the buckets it reads and its versions with the API (`PUT /workers/{hostname}`), renews the registration every `heartbeat_seconds` the API returns, and deregisters on shutdown. Needs crucible-api with worker registration; older APIs are retried quietly. The API key must belong to a service account.
- A job for an ingestor this worker lacks, but another live worker offers, is returned to the queue (every 10 s, up to 30 times per worker) instead of failing.

### Changed

- crucible-ingestion 0.3.5, which lists each ingestor's capabilities for the registration.

## [0.4.2] - 2026-11-24

RGA/TEY batch zip ingestion on opaque storage paths. crucible-ingestion 0.3.4.

### Fixed

- crucible-ingestion 0.3.4: `RgaTeyBatchIngestor` extracts nested batch folders using `file_name` when `file_to_upload` is an opaque storage path.

## [0.4.1] - 2026-11-24

Attolight cathodoluminescence and SUR ingestors. crucible-ingestion 0.3.3.

### Added

- `AttolightCLIngestor` for Attolight cathodoluminescence `.xml` and `.txt` acquisitions.
- `SurIngestor` for `.sur` surface files.

### Changed

- crucible-ingestion 0.3.3: ingested datasets no longer send a `size`; Attolight child datasets take the parent's owner.

## [0.4.0] - 2026-11-18

Crucible API 4.0, Kratos XPS ingestor, and Nirvana holder splitting. crucible-ingestion 0.3.2.

### Breaking changes

- crucible-ingestion 0.3.2 requires Crucible API 4.0 (`nano-crucible>=4.0.1`).

### Added

- `KratosXpsIngestor` for B30 Kratos `.kal` XPS spectra.
- Server-side per-position child dataset and thumbnail splitting in `NirvanaMultiPosLineScanIngestor` and `NirvanaMultiPosSpecRunIngestor` for holder overrides.

## [0.3.2] - 2026-11-17

crucible-ingestion 0.2.1.

### Changed

- crucible-ingestion 0.2.1: Nirvana child datasets no longer send `instrument_name`, which API 4.0 refuses.

## [0.3.1] - 2026-11-16

Numeric image user. crucible-ingestion 0.2.0.

### Changed

- The image sets its user as `10001:10001`, so `runAsNonRoot` works without `runAsUser`.

## [0.3.0] - 2026-11-13

Direct reads from GCS or S3, no rerun of completed jobs, and a read-only root filesystem. crucible-ingestion 0.2.0.

### Added

- Direct reads from GCS or an S3-compatible store when no mount covers the bucket: `STORAGE_BACKEND`, `STORAGE_BUCKETS`, `S3_ENDPOINT_URL`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`. Files download to `WORK_DIR` (default `/tmp/work`).
- A redelivered job whose request is already `complete` is acknowledged without running.

### Changed

- `STORAGE_EXISTS_CHECK=gcs` uses obstore; `google-cloud-storage` and `google-auth` are no longer direct dependencies.
- The image runs on a read-only root filesystem; `/tmp` must be writable.

## [0.2.0] - 2026-11-13

First release as `crucible-ingestion-worker`: generic configuration, threaded jobs, graceful shutdown, published to ghcr. crucible-ingestion 0.2.0.

### Breaking changes

- `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USER`, `RABBITMQ_VHOST` and `QUEUE` replace `RMQ_HOST`, `RMQ_PORT`, `RMQ_ROUTING_SUFFIX`, `SECRET_STORE` and `GCS_CLIENT_ID`.
- Secrets `CRUCIBLE_API_KEY` and `RABBITMQ_PASSWORD` are given exactly one way: the value, `<NAME>_FILE` or `<NAME>_VERSION` (Secret Manager).
- `STORAGE_MOUNTS` replaces the built-in Foundry mounts.
- Runs as uid 10001.
- crucible-ingestion comes from PyPI, locked in `uv.lock`.

### Added

- Jobs run in a thread, so long jobs no longer drop the RabbitMQ connection.
- `PREFETCH_COUNT` (default 1), `SHUTDOWN_TIMEOUT` (default 25 s), `HEALTH_FILE` and `HEALTH_INTERVAL`.
- Unreadable or crashing messages move to the failed queue.
- Images on ghcr from version tags, with the crucible-ingestion version in the label `gov.lbl.crucible.ingestion.version`; `CRUCIBLE_INGESTION_SPEC` builds against another crucible-ingestion.

[Unreleased]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.8.1...HEAD
[0.8.1]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.4.2...v0.5.0
[0.4.2]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.3.2...v0.4.0
[0.3.2]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/MolecularFoundryCrucible/crucible-worker/releases/tag/v0.2.0
