# Orbit Storage GCS: architecture and boundaries

## Responsibility

`orbit-storage-gcs` is an optional Google Cloud Storage adapter for the provider-neutral `orbit-storage`
capability. It is a separate package and is not installed with Orbit Core or `orbit-storage`.

```bash
pip install orbit-projects-storage orbit-storage-gcs
# Add the Core lifecycle plugin only when using it:
pip install 'orbit-storage-gcs[core]'
```

```python
from orbit import Application, ApplicationConfig
from orbit_storage_gcs import GCSConfig, GCSObjectStore
from orbit_storage_gcs.plugin import GCSObjectStorePlugin

application = Application(ApplicationConfig(name="orders"))
store = GCSObjectStore(GCSConfig(bucket="orders-data"))
application.plugins.register(GCSObjectStorePlugin(store))
```

The adapter uses `gcloud-aio-storage` for asynchronous GCS operations and relies on its Google
Application Default Credentials chain unless `service_file` is explicitly configured. The plugin
registers the store under `orbit-storage`'s shared dependency key and closes its client during
application shutdown. No GCS SDK or cloud credentials are added to Core or the capability package.

Byte uploads and async-iterable uploads are both supported. The GCS SDK requires a seekable stream
to determine content length for resumable transfers, so async sources are written to a
spooled temporary file in bounded chunks. `upload_memory_threshold_bytes` controls the per-upload
memory threshold; its product with `max_concurrent_uploads` is capped at 64 MiB. Larger streams
spill to the process temporary directory and use the SDK resumable-upload path. `max_upload_bytes`
bounds each stream, so maximum temporary disk use is bounded by that value multiplied by concurrent
uploads. Configure the temp directory with sufficient ephemeral disk quota. Downloads are streamed
and limited by `max_concurrent_downloads` (default 16, maximum 256). A slot remains occupied for the
entire open response lifetime; the returned `StoredObject` must be used as an async context manager
or explicitly closed so the connection and slot are released. Close active objects before shutting
down the store. Reads use the object's GCS generation as a precondition,
so an object replacement between metadata lookup and data transfer fails instead of silently
returning mismatched metadata and bytes.

Idempotent metadata reads, list-page reads, and download-stream opening use bounded retries for
timeouts, connection failures, throttling, and selected transient server statuses. Configure
`max_retry_attempts` (including the initial attempt), `retry_initial_delay_seconds`, and
`retry_max_delay_seconds` to tune full-jitter exponential backoff. Streaming body reads, uploads,
and deletes are not automatically retried; these operations need range/generation coordination or
mutation preconditions to make replay safe. The underlying SDK leaves retry policy to callers.

Listing uses GCS page tokens, which are opaque and specific to this adapter and bucket. The
provider's metadata, versioning, retention, encryption, IAM, and consistency behavior remain GCS
responsibilities; the adapter does not provision buckets or change IAM policy. Unit tests use a fake
client for deterministic request and lifecycle cases. The opt-in integration test uses a real GCS
bucket; its setup and permission requirements are in the [development guide](../development/README.md#opt-in-live-gcs-integration).

The async SDK API and stream lifecycle are documented by [gcloud-aio-storage](https://talkiq.github.io/gcloud-aio/autoapi/storage/index.html).
The generation precondition used to keep metadata and downloaded bytes aligned follows [Cloud Storage request preconditions](https://cloud.google.com/storage/docs/request-preconditions).

## Declared dependencies

The following dependency declarations come from the checked-in manifests. Optional groups and development dependencies are called out separately.

### `pyproject.toml`
- `gcloud-aio-storage>=9.6,<10`
- `orbit-projects-storage>=0.1.0a1,<0.2`
- Optional `core` extra: `orbit-core>=0.1.0a1,<0.2` for `GCSObjectStorePlugin`.
- Development dependencies: Core for lifecycle tests, plus pytest, pytest-asyncio, Ruff, and mypy.

Declared dependencies do not mean that optional providers or services are bundled with this package.

## Implementation layout

Representative implementation files in this checkout:

- `src/orbit_storage_gcs/__init__.py`
- `src/orbit_storage_gcs/config.py`
- `src/orbit_storage_gcs/plugin.py`
- `src/orbit_storage_gcs/store.py`

## Public contract and scope

## Status

This package is alpha; its public API is not stable and it is not yet published. It supports
Python 3.11 through 3.14. Licensed under Apache-2.0.

## Boundary rules

Keep provider SDKs, credentials, transports, and provider-specific error translation in provider adapters. Keep reusable capability contracts in the matching capability package and lifecycle orchestration in Core. Apply the relevant layer for this repository and preserve the dependency direction shown above.
