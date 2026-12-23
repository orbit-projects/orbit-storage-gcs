# Changelog

Notable changes to `orbit-storage-gcs` are recorded here.

## Unreleased

- Initial release notes for asynchronous object access, generation-guarded streaming downloads,
  bounded spooled uploads, and opaque bucket-specific listing tokens.
- Documented bounded retries for idempotent reads. Upload, delete, and streaming-body retries remain
  disabled because mutation outcomes or stream positions may be ambiguous after failure.
