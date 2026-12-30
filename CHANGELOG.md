# Changelog

Notable changes to `orbit-storage-gcs` are recorded here.

## Unreleased

- Remove manifest and source-tree inventories from the architecture guide.

- Remove checkout-specific installation commands from public documentation.
- Remove current publication status and implementation file listings from public guides.
- Add opt-in live GCS coverage for streamed upload/download, listing, and deletion under a configured
  test prefix.
- Remove stale local test and build results from the development guide.
- Depend on the collision-free `orbit-projects-storage` distribution; Python imports remain
  `orbit_storage`.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Initial release notes for asynchronous object access, generation-guarded streaming downloads,
  bounded spooled uploads, and opaque bucket-specific listing tokens.
- Documented bounded retries for idempotent reads. Upload, delete, and streaming-body retries remain
  disabled because mutation outcomes or stream positions may be ambiguous after failure.
