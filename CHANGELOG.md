# Changelog

Notable changes to `orbit-storage-gcs` are recorded here.

## Unreleased

- Remove stale local validation results and clarify that the repository has no live GCS integration
  test.
- Depend on the collision-free `orbit-projects-storage` distribution; Python imports remain
  `orbit_storage`.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Initial release notes for asynchronous object access, generation-guarded streaming downloads,
  bounded spooled uploads, and opaque bucket-specific listing tokens.
- Documented bounded retries for idempotent reads. Upload, delete, and streaming-body retries remain
  disabled because mutation outcomes or stream positions may be ambiguous after failure.
