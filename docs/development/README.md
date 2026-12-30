# Orbit Storage GCS: development

This package declares support for `>=3.11,<3.15` in `pyproject.toml`. That declaration is distinct from evidence that hosted CI ran.

Use the checks for each language manifest present in this repository:

### Python package

```bash
python -m pip install -e '.[dev]' build
pytest
ruff check src tests
ruff format --check src tests
mypy
python -m pip install --upgrade 'setuptools>=84.1.0'
python -m pip_audit --skip-editable --progress-spinner off
```

Optional SDKs and live-service tests are described by the package README. Do not run an opt-in live test against a shared or production service unless its own documentation explicitly supports that use.

## Release readiness

Before publishing a release, review the following evidence for the exact source revision and
dependency set:

- Confirm hosted CI covers the declared Python versions and retains package build and dependency
  audit results for the release revision. CI also installs each built archive into a separate
  temporary target without resolving dependencies and verifies imports from both. A local run does
  not substitute for hosted CI evidence.
- Check the supported `gcloud-aio-storage` versions against the async upload, download, metadata,
  listing, and credential APIs used here. Review compatibility changes alongside the dependency
  bounds and deterministic client coverage.
- Preserve fake-client coverage for byte and async-iterable uploads, maximum upload size, generation
  preconditions, paginated listing, retry eligibility and bounds, streamed download cleanup, and
  plugin lifecycle/access checks. These checks establish adapter mapping and resource ownership;
  they do not establish GCS service behavior.
- Review upload memory and disk bounds together. Async upload sources are spooled to a temporary
  file for resumable transfer; the upload limit and configured concurrency bound disk demand, while
  the memory threshold bounds in-memory spooling. Confirm the deployment temp volume has suitable
  quota, encryption, and cleanup behavior.
- Verify retry policy remains limited to idempotent metadata/list reads and opening downloads.
  Streaming reads, uploads, and deletes have no automatic retry because replay or lost responses can
  make outcomes ambiguous. Document caller recovery expectations and generation handling.
- Review ADC/service-file configuration, least-privilege bucket list access for the CLI check, TLS,
  and secret handling. Bucket provisioning, IAM, versioning, retention, encryption, and recovery are
  deployment responsibilities.
- Check package metadata, changelog, README installation instructions, and optional Core plugin
  extra against the release artifact. The package is alpha; do not imply stable API status or live
  GCS validation without corresponding evidence.

## Opt-in live GCS integration

The live integration test uses Application Default Credentials unless
`ORBIT_GCS_TEST_SERVICE_FILE` points to a service-account JSON file. It writes one uniquely named
object under the selected prefix and removes it after a successful upload. Run it only against a
dedicated non-production bucket. The identity needs `storage.objects.create`, `storage.objects.get`,
and `storage.objects.delete` for objects under that prefix, plus `storage.objects.list` for the
bucket. The test does not create a bucket or change its IAM policy.

```bash
export ORBIT_GCS_TEST_BUCKET=your-dedicated-test-bucket
export ORBIT_GCS_TEST_PREFIX=orbit-integration-tests
pytest -q tests/integration/test_gcs_live.py
```

The test exercises streamed upload, streamed download, object listing, successful deletion, and the
missing-object result through the real gcloud-aio client. It skips when the bucket or prefix is not
configured. Provider and deployed IAM behavior remain owner-side verification.

## Contribution expectations

Add focused regression coverage for behavior changes. Update the README and relevant guide when a contract, configuration option, security property, lifecycle rule, or operational assumption changes. Report the exact versions and services exercised; local checks do not imply hosted CI or release validation.

Unit tests use deterministic client responses for request mapping and lifecycle behavior. The opt-in
integration test sends real requests to the configured bucket, but that provider path remains
unverified unless the test is run with the documented credentials and permissions. Hosted CI status
comes from the workflow results for the exact commit.
