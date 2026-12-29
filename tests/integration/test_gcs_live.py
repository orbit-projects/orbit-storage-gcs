# Copyright 2026-present Orbit Contributors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the
# License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
# either express or implied. See the License for the specific language governing permissions and
# limitations under the License.
"""Opt-in integration coverage against a dedicated Google Cloud Storage bucket."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from orbit_storage_gcs import GCSConfig, GCSObjectStore


@pytest.mark.asyncio
async def test_live_bucket_stream_put_get_list_and_delete() -> None:
    """Exercise real gcloud-aio requests under an explicitly selected test prefix."""
    bucket = os.environ.get("ORBIT_GCS_TEST_BUCKET")
    prefix = os.environ.get("ORBIT_GCS_TEST_PREFIX", "").strip("/")
    if not bucket or not prefix:
        pytest.skip(
            "Set ORBIT_GCS_TEST_BUCKET and ORBIT_GCS_TEST_PREFIX to enable live GCS coverage."
        )

    service_file = os.environ.get("ORBIT_GCS_TEST_SERVICE_FILE") or None
    store = GCSObjectStore(GCSConfig(bucket=bucket, service_file=service_file))
    run_id = uuid4().hex
    key = f"{prefix}/{run_id}"
    payload = f"orbit GCS integration {run_id}".encode()
    created = False

    async def upload_chunks() -> AsyncIterator[bytes]:
        midpoint = len(payload) // 2
        yield payload[:midpoint]
        yield payload[midpoint:]

    try:
        info = await store.put(
            key,
            upload_chunks(),
            content_type="application/octet-stream",
            metadata={"orbit-test-run": run_id},
        )
        created = True
        assert info.size_bytes == len(payload)

        downloaded = await store.get(key)
        assert downloaded is not None
        async with downloaded:
            assert downloaded.info.content_type == "application/octet-stream"
            assert downloaded.info.metadata["orbit-test-run"] == run_id
            received = b"".join([chunk async for chunk in downloaded.body])
        assert received == payload

        page = await store.list_page(prefix=key, limit=10)
        assert [item.key for item in page.items] == [key]
        assert page.continuation_token is None

        assert await store.delete(key)
        created = False
        assert await store.get(key) is None
        assert not await store.delete(key)
    finally:
        try:
            if created:
                await store.delete(key)
        finally:
            await store.aclose()
