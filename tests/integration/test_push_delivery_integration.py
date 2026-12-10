from __future__ import annotations

import asyncio
import os
import uuid
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ClaimedFlow, FlowClient
from ferricstore.client_helpers import _complete_many_args
from ferricstore.errors import FerricStoreError

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

_UNSUPPORTED = "server does not support flow_push_batch_v1"


@pytest.fixture
def native_url() -> str:
    url = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
    if not url.startswith(("ferric://", "ferrics://")):
        pytest.skip("push delivery needs the native protocol")
    return url


def _ids(jobs: list[ClaimedFlow] | None) -> list[str]:
    return sorted(job.id for job in jobs or [])


def _recv_ids(subscription: Any, want: int) -> list[str]:
    got: list[ClaimedFlow] = []
    while len(got) < want:
        batch = subscription.recv(timeout=5)
        assert batch is not None, f"timed out with {len(got)} of {want} pushed flows"
        got.extend(batch)
    return _ids(got)


def test_sync_push_subscription_delivers_and_refills_after_completion(native_url: str) -> None:
    suffix = uuid.uuid4().hex
    flow_type = f"py-sdk-push-{suffix}"
    client = FlowClient.from_url(native_url)
    try:
        try:
            subscription = client.open_push_subscription(
                flow_type,
                worker=f"py-sdk-push-worker-{suffix}",
                initial_credits=3,
                max_batch=3,
                state="queued",
            )
        except FerricStoreError as exc:
            if _UNSUPPORTED in str(exc):
                pytest.skip(_UNSUPPORTED)
            raise
        with subscription:
            first = [f"{flow_type}-{index}" for index in range(3)]
            for flow_id in first:
                client.create(flow_id, type=flow_type, state="queued")
            batch: list[ClaimedFlow] = []
            while len(batch) < 3:
                pushed = subscription.recv(timeout=5)
                assert pushed is not None
                batch.extend(pushed)
            assert _ids(batch) == sorted(first)

            later = [f"{flow_type}-later-{index}" for index in range(2)]
            for flow_id in later:
                client.create(flow_id, type=flow_type, state="queued")
            assert subscription.recv(timeout=0.5) is None

            client.complete_many(None, batch)
            subscription.grant_credits(2)
            assert _recv_ids(subscription, 2) == sorted(later)
        assert subscription.closed
    finally:
        client.close()


def test_async_push_subscription_delivers_pushed_flows(native_url: str) -> None:
    async def scenario() -> list[str]:
        suffix = uuid.uuid4().hex
        flow_type = f"py-sdk-apush-{suffix}"
        client = AsyncFlowClient.from_url(native_url)
        try:
            try:
                subscription = await client.open_push_subscription(
                    flow_type,
                    worker=f"py-sdk-apush-worker-{suffix}",
                    initial_credits=4,
                    max_batch=4,
                    state="queued",
                )
            except FerricStoreError as exc:
                if _UNSUPPORTED in str(exc):
                    pytest.skip(_UNSUPPORTED)
                raise
            got: list[ClaimedFlow] = []
            async with subscription:
                for index in range(4):
                    await client.create(f"{flow_type}-{index}", type=flow_type, state="queued")
                while len(got) < 4:
                    pushed = await subscription.recv(timeout=5)
                    assert pushed is not None
                    got.extend(pushed)
            return _ids(got)
        finally:
            await client.close()

    flow_ids = asyncio.run(scenario())
    assert len(flow_ids) == 4


def test_complete_then_claim_pipeline_returns_both_results(native_url: str) -> None:
    suffix = uuid.uuid4().hex
    flow_type = f"py-sdk-complete-claim-{suffix}"
    worker = f"py-sdk-complete-claim-worker-{suffix}"
    client = FlowClient.from_url(native_url)
    try:
        flow_ids = [f"{flow_type}-{index}" for index in range(4)]
        for flow_id in flow_ids:
            client.create(flow_id, type=flow_type, state="queued")
        first = client.claim_flows(flow_type, worker=worker, limit=2, state="queued")
        assert len(first) == 2

        complete = _complete_many_args(
            client.codec,
            None,
            first,
            result=None,
            payload=None,
            values=None,
            value_refs=None,
            drop_values=None,
            override_values=None,
            attributes_merge=None,
            attributes_delete=None,
            state_meta=None,
            ttl_ms=None,
            now_ms=None,
            independent=None,
            return_ok_on_success=True,
        )
        claim = client._claim_due_args(
            flow_type, worker=worker, limit=2, state="queued", include_record=False
        )
        completed, claimed = client.pipeline().command(*complete).command(*claim).execute()

        assert completed == b"OK"
        next_ids = sorted(ClaimedFlow.from_compact_rows(claimed), key=lambda job: job.id)
        assert {job.id for job in next_ids} == set(flow_ids) - {job.id for job in first}
        record = client.get(first[0].id)
        assert record is not None
        assert record.state == "completed"
    finally:
        client.close()
