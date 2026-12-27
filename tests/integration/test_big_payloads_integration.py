"""Payloads above the 64 KiB a read returns inline, against a live server."""

from __future__ import annotations

import asyncio
import os
import ssl
import uuid
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncQueueClient,
    AsyncWorkflow,
    FlowClient,
    JsonCodec,
    QueueClient,
    WorkflowClient,
    complete,
    transition,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)


def _url() -> str:
    return os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")


def _client_options() -> dict[str, Any]:
    if not _url().startswith(("http://", "https://")):
        return {}
    options: dict[str, Any] = {"max_request_bytes": 4 * 1024 * 1024}
    username = os.environ.get("FERRICSTORE_USERNAME")
    password = os.environ.get("FERRICSTORE_PASSWORD")
    ca_file = os.environ.get("FERRICSTORE_CA_FILE")
    compact = os.environ.get("FERRICSTORE_HTTP_COMPACT")
    if username is not None:
        options["username"] = username
    if password is not None:
        options["password"] = password
    if ca_file is not None:
        context = ssl.create_default_context(cafile=ca_file)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        options["ssl_context"] = context
    if compact is not None:
        options["compact"] = compact.lower() in {"1", "true", "yes"}
    return options


def _big(marker: str) -> dict[str, Any]:
    return {"marker": marker, "text": "x" * 200_000}


def test_queue_worker_gets_every_payload_whole():
    run_id = uuid.uuid4().hex
    flow = FlowClient.from_url(_url(), codec=JsonCodec(), **_client_options())
    try:
        queue = QueueClient(flow).queue(type=f"py-big-queue-{run_id}")
        sent = {
            f"small-{run_id}": {"marker": "small", "text": "x"},
            f"big-a-{run_id}": _big("a"),
            f"big-b-{run_id}": _big("b"),
        }
        for flow_id, payload in sent.items():
            queue.enqueue(flow_id, payload=payload)

        seen: dict[str, Any] = {}

        def handler(job):
            seen[job.id] = job.payload
            return {"ok": True}

        worker = queue.worker(batch_size=2)
        for _ in range(10):
            if len(seen) == len(sent):
                break
            worker.run_once(handler)

        assert seen == sent
    finally:
        flow.close()


def test_queue_worker_without_claim_payload_keeps_compact_claims():
    run_id = uuid.uuid4().hex
    flow = FlowClient.from_url(_url(), codec=JsonCodec(), **_client_options())
    try:
        queue = QueueClient(flow).queue(type=f"py-compact-queue-{run_id}")
        queue.enqueue(f"doc-{run_id}", payload={"text": "x"})
        seen: list[Any] = []

        def handler(job):
            seen.append(job.payload)
            return {"ok": True}

        queue.worker(batch_size=1, claim_payload=False).run_once(handler)

        assert seen == [None]
    finally:
        flow.close()


def test_workflow_handlers_get_the_payload_whole_in_every_state():
    run_id = uuid.uuid4().hex
    flow = FlowClient.from_url(_url(), codec=JsonCodec(), **_client_options())
    try:
        payload = _big("workflow")
        seen: dict[str, Any] = {}
        workflow = WorkflowClient(flow).workflow(
            type=f"py-big-flow-{run_id}", initial_state="received"
        )

        @workflow.state("received")
        def received(ctx):
            seen["received"] = ctx.payload
            return transition("stored")

        @workflow.state("stored")
        def stored(ctx):
            seen["stored"] = ctx.payload
            return complete(result={"ok": True})

        workflow.start(f"doc-{run_id}", payload=payload)
        worker = workflow.worker(states=["received", "stored"])
        for _ in range(10):
            if len(seen) == 2:
                break
            worker.run_once()

        assert seen == {"received": payload, "stored": payload}
    finally:
        flow.close()


def test_async_queue_and_workflow_get_the_payload_whole():
    async def run() -> None:
        run_id = uuid.uuid4().hex
        flow = AsyncFlowClient.from_url(_url(), codec=JsonCodec(), **_client_options())
        try:
            queue = AsyncQueueClient(flow).queue(type=f"py-async-big-queue-{run_id}")
            payload = _big("async-queue")
            await queue.enqueue(f"doc-{run_id}", payload=payload)
            seen: list[Any] = []

            async def handler(job):
                seen.append(job.payload)
                return {"ok": True}

            for _ in range(10):
                if seen:
                    break
                await queue.worker(batch_size=1).run_once(handler)
            assert seen == [payload]

            flow_payload = _big("async-workflow")
            workflow = AsyncWorkflow(
                flow,
                type=f"py-async-big-flow-{run_id}",
                states=["received"],
                batch_size=1,
                claim_payload=True,
            )
            handled: list[Any] = []

            @workflow.state("received")
            async def received(ctx):
                handled.append(ctx.payload)
                return complete(result={"ok": True})

            await flow.create(
                f"flow-{run_id}",
                type=f"py-async-big-flow-{run_id}",
                state="received",
                payload=flow_payload,
            )
            for _ in range(10):
                if handled:
                    break
                await workflow.run_once()
            assert handled == [flow_payload]
        finally:
            await flow.close()

    asyncio.run(run())


def test_claim_capped_with_payload_max_bytes_names_the_reference():
    run_id = uuid.uuid4().hex
    flow = FlowClient.from_url(_url(), codec=JsonCodec(), **_client_options())
    try:
        type_name = f"py-big-capped-{run_id}"
        payload = _big("capped")
        QueueClient(flow).queue(type=type_name).enqueue(f"doc-{run_id}", payload=payload)

        [record] = flow.claim_due(
            type_name,
            state="queued",
            worker="py-big-capped-worker",
            include_record=True,
            payload_max_bytes=1_000,
            limit=1,
        )

        assert record.payload_omitted
        assert record.payload is None
        assert record.payload_size is not None and record.payload_size > 200_000
        assert flow.value_mget([record.payload_ref], max_bytes=record.payload_size) == [payload]
    finally:
        flow.close()


def test_a_step_that_was_done_before_gives_its_whole_result():
    flow = FlowClient.from_url(_url(), codec=JsonCodec(), **_client_options())
    try:
        type_name = f"py-big-step-{uuid.uuid4().hex}"
        report = _big("report")
        QueueClient(flow).queue(type=type_name).enqueue(f"{type_name}-1", payload="a topic")
        [job] = flow.claim_due(type_name, state="queued", worker="py-big-step-worker", limit=1)

        def must_not_run() -> None:
            raise AssertionError("the step ran again")

        written, _ = flow.step(job, name="write", run=lambda: report, to_state="written")
        _, again = flow.step(written, name="write", run=must_not_run, to_state="written")

        assert again == report
    finally:
        flow.close()
