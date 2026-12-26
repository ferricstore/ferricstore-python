"""What a worker does with a Flow the server refuses, and when the server is away."""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import ClaimedFlow
from ferricstore.errors import (
    FerricStoreError,
    FlowNotFoundError,
    FlowWrongStateError,
    OverloadedError,
    StaleLeaseError,
)
from ferricstore.workflow import complete, release, transition
from tests.worker_fakes import KINDS, Server, job, once, queue_worker, run, workflow_worker

LOST = [
    StaleLeaseError("ERR stale flow lease"),
    FlowWrongStateError("ERR flow wrong state"),
    FlowNotFoundError("ERR flow not found"),
]


@pytest.fixture(autouse=True)
def no_pauses(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("ferricstore.worker_recovery._FIRST_PAUSE_S", 0.001)
    monkeypatch.setattr("ferricstore.worker_recovery._LONGEST_PAUSE_S", 0.002)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("error", LOST, ids=lambda error: type(error).__name__)
def test_a_queue_worker_counts_a_flow_it_lost(
    kind: str, error: Exception, caplog: pytest.LogCaptureFixture
) -> None:
    server = Server(["a", "b", "c"])
    server.refusals["b"] = error
    with caplog.at_level(logging.WARNING, logger="ferricstore"):
        result = once(kind, lambda: queue_worker(kind, server), lambda job: "done")
    assert server.completed == {"a": "done", "c": "done"}
    assert (result.claimed, result.completed, result.lost) == (3, 2, 1)
    assert str(error) in caplog.text


@pytest.mark.parametrize("kind", KINDS)
def test_a_queue_worker_loses_flows_of_every_answer(kind: str) -> None:
    def handler(job: ClaimedFlow) -> Any:
        if job.id.startswith("bad"):
            raise RuntimeError(f"no {job.id}")
        return job.id

    server = Server(["a", "b", "bad1", "bad2"])
    server.refusals = {"b": LOST[0], "bad2": LOST[0]}
    result = once(kind, lambda: queue_worker(kind, server), handler)
    assert server.completed == {"a": "a"}
    assert server.retried == {"bad1": "no bad1"}
    assert (result.completed, result.retried, result.lost) == (1, 1, 2)


@pytest.mark.parametrize("kind", KINDS)
def test_a_refusal_is_raised_after_the_whole_batch_had_its_turn(kind: str) -> None:
    def handler(job: ClaimedFlow) -> Any:
        if job.id == "later":
            return release()
        if job.id == "bad":
            raise RuntimeError("no")
        return "done"

    server = Server(["a", "b", "bad", "later"])
    server.refusals["a"] = FerricStoreError("ERR result too large")
    with pytest.raises(FerricStoreError, match="too large"):
        once(kind, lambda: queue_worker(kind, server), handler)
    assert server.completed == {"b": "done"}
    assert server.retried == {"bad": "no"}
    assert server.released == ["later"]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("ids", [["a"], ["a", "bad", "b"]])
def test_a_flow_fails_when_the_answer_of_its_handler_cannot_be_stored(
    kind: str, ids: list[str]
) -> None:
    server = Server(["bad", *ids] if "bad" not in ids else ids)
    result = once(
        kind,
        lambda: queue_worker(kind, server),
        lambda job: object() if job.id == "bad" else "done",
    )
    assert set(server.completed) == set(ids) - {"bad"}
    assert list(server.failed) == ["bad"]
    assert "what the handler returned cannot be stored" in server.failed["bad"]
    assert (result.completed, result.failed) == (len(server.completed), 1)


@pytest.mark.parametrize("kind", KINDS)
def test_an_unstorable_answer_is_raised_when_the_worker_raises(kind: str) -> None:
    server = Server(["a"])
    with pytest.raises(TypeError):
        once(
            kind,
            lambda: queue_worker(kind, server, exception_policy="raise"),
            lambda job: object(),
        )
    assert server.failed == {}


@pytest.mark.parametrize("kind", KINDS)
def test_a_queue_worker_goes_on_after_it_lost_the_server(
    kind: str, caplog: pytest.LogCaptureFixture
) -> None:
    server = Server(
        ["a"], ConnectionError("gone"), OverloadedError("ERR busy", retry_after_ms=1), ["b"]
    )
    with caplog.at_level(logging.WARNING, logger="ferricstore"):
        totals = run(kind, server, lambda: queue_worker(kind, server), lambda job: "done")
    assert server.completed == {"a": "done", "b": "done"}
    assert totals.completed == 2
    assert "lost the server" in caplog.text


@pytest.mark.parametrize("kind", KINDS)
def test_a_worker_that_never_reached_the_server_ends(kind: str) -> None:
    server = Server(ConnectionError("no such host"), ["a"])
    with pytest.raises(ConnectionError, match="no such host"):
        run(kind, server, lambda: queue_worker(kind, server), lambda job: "done")
    with pytest.raises(ConnectionError, match="no such host"):
        server.claims.insert(0, ConnectionError("no such host"))
        run(kind, server, lambda: workflow_worker(kind, server, {"queued": lambda ctx: None}))


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    "error", [FerricStoreError("NOAUTH sign in"), FerricStoreError("NOPERM not allowed")]
)
def test_a_worker_ends_when_asking_again_cannot_help(kind: str, error: Exception) -> None:
    server = Server(["a"], error, ["b"])
    with pytest.raises(FerricStoreError, match=str(error)):
        run(kind, server, lambda: queue_worker(kind, server), lambda job: "done")
    assert server.completed == {"a": "done"}


@pytest.mark.parametrize("kind", KINDS)
def test_a_connection_error_of_a_handler_that_raises_ends_the_worker(kind: str) -> None:
    def handler(job: ClaimedFlow) -> Any:
        if job.id == "b":
            raise ConnectionError("the mail server")
        return "done"

    server = Server(["a"], ["b"], ["c"])
    with pytest.raises(ConnectionError, match="mail server"):
        run(
            kind,
            server,
            lambda: queue_worker(kind, server, exception_policy="raise"),
            handler,
        )
    assert server.completed == {"a": "done"}


class FusingServer(Server):
    """Completes a batch and claims the next one in one request."""

    def complete_flows_and_claim_flows(self, jobs: Any, *, result: Any = None, **kw: Any) -> Any:
        answers = self.complete_jobs(jobs, result=result)
        claimed = self.claim_flows("t")
        refused = next((item for item in answers if isinstance(item, FerricStoreError)), None)
        if refused is not None:
            refused.results = answers
            refused.claimed = claimed
            raise refused
        return claimed


@pytest.mark.parametrize("kind", KINDS)
def test_a_refused_completion_does_not_lose_the_next_claims(kind: str) -> None:
    server = FusingServer(["a", "b"], ["c", "d"], ["e", "f"])
    server.refusals["b"] = LOST[0]
    options = {"claim_drain_batches": 5} if kind == "sync" else {}
    totals = run(
        kind,
        server,
        lambda: queue_worker(kind, server, fuse_complete_claim=True, batch_size=2, **options),
        lambda job: "done",
    )
    assert sorted(server.completed) == ["a", "c", "d", "e", "f"]
    assert (totals.claimed, totals.completed, totals.lost) == (6, 5, 1)


@pytest.mark.parametrize("kind", KINDS)
def test_another_refusal_is_raised_after_the_next_claims_had_their_turn(kind: str) -> None:
    server = FusingServer(["a", "b"], ["c", "d"], ["e", "f"])
    server.refusals["b"] = FerricStoreError("ERR result too large")
    options = {"claim_drain_batches": 2} if kind == "sync" else {}
    with pytest.raises(FerricStoreError, match="too large"):
        run(
            kind,
            server,
            lambda: queue_worker(kind, server, fuse_complete_claim=True, batch_size=2, **options),
            lambda job: "done",
        )
    assert sorted(server.completed) == ["a", "c", "d"]


def test_flows_lost_in_the_background_are_counted() -> None:
    class Submitting(FusingServer):
        def submit_complete_flows_and_claim_flows(self, jobs: Any, **kw: Any) -> Any:
            completion: Future[int] = Future()
            claims: Future[list[ClaimedFlow]] = Future()
            answers = self.complete_jobs(jobs, result=kw.get("result"))
            refused = next((item for item in answers if isinstance(item, Exception)), None)
            if isinstance(refused, FerricStoreError):
                refused.results = answers
                completion.set_exception(refused)
            else:
                completion.set_result(len(jobs))
            claims.set_result(self.claim_flows("t"))
            return completion, claims

    server = Submitting(["a", "b"], ["c", "d"])
    server.refusals["b"] = LOST[0]
    worker = queue_worker(
        "sync",
        server,
        fuse_complete_claim=True,
        batch_size=2,
        claim_drain_batches=5,
        complete_async_depth=2,
    )
    server.out_of_claims = worker.stop
    worker.run_forever(lambda job: "done")
    worker.close()
    assert sorted(server.completed) == ["a", "c", "d"]
    assert (worker.stats.completed, worker.stats.lost) == (3, 1)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("same", [True, False])
def test_a_workflow_worker_counts_a_flow_it_lost(kind: str, same: bool) -> None:
    server = Server(["a", "b", "c"])
    server.refusals["b"] = LOST[0]
    handlers = {"queued": lambda ctx: complete(result="x" if same else ctx.id)}
    result = once(kind, lambda: workflow_worker(kind, server, handlers))
    assert sorted(server.completed) == ["a", "c"]
    assert (result.claimed, result.applied, result.lost) == (3, 2, 1)


@pytest.mark.parametrize("kind", KINDS)
def test_a_refusal_of_a_workflow_batch_does_not_hold_up_the_other_states(kind: str) -> None:
    states = {"a": "queued", "b": "queued", "c": "ready"}
    server = Server(list(states), states=states)
    server.refusals["a"] = FerricStoreError("ERR payload too large")
    handlers = {
        "queued": lambda ctx: transition("ready"),
        "ready": lambda ctx: complete(),
    }
    with pytest.raises(FerricStoreError, match="payload too large"):
        once(kind, lambda: workflow_worker(kind, server, handlers, block_ms=10))
    assert server.moved == {"b": "ready"}
    assert list(server.completed) == ["c"]


@pytest.mark.parametrize("kind", KINDS)
def test_a_workflow_flow_fails_when_the_answer_cannot_be_stored(kind: str) -> None:
    server = Server(["a", "bad"])
    handlers = {"queued": lambda ctx: object() if ctx.id == "bad" else "done"}
    result = once(kind, lambda: workflow_worker(kind, server, handlers))
    assert server.completed == {"a": "done"}
    assert "what the handler returned cannot be stored" in server.failed["bad"]
    assert result.applied == 2


@pytest.mark.parametrize("kind", KINDS)
def test_a_workflow_worker_goes_on_after_it_lost_the_server(kind: str) -> None:
    server = Server(["a"], ConnectionError("gone"), ["b"])
    handlers = {"queued": lambda ctx: complete()}
    totals = run(kind, server, lambda: workflow_worker(kind, server, handlers))
    assert sorted(server.completed) == ["a", "b"]
    assert totals.applied == 2


@pytest.mark.parametrize("starts", ["queue", "workflow"])
def test_an_async_worker_can_be_started_again_after_it_ended(starts: str) -> None:
    from ferricstore.async_worker import AsyncQueueFlow
    from tests.worker_fakes import AsyncServer

    async def scenario() -> None:
        server = Server(["a"])
        worker: Any
        if starts == "queue":
            worker = AsyncQueueFlow(AsyncServer(server), type="t", idle_sleep_s=0.001)

            def start() -> Any:
                return worker.start(lambda job: "done")
        else:
            worker = workflow_worker("async", server, {"queued": lambda ctx: complete()})
            start = worker.start_workers
        server.out_of_claims = worker.stop
        start()
        with pytest.raises(RuntimeError, match="already started"):
            start()
        await worker.join()
        server.claims.append(["b"])
        start()
        await worker.join()
        assert sorted(server.completed) == ["a", "b"]
        await worker.close()

    asyncio.run(scenario())


def test_a_job_has_its_state() -> None:
    assert job("a", "ready").run_state == "ready"


def test_sync_run_once_drains_pending_fused_completion_refusal() -> None:
    server = FusingServer(["a", "b"], ["c", "d"], ["e", "f"])
    server.refusals["b"] = FerricStoreError("ERR result too large")
    worker = queue_worker(
        "sync",
        server,
        fuse_complete_claim=True,
        batch_size=2,
        claim_drain_batches=3,
    )
    try:
        with pytest.raises(FerricStoreError, match="too large"):
            worker.run_once(lambda _job: "done")
        assert sorted(server.completed) == ["a", "c", "d"]
    finally:
        worker.close()


@pytest.mark.parametrize("kind", KINDS)
def test_local_invalid_command_error_is_isolated_while_server_invalid_command_raises(
    kind: str,
) -> None:
    from ferricstore import AsyncFlowClient, AsyncProtocolAdapter, FlowClient, ProtocolAdapter
    from ferricstore.errors import InvalidCommandError
    from ferricstore.worker_recovery import is_local_failure

    # Local InvalidCommandError (raw=None) vs server InvalidCommandError (raw set).
    assert is_local_failure(InvalidCommandError("protocol strings must contain valid UTF-8"))
    assert not is_local_failure(
        InvalidCommandError("ERR syntax error", raw={"status": "error", "message": "ERR syntax"})
    )

    class _PassthroughCodec:
        def encode(self, value: Any) -> Any:
            return value

        def decode(self, value: Any) -> Any:
            return value

    class _LocalEncodingServer(Server):
        """Mimics ProtocolAdapter raising local InvalidCommandError on unpaired UTF-8 surrogates."""

        def __init__(self, *batches: Any) -> None:
            super().__init__(*batches)
            self.codec = _PassthroughCodec()  # type: ignore[assignment]
            self.executor = (
                object.__new__(AsyncProtocolAdapter)
                if kind == "async"
                else object.__new__(ProtocolAdapter)
            )
            self.executor.compression = "none"
            self.executor.max_pending_request_bytes = 1024 * 1024

        def _check_wire(self, item: Any, result: Any) -> None:
            from ferricstore.protocol_codec import encode_value

            command = self.executor._build_protocol_command(
                "FLOW.COMPLETE",
                item.id,
                item.lease_token,
                "FENCING",
                item.fencing_token,
                "RESULT",
                result,
            )
            if isinstance(command.payload, dict):
                encode_value(command.payload)

        def complete_jobs(self, jobs: Any, *, result: Any = None, **kw: Any) -> list[Any]:
            for item in jobs:
                self._check_wire(item, result)
            return super().complete_jobs(jobs, result=result, **kw)

        def complete_job_results(self, results: Any) -> Any:
            for item, result in results:
                self._check_wire(item, result)
            return super().complete_job_results(results)

        def apply_job_mutations(self, mutations: Any) -> Any:
            for mutation in mutations:
                if "result" in mutation.options:
                    self._check_wire(mutation.job, mutation.options["result"])
            return super().apply_job_mutations(mutations)

    # Queue worker: one job returns NaN (raises local InvalidCommandError in protocol_codec).
    q_server = _LocalEncodingServer(["a", "bad", "b"])
    q_result = once(
        kind,
        lambda: queue_worker(kind, q_server),
        lambda j: float("nan") if j.id == "bad" else "ok",
    )
    assert q_server.completed == {"a": "ok", "b": "ok"}
    assert list(q_server.failed) == ["bad"]
    assert "what the handler returned cannot be stored" in q_server.failed["bad"]
    assert (q_result.completed, q_result.failed) == (2, 1)

    # Workflow worker: same isolation for local InvalidCommandError.
    w_server = _LocalEncodingServer(["a", "bad", "b"])
    w_result = once(
        kind,
        lambda: workflow_worker(
            kind,
            w_server,
            {"queued": lambda ctx: complete(result=float("nan") if ctx.id == "bad" else "ok")},
        ),
    )
    assert w_server.completed == {"a": "ok", "b": "ok"}
    assert list(w_server.failed) == ["bad"]
    assert w_result.applied == 3

    # Verify server InvalidCommandError (with raw payload) still raises.
    server_err_server = Server(["a"])
    server_err_server.refusals["a"] = InvalidCommandError(
        "ERR syntax error", raw=[b"error", b"ERR syntax error"]
    )
    with pytest.raises(InvalidCommandError, match="ERR syntax error"):
        once(kind, lambda: queue_worker(kind, server_err_server), lambda _j: "done")
    assert FlowClient is not None and AsyncFlowClient is not None


@pytest.mark.parametrize("kind", KINDS)
def test_single_item_fallback_never_resends_already_succeeded_jobs(kind: str) -> None:
    class _CountingServer(Server):
        complete_job_results = None  # type: ignore[assignment]
        apply_job_mutations = None  # type: ignore[assignment]

        def __init__(self, *batches: Any) -> None:
            super().__init__(*batches)
            self.complete_calls: list[str] = []

        def complete(self, id: str, *, result: Any = None, **kw: Any) -> bytes:
            self.complete_calls.append(id)
            if id in self.completed:
                raise StaleLeaseError("ERR stale flow lease (duplicate completion!)")
            self._store(result)
            self.completed[id] = result
            return b"OK"

        def complete_jobs(self, jobs: Any, *, result: Any = None, **kwargs: Any) -> Any:
            for item in jobs:
                self.complete_calls.append(item.id)
                if item.id in self.completed:
                    raise StaleLeaseError("ERR stale flow lease (duplicate completion!)")
            return super().complete_jobs(jobs, result=result, **kwargs)

    # Queue worker single-item fallback (no complete_job_results on Server)
    q_server = _CountingServer(["a", "bad", "b"])
    q_result = once(
        kind,
        lambda: queue_worker(kind, q_server),
        lambda j: object() if j.id == "bad" else f"done-{j.id}",
    )
    assert q_server.complete_calls == ["a", "bad", "b"]
    assert q_server.completed == {"a": "done-a", "b": "done-b"}
    assert list(q_server.failed) == ["bad"]
    assert (q_result.completed, q_result.failed, q_result.lost) == (2, 1, 0)

    # Workflow worker single-item fallback (no apply_job_mutations on Server)
    w_server = _CountingServer(["a", "bad", "b"])
    w_result = once(
        kind,
        lambda: workflow_worker(
            kind,
            w_server,
            {
                "queued": lambda ctx: complete(
                    result=object() if ctx.id == "bad" else f"done-{ctx.id}"
                )
            },
        ),
    )
    assert w_server.complete_calls == ["a", "bad", "b"]
    assert w_server.completed == {"a": "done-a", "b": "done-b"}
    assert list(w_server.failed) == ["bad"]
    assert (w_result.applied, w_result.lost) == (3, 0)


def test_worker_recovery_mark_works_on_frozen_and_slotted_exceptions() -> None:
    from dataclasses import dataclass

    from ferricstore.worker_recovery import (
        _AFTER_STEP,
        _mark,
        from_handler,
        is_after_step,
        is_from_handler,
        lost_the_server,
    )

    @dataclass(frozen=True)
    class FrozenConnectionError(ConnectionError):
        detail: str

    @dataclass(frozen=True, slots=True)
    class FrozenSlottedConnectionError(ConnectionError):
        detail: str

    for err in (FrozenConnectionError("x"), FrozenSlottedConnectionError("y")):
        assert not is_from_handler(err)
        assert lost_the_server(err)
        from_handler(err)
        assert is_from_handler(err)
        assert not lost_the_server(err)

    after_step_err = FrozenSlottedConnectionError("after")
    _mark(after_step_err, _AFTER_STEP)
    assert is_from_handler(after_step_err)
    assert is_after_step(after_step_err)
