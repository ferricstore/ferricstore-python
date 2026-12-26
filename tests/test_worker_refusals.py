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


def _wire_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _wire_get(mapping: dict[Any, Any], key: str) -> Any:
    if key in mapping:
        return mapping[key]
    return mapping.get(key.encode("utf-8"))


class _NativeWorkerFrameLimitServer:
    """In-process loopback native server advertising ``max_frame_bytes`` for worker tests."""

    def __init__(self, claims: list[list[str]], *, max_frame_bytes: int) -> None:
        import socket
        import threading

        self.max_frame_bytes = max_frame_bytes
        self.claims = [list(batch) for batch in claims]
        self.connections = 0
        self.oversized_frames = 0
        self.completed: dict[str, Any] = {}
        self.failed: dict[str, str] = {}
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self.port = self._sock.getsockname()[1]
        self._sock.listen(8)
        self._sock.settimeout(0.05)
        self._threads: list[threading.Thread] = []
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    def _accept_loop(self) -> None:
        import threading

        while not self._stop.is_set():
            try:
                conn, _addr = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            self.connections += 1
            thread = threading.Thread(target=self._serve_conn, args=(conn,), daemon=True)
            self._threads.append(thread)
            thread.start()

    @staticmethod
    def _recv_exact(conn: Any, size: int) -> bytes | None:
        buf = bytearray()
        while len(buf) < size:
            chunk = conn.recv(size - len(buf))
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)

    def _handle_command(self, opcode: int, payload: Any) -> Any:
        from ferricstore.protocol_constants import _OP_PIPELINE, _OP_STARTUP, _OPCODES
        from tests.flow_query_contract import with_flow_query_contract

        if opcode in {_OPCODES["HELLO"], _OP_STARTUP}:
            return {
                "protocol": "ferricstore-native",
                "version": 1,
                "auth_required": False,
                "capabilities": with_flow_query_contract(
                    {
                        "response_codecs": {"compact_response_opcodes": {}},
                        "limits": {
                            "max_response_bytes": 64 * 1024 * 1024,
                            "max_frame_bytes": self.max_frame_bytes,
                        },
                        "schemas": {
                            "FLOW.POLICY.SET": {
                                "fields": ["type", "expected_generation", "replace"]
                            }
                        },
                    }
                ),
            }
        if opcode == _OPCODES["PING"]:
            return b"PONG"
        if opcode == _OP_PIPELINE:
            commands = _wire_get(payload, "commands") or []
            return [
                [
                    b"ok",
                    self._handle_command(
                        int(_wire_get(cmd, "opcode")),
                        _wire_get(cmd, "body"),
                    ),
                ]
                for cmd in commands
            ]
        if opcode == _OPCODES["FLOW.CLAIM_DUE"]:
            if not self.claims:
                return []
            batch = self.claims.pop(0)
            return [
                {
                    "id": flow_id,
                    "partition_key": "p",
                    "lease_token": flow_id.encode("utf-8"),
                    "fencing_token": 1,
                    "type": "t",
                    "state": "running",
                    "run_state": "queued",
                }
                for flow_id in batch
            ]
        if opcode == _OPCODES["FLOW.COMPLETE"]:
            flow_id = _wire_text(_wire_get(payload, "id"))
            raw_result = _wire_get(payload, "result")
            self.completed[flow_id] = None if raw_result is None else _wire_text(raw_result)
            return b"OK"
        if opcode == _OPCODES["FLOW.COMPLETE_MANY"]:
            items = _wire_get(payload, "items") or []
            raw_result = _wire_get(payload, "result")
            decoded = None if raw_result is None else _wire_text(raw_result)
            for item in items:
                flow_id = _wire_text(item[0] if isinstance(item, list) else _wire_get(item, "id"))
                self.completed[flow_id] = decoded
            return [b"OK" for _ in items]
        if opcode == _OPCODES["FLOW.FAIL"]:
            flow_id = _wire_text(_wire_get(payload, "id"))
            self.failed[flow_id] = _wire_text(_wire_get(payload, "error") or b"")
            return b"OK"
        if opcode == _OPCODES["FLOW.FAIL_MANY"]:
            items = _wire_get(payload, "items") or []
            err_msg = _wire_text(_wire_get(payload, "error") or b"")
            for item in items:
                flow_id = _wire_text(item[0] if isinstance(item, list) else _wire_get(item, "id"))
                self.failed[flow_id] = err_msg
            return [b"OK" for _ in items]
        raise AssertionError(f"unexpected opcode {opcode:#06x}")

    def _serve_conn(self, conn: Any) -> None:
        from ferricstore.protocol_codec import decode_value, encode_value
        from ferricstore.protocol_constants import (
            _FLAG_CUSTOM_PAYLOAD,
            _HEADER,
            _MAGIC,
            _RESPONSE_VERSION,
            _STATUS,
        )

        conn.settimeout(0.2)
        try:
            while not self._stop.is_set():
                try:
                    header_bytes = self._recv_exact(conn, _HEADER.size)
                except TimeoutError:
                    continue
                if header_bytes is None:
                    return
                _magic, _ver, flags, lane_id, opcode, req_id, body_len = _HEADER.unpack(
                    header_bytes
                )
                body = self._recv_exact(conn, body_len) if body_len else b""
                if body is None:
                    return
                if _HEADER.size + body_len > self.max_frame_bytes:
                    self.oversized_frames += 1
                    return
                if flags & _FLAG_CUSTOM_PAYLOAD:
                    payload: Any = body
                else:
                    payload = decode_value(body)[0] if body else {}
                value = self._handle_command(opcode, payload)
                response_body = _STATUS.pack(0) + encode_value(value)
                response_header = _HEADER.pack(
                    _MAGIC,
                    _RESPONSE_VERSION,
                    0,
                    lane_id,
                    opcode,
                    req_id,
                    len(response_body),
                )
                conn.sendall(response_header + response_body)
        except OSError:
            return
        finally:
            conn.close()

    def close(self) -> None:
        self._stop.set()
        self._sock.close()
        self._accept_thread.join(timeout=1.0)
        for thread in self._threads:
            thread.join(timeout=1.0)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("worker_kind", ["queue", "workflow"])
def test_workers_isolate_oversized_handler_result_over_native_without_disconnect(
    kind: str,
    worker_kind: str,
) -> None:
    from ferricstore import (
        AsyncFlowClient,
        AsyncProtocolAdapter,
        FlowClient,
        FlowWorkflow,
        ProtocolAdapter,
    )
    from ferricstore.async_worker import AsyncQueueFlowWorker, AsyncWorkflow
    from ferricstore.worker import QueueFlowWorker
    from ferricstore.workflow_worker import WorkflowWorker

    # Batch 1: "big" exceeds 512-byte frame limit, "ok" fits -> big failed, ok completed.
    # Batch 2: "m1" and "m2" each fit in 512 bytes individually, but combined pipeline exceeds
    # 512 bytes -> one-by-one fallback completes both.
    server = _NativeWorkerFrameLimitServer([["big", "ok"], ["m1", "m2"]], max_frame_bytes=512)
    try:

        def value_for(flow_id: str) -> str:
            if flow_id == "big":
                return "x" * 1024
            if flow_id in {"m1", "m2"}:
                return "y" * 240
            return "done"

        if kind == "sync":
            adapter = ProtocolAdapter("127.0.0.1", server.port, heartbeat_interval=None)
            client = FlowClient(adapter)
            try:
                if worker_kind == "queue":
                    worker = QueueFlowWorker(
                        client,
                        type="t",
                        state="queued",
                        lease_renewal=False,
                        idle_sleep_s=0.001,
                    )
                    try:
                        first = worker.run_once(lambda j: value_for(j.id))
                        second = worker.run_once(lambda j: value_for(j.id))
                    finally:
                        worker.close()
                    assert (first.completed, first.failed) == (1, 1)
                    assert (second.completed, second.failed) == (2, 0)
                else:
                    wf = FlowWorkflow(client, type="t")
                    wf.state("queued", claim_payload=False, claim_record=False)(
                        lambda ctx: complete(result=value_for(ctx.id))
                    )
                    w_worker = WorkflowWorker(
                        wf,
                        lease_renewal=False,
                        idle_sleep_s=0.001,
                        batch_size=10,
                    )
                    try:
                        first_w = w_worker.run_once()
                        second_w = w_worker.run_once()
                    finally:
                        w_worker.close()
                    assert first_w.applied == 2
                    assert second_w.applied == 2
                # Shared connection is still open and healthy (0 disconnects!).
                assert adapter.execute_command("PING") == b"PONG"
            finally:
                adapter.close()
        else:

            async def run_async() -> None:
                adapter = AsyncProtocolAdapter("127.0.0.1", server.port, heartbeat_interval=None)
                client = AsyncFlowClient(adapter)
                try:
                    if worker_kind == "queue":
                        worker = AsyncQueueFlowWorker(
                            client,
                            type="t",
                            state="queued",
                            lease_renewal=False,
                            idle_sleep_s=0.001,
                        )
                        try:
                            first = await worker.run_once(lambda j: value_for(j.id))
                            second = await worker.run_once(lambda j: value_for(j.id))
                        finally:
                            await worker.close()
                        assert (first.completed, first.failed) == (1, 1)
                        assert (second.completed, second.failed) == (2, 0)
                    else:
                        wf = AsyncWorkflow(
                            client,
                            type="t",
                            states=["queued"],
                            lease_renewal=False,
                            idle_sleep_s=0.001,
                            batch_size=10,
                        )
                        wf.state("queued")(lambda ctx: complete(result=value_for(ctx.id)))
                        try:
                            first_w = await wf.run_once()
                            second_w = await wf.run_once()
                        finally:
                            await wf.close()
                        assert first_w.applied == 2
                        assert second_w.applied == 2
                    assert await adapter.execute_command("PING") == b"PONG"
                finally:
                    await adapter.close()

            asyncio.run(run_async())

        assert server.connections == 1
        assert server.oversized_frames == 0
        assert server.completed == {"ok": "done", "m1": "y" * 240, "m2": "y" * 240}
        assert list(server.failed) == ["big"]
        assert "what the handler returned cannot be stored" in server.failed["big"]
    finally:
        server.close()


def _install_http_worker_stub(
    adapter: Any,
    claims: list[list[str]],
    *,
    compact: bool,
    max_request_bytes: int,
) -> dict[str, Any]:
    import base64
    import json

    from ferricstore.http_adapter import _compact_value, _decode_binary_value, _json_value

    state: dict[str, Any] = {
        "claims": [list(batch) for batch in claims],
        "completed": {},
        "failed": {},
        "oversized_requests": 0,
    }
    sync_adapter = getattr(adapter, "_sync", adapter)
    transport = sync_adapter._transport

    def _decode_arg(item: Any) -> Any:
        return item if compact else _decode_binary_value(item)

    def _run_http_command(raw_cmd: Any) -> Any:
        if isinstance(raw_cmd, dict):
            name = _wire_text(raw_cmd["command"]).upper()
            payload = raw_cmd.get("payload") or {}
            if name == "FLOW.COMPLETE":
                flow_id = _wire_text(payload["id"])
                raw_res = payload.get("result")
                if isinstance(raw_res, dict) and "$bytes" in raw_res:
                    raw_res = base64.b64decode(raw_res["$bytes"])
                state["completed"][flow_id] = None if raw_res is None else _wire_text(raw_res)
                return b"OK"
            if name == "FLOW.FAIL":
                flow_id = _wire_text(payload["id"])
                err_val = payload.get("error", "")
                if isinstance(err_val, dict) and "$bytes" in err_val:
                    err_val = base64.b64decode(err_val["$bytes"])
                state["failed"][flow_id] = _wire_text(err_val)
                return b"OK"
            raise AssertionError(f"unexpected structured HTTP command {name}")

        args = [_decode_arg(part) for part in raw_cmd]
        name = _wire_text(args[0]).upper()
        if name == "FLOW.CLAIM_DUE":
            if not state["claims"]:
                return []
            batch = state["claims"].pop(0)
            return [
                {
                    "id": flow_id,
                    "partition_key": "p",
                    "lease_token": flow_id.encode("utf-8"),
                    "fencing_token": 1,
                    "type": "t",
                    "state": "running",
                    "run_state": "queued",
                }
                for flow_id in batch
            ]
        if name == "FLOW.COMPLETE":
            flow_id = _wire_text(args[1])
            result_val = None
            for idx, token in enumerate(args):
                if _wire_text(token).upper() == "RESULT" and idx + 1 < len(args):
                    raw_res = args[idx + 1]
                    result_val = None if raw_res is None else _wire_text(raw_res)
            state["completed"][flow_id] = result_val
            return b"OK"
        if name in {"FLOW.COMPLETE_MANY", "FLOW.FAIL_MANY"}:
            mixed = _wire_text(args[1]).upper() == "MIXED"
            stride = 4 if mixed else 3
            items_idx = next(
                idx for idx, token in enumerate(args) if _wire_text(token).upper() == "ITEMS"
            )
            item_tokens = args[items_idx + 1 :]
            ids = [_wire_text(item_tokens[i]) for i in range(0, len(item_tokens), stride)]
            if name == "FLOW.COMPLETE_MANY":
                result_val = None
                for idx in range(2, items_idx):
                    if _wire_text(args[idx]).upper() == "RESULT" and idx + 1 < items_idx:
                        raw_res = args[idx + 1]
                        result_val = None if raw_res is None else _wire_text(raw_res)
                for flow_id in ids:
                    state["completed"][flow_id] = result_val
            else:
                err_msg = ""
                for idx in range(2, items_idx):
                    if _wire_text(args[idx]).upper() == "ERROR" and idx + 1 < items_idx:
                        err_msg = _wire_text(args[idx + 1])
                for flow_id in ids:
                    state["failed"][flow_id] = err_msg
            return [b"OK"] * len(ids)
        if name == "FLOW.FAIL":
            flow_id = _wire_text(args[1])
            err_msg = ""
            for idx, token in enumerate(args):
                if _wire_text(token).upper() == "ERROR" and idx + 1 < len(args):
                    err_msg = _wire_text(args[idx + 1])
            state["failed"][flow_id] = err_msg
            return b"OK"
        raise AssertionError(f"unexpected HTTP command {args!r}")

    def fake_request_raw(
        _method: str,
        _path: str,
        *,
        data: bytes | None,
        headers: Any,
        deadline: Any,
    ) -> tuple[int, dict[str, str], bytes]:
        assert data is not None
        if len(data) > max_request_bytes:
            state["oversized_requests"] += 1
        if compact:
            assert transport._messagepack_codec is not None
            body = transport._messagepack_codec.unpack_object(data, status_code=200)
            results = [
                {"status": "ok", "value": _compact_value(_run_http_command(cmd))}
                for cmd in body["commands"]
            ]
            encoded = transport._messagepack_codec.pack(
                {"encoding": "ferricstore-msgpack-v1", "results": results}
            )
            return 200, {}, encoded
        body = json.loads(data.decode("utf-8"))
        results = [
            {"status": "ok", "value": _json_value(_run_http_command(cmd))}
            for cmd in body["commands"]
        ]
        encoded = json.dumps({"encoding": "ferricstore-json-v1", "results": results}).encode(
            "utf-8"
        )
        return 200, {}, encoded

    transport._request_raw = fake_request_raw
    return state


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("worker_kind", ["queue", "workflow"])
@pytest.mark.parametrize("compact", [False, True])
def test_workers_isolate_oversized_handler_result_over_http(
    kind: str,
    worker_kind: str,
    compact: bool,
) -> None:
    from ferricstore import (
        AsyncFlowClient,
        AsyncHttpAdapter,
        FlowClient,
        FlowWorkflow,
        HttpAdapter,
    )
    from ferricstore.async_worker import AsyncQueueFlowWorker, AsyncWorkflow
    from ferricstore.worker import QueueFlowWorker
    from ferricstore.workflow_worker import WorkflowWorker

    limit = 640

    def value_for(flow_id: str) -> str:
        if flow_id == "big":
            return "x" * 1024
        if flow_id in {"m1", "m2"}:
            return "y" * 240
        return "done"

    if kind == "sync":
        adapter = HttpAdapter(
            "https://proxy.example.com",
            max_request_bytes=limit,
            compact=compact,
        )
        state = _install_http_worker_stub(
            adapter,
            [["big", "ok"], ["m1", "m2"]],
            compact=compact,
            max_request_bytes=limit,
        )
        client = FlowClient(adapter)
        try:
            if worker_kind == "queue":
                worker = QueueFlowWorker(
                    client,
                    type="t",
                    state="queued",
                    lease_renewal=False,
                    idle_sleep_s=0.001,
                )
                try:
                    first = worker.run_once(lambda j: value_for(j.id))
                    second = worker.run_once(lambda j: value_for(j.id))
                finally:
                    worker.close()
                assert (first.completed, first.failed) == (1, 1)
                assert (second.completed, second.failed) == (2, 0)
            else:
                wf = FlowWorkflow(client, type="t")
                wf.state("queued", claim_payload=False, claim_record=False)(
                    lambda ctx: complete(result=value_for(ctx.id))
                )
                w_worker = WorkflowWorker(
                    wf,
                    lease_renewal=False,
                    idle_sleep_s=0.001,
                    batch_size=10,
                )
                try:
                    first_w = w_worker.run_once()
                    second_w = w_worker.run_once()
                finally:
                    w_worker.close()
                assert first_w.applied == 2
                assert second_w.applied == 2
        finally:
            adapter.close()
    else:

        async def run_async() -> dict[str, Any]:
            adapter = AsyncHttpAdapter(
                "https://proxy.example.com",
                max_request_bytes=limit,
                compact=compact,
            )
            stub_state = _install_http_worker_stub(
                adapter,
                [["big", "ok"], ["m1", "m2"]],
                compact=compact,
                max_request_bytes=limit,
            )
            client = AsyncFlowClient(adapter)
            try:
                if worker_kind == "queue":
                    worker = AsyncQueueFlowWorker(
                        client,
                        type="t",
                        state="queued",
                        lease_renewal=False,
                        idle_sleep_s=0.001,
                    )
                    try:
                        first = await worker.run_once(lambda j: value_for(j.id))
                        second = await worker.run_once(lambda j: value_for(j.id))
                    finally:
                        await worker.close()
                    assert (first.completed, first.failed) == (1, 1)
                    assert (second.completed, second.failed) == (2, 0)
                else:
                    wf = AsyncWorkflow(
                        client,
                        type="t",
                        states=["queued"],
                        lease_renewal=False,
                        idle_sleep_s=0.001,
                        batch_size=10,
                    )
                    wf.state("queued")(lambda ctx: complete(result=value_for(ctx.id)))
                    try:
                        first_w = await wf.run_once()
                        second_w = await wf.run_once()
                    finally:
                        await wf.close()
                    assert first_w.applied == 2
                    assert second_w.applied == 2
            finally:
                await adapter.close()
            return stub_state

        state = asyncio.run(run_async())

    assert state["oversized_requests"] == 0
    assert state["completed"] == {"ok": "done", "m1": "y" * 240, "m2": "y" * 240}
    assert list(state["failed"]) == ["big"]
    assert "what the handler returned cannot be stored" in state["failed"]["big"]


@pytest.mark.parametrize("kind", KINDS)
def test_fused_queue_worker_isolates_uniform_oversized_result_over_native(kind: str) -> None:
    from ferricstore import (
        AsyncFlowClient,
        AsyncProtocolAdapter,
        FlowClient,
        ProtocolAdapter,
    )
    from ferricstore.async_worker import AsyncQueueFlowWorker
    from ferricstore.worker import QueueFlowWorker

    server = _NativeWorkerFrameLimitServer([["big"], ["ok"]], max_frame_bytes=512)
    try:
        if kind == "sync":
            adapter = ProtocolAdapter("127.0.0.1", server.port, heartbeat_interval=None)
            client = FlowClient(adapter)
            try:
                worker = QueueFlowWorker(
                    client,
                    type="t",
                    state="queued",
                    fuse_complete_claim=True,
                    claim_drain_batches=5,
                    lease_renewal=False,
                    idle_sleep_s=0.001,
                )

                def handle(j: ClaimedFlow) -> str:
                    if j.id == "ok":
                        worker.stop()
                        return "done"
                    return "x" * 1024

                try:
                    worker.run_forever(handle)
                finally:
                    worker.close()
                assert (worker.stats.completed, worker.stats.failed) == (1, 1)
                assert adapter.execute_command("PING") == b"PONG"
            finally:
                adapter.close()
        else:

            async def run_async() -> None:
                adapter = AsyncProtocolAdapter("127.0.0.1", server.port, heartbeat_interval=None)
                client = AsyncFlowClient(adapter)
                try:
                    worker = AsyncQueueFlowWorker(
                        client,
                        type="t",
                        state="queued",
                        fuse_complete_claim=True,
                        lease_renewal=False,
                        idle_sleep_s=0.001,
                    )

                    def handle_async(j: ClaimedFlow) -> str:
                        if j.id == "ok":
                            worker.stop()
                            return "done"
                        return "x" * 1024

                    try:
                        await asyncio.wait_for(worker.run(handle_async), timeout=5.0)
                        stats = await worker.join()
                    finally:
                        await worker.close()
                    assert (stats.completed, stats.failed) == (1, 1)
                    assert await adapter.execute_command("PING") == b"PONG"
                finally:
                    await adapter.close()

            asyncio.run(run_async())

        assert server.connections == 1
        assert server.oversized_frames == 0
        assert server.completed == {"ok": "done"}
        assert list(server.failed) == ["big"]
        assert "what the handler returned cannot be stored" in server.failed["big"]
    finally:
        server.close()
