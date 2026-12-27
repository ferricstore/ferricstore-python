from __future__ import annotations

import asyncio
import os
import ssl
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    ChildSpec,
    ClaimedFlow,
    CreateItem,
    FencedItem,
    FerricStoreError,
    FlowClient,
    FlowFields,
    FlowQuery,
    FlowQueryError,
    FlowQueryResult,
    FlowStateMode,
    FlowStatePolicy,
    JsonCodec,
    RetryPolicy,
    StalePolicyGenerationError,
    WorkflowClient,
)
from ferricstore.command_core import normalize_command_name
from ferricstore.http_command_policy import HTTP_UNSUPPORTED_COMMANDS

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

_FERRICSTORE2_WORKFLOW_COMMANDS: set[str] = set(
    """
    CLUSTER.ROLE FERRICSTORE.CAPABILITIES
    FLOW.APPROVAL.APPROVE FLOW.APPROVAL.GET FLOW.APPROVAL.LIST FLOW.APPROVAL.REJECT
    FLOW.APPROVAL.REQUEST FLOW.ATTRIBUTES FLOW.ATTRIBUTE_VALUES FLOW.BUDGET.COMMIT
    FLOW.BUDGET.GET FLOW.BUDGET.LIST FLOW.BUDGET.RELEASE FLOW.BUDGET.RESERVE
    FLOW.CANCEL FLOW.CANCEL_MANY FLOW.CIRCUIT.CLOSE FLOW.CIRCUIT.GET FLOW.CIRCUIT.OPEN
    FLOW.CLAIM_DUE FLOW.COMPLETE FLOW.COMPLETE_MANY FLOW.CREATE FLOW.CREATE_MANY
    FLOW.EFFECT.COMPENSATE FLOW.EFFECT.CONFIRM FLOW.EFFECT.FAIL FLOW.EFFECT.GET
    FLOW.EFFECT.RESERVE FLOW.EXTEND_LEASE FLOW.FAIL FLOW.FAIL_MANY FLOW.FORK
    FLOW.FORK.CANCEL FLOW.FORK.GET FLOW.GET FLOW.GOVERNANCE.LEDGER
    FLOW.GOVERNANCE.OVERVIEW FLOW.HISTORY FLOW.INFO FLOW.LIMIT.GET FLOW.LIMIT.LEASE
    FLOW.LIMIT.LIST FLOW.LIMIT.RELEASE FLOW.LIMIT.SPEND FLOW.POLICY.GET
    FLOW.POLICY.SET FLOW.QUERY FLOW.QUERY.INDEXES FLOW.RECLAIM FLOW.RELEASE
    FLOW.RELEASE_MANY FLOW.RETENTION_CLEANUP FLOW.RETRY FLOW.RETRY_MANY FLOW.REWIND
    FLOW.RUN_STEPS_MANY FLOW.SCHEDULE.CREATE FLOW.SCHEDULE.DELETE FLOW.SCHEDULE.FIRE
    FLOW.SCHEDULE.FIRE_DUE FLOW.SCHEDULE.GET FLOW.SCHEDULE.LIST FLOW.SCHEDULE.PAUSE
    FLOW.SCHEDULE.RESUME FLOW.SIGNAL FLOW.SPAWN_CHILDREN FLOW.START_AND_CLAIM
    FLOW.STATS FLOW.STEP_CONTINUE FLOW.TRANSITION FLOW.TRANSITION_MANY
    FLOW.VALUE.MGET FLOW.VALUE.PUT PING
    """.split()  # noqa: SIM905 - workflow command contract stays readable
)

_NATIVE_PROTOCOL_SHARED_INTEGRATION_EXCLUDED: dict[str, str] = {
    "ACL": "requires protected/security-mode fixture, not the default open integration server",
    "AUTH": "requires protected/security-mode fixture, not the default open integration server",
    "HELLO": "connection handshake command",
}

_NATIVE_PROTOCOL_INTEGRATION_OBSERVED: set[str] = set()
_NATIVE_PROTOCOL_INTEGRATION_OBSERVED_LOCK = threading.Lock()


def _observe_command(args: tuple[Any, ...]) -> None:
    if not args:
        return
    try:
        name = normalize_command_name(args[0])
        if name == "COMMAND_EXEC" and len(args) > 1:
            name = normalize_command_name(args[1])
    except (TypeError, ValueError):
        return
    names = {name}
    if name.startswith("CLIENT."):
        names.add("CLIENT")
    with _NATIVE_PROTOCOL_INTEGRATION_OBSERVED_LOCK:
        _NATIVE_PROTOCOL_INTEGRATION_OBSERVED.update(names)


def _observe_commands(commands: list[tuple[Any, ...]]) -> None:
    for command in commands:
        _observe_command(command)


class _ObservedExecutor:
    """Record commands at the client/executor boundary used by live integration tests."""

    _OPTIONAL_CAPABILITIES = frozenset(
        {
            "acquire_dedicated_session",
            "acquire_session",
            "acquire_session_for_key",
            "acquire_session_for_keys",
            "acquire_session_on_lane",
            "execute_batch",
            "execute_batch_on_lane",
            "execute_batch_ordered",
            "execute_flow_query_command",
            "execute_command_on_lane",
            "execute_command_with_trace",
            "execute_command_with_trace_on_lane",
            "submit_batch",
            "submit_batch_on_lane",
            "submit_command",
            "submit_command_on_lane",
            "submit_commands",
            "submit_commands_on_lane",
        }
    )

    def __init__(self, executor: Any) -> None:
        self._executor = executor

    def __getattribute__(self, name: str) -> Any:
        if name in object.__getattribute__(self, "_OPTIONAL_CAPABILITIES"):
            executor = object.__getattribute__(self, "_executor")
            if not callable(getattr(executor, name, None)):
                raise AttributeError(name)
        return object.__getattribute__(self, name)

    def execute_command(self, *args: Any) -> Any:
        _observe_command(args)
        return self._executor.execute_command(*args)

    def execute_flow_query_command(
        self,
        *args: Any,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        _observe_command(("FLOW.QUERY", *args))
        return self._executor.execute_flow_query_command(
            *args,
            deadline_ms=deadline_ms,
            routing_key=routing_key,
        )

    def execute_command_on_lane(self, args: tuple[Any, ...], lane_id: int) -> Any:
        _observe_command(args)
        return self._executor.execute_command_on_lane(args, lane_id)

    def execute_command_with_trace(self, *args: Any) -> Any:
        _observe_command(args)
        return self._executor.execute_command_with_trace(*args)

    def execute_command_with_trace_on_lane(
        self,
        args: tuple[Any, ...],
        lane_id: int,
    ) -> Any:
        _observe_command(args)
        return self._executor.execute_command_with_trace_on_lane(args, lane_id)

    def submit_command(self, *args: Any) -> Any:
        _observe_command(args)
        return self._executor.submit_command(*args)

    def submit_command_on_lane(self, args: tuple[Any, ...], lane_id: int) -> Any:
        _observe_command(args)
        return self._executor.submit_command_on_lane(args, lane_id)

    def execute_batch(self, commands: list[tuple[Any, ...]]) -> Any:
        _observe_commands(commands)
        return self._executor.execute_batch(commands)

    def execute_batch_ordered(self, commands: list[tuple[Any, ...]]) -> Any:
        _observe_commands(commands)
        return self._executor.execute_batch_ordered(commands)

    def execute_batch_on_lane(self, commands: list[tuple[Any, ...]], lane_id: int) -> Any:
        _observe_commands(commands)
        return self._executor.execute_batch_on_lane(commands, lane_id)

    def submit_commands(self, commands: list[tuple[Any, ...]]) -> Any:
        _observe_commands(commands)
        return self._executor.submit_commands(commands)

    def submit_commands_on_lane(self, commands: list[tuple[Any, ...]], lane_id: int) -> Any:
        _observe_commands(commands)
        return self._executor.submit_commands_on_lane(commands, lane_id)

    def submit_batch(self, commands: list[tuple[Any, ...]]) -> Any:
        _observe_commands(commands)
        return self._executor.submit_batch(commands)

    def submit_batch_on_lane(self, commands: list[tuple[Any, ...]], lane_id: int) -> Any:
        _observe_commands(commands)
        return self._executor.submit_batch_on_lane(commands, lane_id)

    def acquire_session(self, *args: Any, **kwargs: Any) -> _ObservedExecutor:
        return _ObservedExecutor(self._executor.acquire_session(*args, **kwargs))

    def acquire_session_for_key(self, *args: Any, **kwargs: Any) -> _ObservedExecutor:
        return _ObservedExecutor(self._executor.acquire_session_for_key(*args, **kwargs))

    def acquire_session_for_keys(self, *args: Any, **kwargs: Any) -> _ObservedExecutor:
        return _ObservedExecutor(self._executor.acquire_session_for_keys(*args, **kwargs))

    def acquire_dedicated_session(self, *args: Any, **kwargs: Any) -> _ObservedExecutor:
        return _ObservedExecutor(self._executor.acquire_dedicated_session(*args, **kwargs))

    def acquire_session_on_lane(self, *args: Any, **kwargs: Any) -> _ObservedExecutor:
        return _ObservedExecutor(self._executor.acquire_session_on_lane(*args, **kwargs))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)


def test_observer_preserves_optional_flow_query_capability() -> None:
    class WireExecutor:
        def execute_command(self, *_args: Any) -> None:
            return None

    class QueryExecutor(WireExecutor):
        def execute_flow_query_command(self, *_args: Any, **_kwargs: Any) -> None:
            return None

    assert not hasattr(_ObservedExecutor(WireExecutor()), "execute_flow_query_command")
    assert callable(getattr(_ObservedExecutor(QueryExecutor()), "execute_flow_query_command", None))


def _observe_client(client: FlowClient) -> FlowClient:
    executor = client.executor._executor
    if not isinstance(executor, _ObservedExecutor):
        client.executor._executor = _ObservedExecutor(executor)
    return client


def _client() -> FlowClient:
    return _observe_client(
        FlowClient.from_url(
            _integration_url(),
            codec=JsonCodec(),
            **_integration_client_options(),
        )
    )


def _topology_client() -> FlowClient:
    return _observe_client(
        FlowClient.from_urls(
            _integration_urls(),
            codec=JsonCodec(),
            endpoint_policy=os.environ.get("FERRICSTORE_ENDPOINT_POLICY", "any"),
        )
    )


def _integration_url() -> str:
    return os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")


def _http_integration() -> bool:
    return _integration_url().startswith(("http://", "https://"))


def _integration_client_options() -> dict[str, Any]:
    if not _integration_url().startswith(("http://", "https://")):
        return {}

    options: dict[str, Any] = {}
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


def _integration_urls() -> list[str]:
    raw = os.environ.get("FERRICSTORE_URLS")
    if not raw:
        return [_integration_url()]
    urls = [url.strip() for url in raw.split(",") if url.strip()]
    return urls or [_integration_url()]


def _require_protocol_transport() -> None:
    http_coverage = os.environ.get("FERRICSTORE_HTTP_COMMAND_COVERAGE") == "1"
    if not http_coverage and not _integration_url().startswith(("ferric://", "ferrics://")):
        pytest.skip("native protocol coverage runs with FERRICSTORE_URL=ferric://...")


def _require_native_transport(feature: str) -> None:
    if _http_integration():
        pytest.skip(f"{feature} requires a connection-affine native transport")


def _catalog_commands_for_transport(catalog: set[str], *, http: bool) -> set[str]:
    return catalog - HTTP_UNSUPPORTED_COMMANDS if http else catalog


@pytest.fixture(scope="module", autouse=True)
def _assert_observed_native_protocol_coverage() -> Any:
    with _NATIVE_PROTOCOL_INTEGRATION_OBSERVED_LOCK:
        _NATIVE_PROTOCOL_INTEGRATION_OBSERVED.clear()
    yield

    observed_path = os.environ.get("FERRICSTORE_OBSERVED_COMMANDS_FILE")
    if observed_path:
        with _NATIVE_PROTOCOL_INTEGRATION_OBSERVED_LOCK:
            observed = sorted(_NATIVE_PROTOCOL_INTEGRATION_OBSERVED)
        Path(observed_path).write_text("\n".join(observed) + "\n", encoding="utf-8")

    if os.environ.get("FERRICSTORE_SKIP_CATALOG_COVERAGE") == "1":
        return

    native_transport = _integration_url().startswith(("ferric://", "ferrics://"))
    http_coverage = (
        _http_integration() and os.environ.get("FERRICSTORE_HTTP_COMMAND_COVERAGE") == "1"
    )
    if not native_transport and not http_coverage:
        return

    catalog_names = set(_FERRICSTORE2_WORKFLOW_COMMANDS)
    if http_coverage:
        missing = (
            _catalog_commands_for_transport(catalog_names, http=True)
            - _NATIVE_PROTOCOL_INTEGRATION_OBSERVED
            - set(_NATIVE_PROTOCOL_SHARED_INTEGRATION_EXCLUDED)
        )
    else:
        missing = (
            catalog_names
            - _NATIVE_PROTOCOL_INTEGRATION_OBSERVED
            - set(_NATIVE_PROTOCOL_SHARED_INTEGRATION_EXCLUDED)
        )
    assert missing == set(), f"commands were not exercised by live integration tests: {missing}"


def _suffix() -> str:
    return uuid.uuid4().hex


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _field(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, dict):
        return value.get(name, value.get(name.encode(), default))
    getter = getattr(value, "get", None)
    if callable(getter):
        return getter(name, default)
    return default


def _event_id(event: Any) -> str:
    if isinstance(event, (list, tuple)) and event:
        return _text(event[0])
    event_id = _field(event, "event_id", _field(event, "id"))
    if event_id is None:
        raise AssertionError(f"history event does not contain an event id: {event!r}")
    return _text(event_id)


def _fenced(job: ClaimedFlow) -> FencedItem:
    return FencedItem(
        id=job.id,
        fencing_token=job.fencing_token,
        lease_token=job.lease_token,
        partition_key=job.partition_key,
    )


def _claim_one(
    client: FlowClient,
    flow_type: str,
    state: str,
    partition: str,
    *,
    worker: str = "py-sdk-integration-worker",
    now_ms: int | None = None,
    lease_ms: int = 30_000,
    include_state: bool = False,
) -> ClaimedFlow:
    deadline = time.monotonic() + 0.5
    while True:
        claim_now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        jobs = client.claim_flows(
            flow_type,
            state=state,
            worker=worker,
            partition_key=partition,
            limit=1,
            lease_ms=lease_ms,
            now_ms=claim_now_ms,
            priority=None,
            include_state=include_state,
        )
        if jobs or now_ms is not None or time.monotonic() >= deadline:
            break
        time.sleep(0.001)
    assert len(jobs) == 1
    return jobs[0]


def _wait_flow_state(
    client: FlowClient,
    flow_id: str,
    partition_key: str,
    state: str,
    *,
    timeout: float = 30.0,
) -> Any:
    deadline = time.monotonic() + timeout
    record: Any = None
    while time.monotonic() < deadline:
        record = client.get(flow_id, partition_key=partition_key)
        if record is not None and record.state == state:
            return record
        time.sleep(0.1)
    raise AssertionError(f"flow {flow_id} did not reach state {state!r}; last={record!r}")


def _wait_flow_query(
    client: FlowClient,
    query: str | FlowQuery,
    params: dict[str, Any] | None,
    ready: Callable[[FlowQueryResult], bool],
    *,
    timeout: float = 30.0,
) -> FlowQueryResult:
    deadline = time.monotonic() + timeout
    last_result: FlowQueryResult | None = None
    last_error: FerricStoreError | None = None
    while time.monotonic() < deadline:
        try:
            last_result = client.query(query, params)
            last_error = None
            if ready(last_result):
                return last_result
        except FerricStoreError as exc:
            last_error = exc
        time.sleep(0.05)
    raise AssertionError(
        f"FLOW.QUERY projection did not become ready; last={last_result!r}, error={last_error!r}"
    )


def _wait_flow_records(
    fetch: Callable[[], list[Any]],
    expected_id: str,
    *,
    timeout: float = 30.0,
) -> list[Any]:
    deadline = time.monotonic() + timeout
    last_records: list[Any] = []
    last_error: FerricStoreError | None = None
    while time.monotonic() < deadline:
        try:
            last_records = fetch()
            last_error = None
            if any(record.id == expected_id for record in last_records):
                return last_records
        except FerricStoreError as exc:
            last_error = exc
        time.sleep(0.05)
    raise AssertionError(
        f"FLOW.QUERY projection did not expose flow {expected_id!r}; "
        f"last={last_records!r}, error={last_error!r}"
    )


def _create_and_claim(
    client: FlowClient,
    flow_type: str,
    suffix: str,
    name: str,
    *,
    state: str = "queued",
    now_ms: int | None = None,
    lease_ms: int = 30_000,
) -> tuple[str, str, ClaimedFlow]:
    flow_id = f"py-sdk:{name}:{suffix}"
    partition = f"{flow_id}:partition"
    create_now_ms = now_ms
    if create_now_ms is None:
        create_now_ms = int(time.time() * 1000) - 1
    client.create(
        flow_id,
        type=flow_type,
        state=state,
        partition_key=partition,
        payload={"name": name},
        now_ms=create_now_ms,
        run_at_ms=create_now_ms,
        idempotent=True,
    )
    claim_now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    return (
        flow_id,
        partition,
        _claim_one(
            client,
            flow_type,
            state,
            partition,
            now_ms=claim_now_ms,
            lease_ms=lease_ms,
            include_state=True,
        ),
    )


def test_real_ferricstore_native_options_and_capabilities_contract() -> None:
    _require_protocol_transport()

    client = _client()
    try:
        assert client.command("PING") in (b"PONG", "PONG", True)
        capabilities = client.command("FERRICSTORE.CAPABILITIES")
        assert isinstance(capabilities, dict)
        assert _field(capabilities, "sdk") is True
        assert _field(capabilities, "acl_management") is True
        assert _field(capabilities, "flow_observability") is True
        assert client.cluster_role() is not None
        assert isinstance(client.retention_cleanup(limit=10), dict)

        if not _http_integration():
            options = client.command("OPTIONS")
            assert isinstance(options, dict)
            assert _text(_field(options, "protocol")) == "ferricstore-native"
            assert _field(options, "version") == 1
            caps = _field(options, "capabilities")
            assert isinstance(caps, dict)
            assert _field(caps, "claim_preference") is True
            assert isinstance(_field(caps, "flow_query"), dict)
            assert isinstance(_field(caps, "response_codecs"), dict)
    finally:
        client.close()


def test_real_ferricstore_flow_fork_lane() -> None:
    _require_protocol_transport()
    client = _client()
    try:
        suffix = _suffix()
        flow_type = f"py-fork-{suffix}"
        flow_id = f"py-fork:page:{suffix}"
        group = f"bench-{suffix}"
        client.create(flow_id, type=flow_type, state="lettering", payload={"request": "v1"})
        events = client.history(flow_id, count=10)
        event_id = _event_id(events[0])

        fork = client.fork(flow_id, to_event=event_id, group=group, arm="b", count=2)
        assert fork["type"] == f"{flow_type}#fork:{group}:b"
        assert len(fork["ids"]) == 2

        # A live claim of the type takes the source, which is still due, and never a fork.
        live = client.claim_due(flow_type, state="lettering", worker="live", limit=10)
        assert [record.id for record in live] == [flow_id]
        claimed = client.claim_due(
            flow_type, state="lettering", worker="bench", limit=10, fork=(group, "b")
        )
        assert len(claimed) == 2

        assert client.fork_get(group)["arms"]["b"]["counts"] == {"running": 2}
        assert sorted(client.fork_cancel(group)["cancelled"]) == sorted(fork["ids"])
    finally:
        client.close()


def test_real_ferricstore_command_and_flow_cycle() -> None:
    client = _client()
    suffix = _suffix()
    flow_id = f"py-sdk:flow:{suffix}"
    flow_type = "py-sdk-integration"

    try:
        assert client.command("PING") in (b"PONG", "PONG", True)

        client.create(
            flow_id,
            type=flow_type,
            state="queued",
            partition_key=flow_id,
            payload={"hello": "world"},
            idempotent=True,
        )

        results = (
            client.pipeline()
            .command("PING")
            .command("FLOW.GET", flow_id, "PARTITION", flow_id)
            .execute()
        )
        assert results[0] in (b"PONG", "PONG", True)
        assert isinstance(results[1], dict)

        job = _claim_one(client, flow_type, "queued", flow_id)
        assert job.id == flow_id
        assert job.partition_key == flow_id
        assert job.lease_token
        assert job.fencing_token > 0

        client.complete(
            job.id,
            lease_token=job.lease_token,
            fencing_token=job.fencing_token,
            partition_key=job.partition_key,
            result={"ok": True},
        )

        record = client.get(flow_id, partition_key=flow_id)
        assert record is not None
        assert record.state == "completed"
    finally:
        client.close()


def test_real_ferricstore_flow_query_planner_v010() -> None:
    _require_protocol_transport()

    client = _client()
    suffix = _suffix()
    partition = f"py-sdk:query:{suffix}:partition"
    flow_type = f"py-sdk-query-{suffix}"
    state = "query-ready"
    now = int(time.time() * 1000)
    ids = [f"py-sdk:query:{suffix}:{index}" for index in range(3)]
    params = {"partition": partition, "type": flow_type, "state": state}
    base_query = (
        "FROM runs WHERE partition_key = @partition AND type = @type AND state = @state "
        "ORDER BY updated_at_ms ASC LIMIT 2 RETURN RECORDS"
    )
    base_dsl = (
        FlowQuery.runs()
        .where(
            FlowFields.partition_key.eq(partition),
            FlowFields.type.eq(flow_type),
            FlowFields.state.eq(state),
        )
        .order_by(FlowFields.updated_at_ms.asc())
        .limit(2)
        .return_records()
    )

    try:
        for index, flow_id in enumerate(ids):
            client.create(
                flow_id,
                type=flow_type,
                state=state,
                partition_key=partition,
                payload={"secret": f"payload-{index}"},
                run_at_ms=now + index,
                now_ms=now + index,
                idempotent=True,
            )

        first = _wait_flow_query(
            client,
            base_dsl,
            None,
            lambda result: (
                result.records is not None
                and len(result.records) == 2
                and result.page is not None
                and result.page.has_more
            ),
        )
        assert first.page is not None
        assert first.page.cursor
        assert first.usage.result_records == 2
        assert first.quality.pagination

        second = client.query(base_dsl.cursor(first.page.cursor))
        assert second.records is not None
        assert len(second.records) == 1
        assert second.page is not None
        assert not second.page.has_more
        paged_ids = [_text(_field(record, "id")) for record in (*first.records, *second.records)]
        assert len(set(paged_ids)) == len(paged_ids)
        assert set(paged_ids) == set(ids)

        point = client.query(
            FlowQuery.runs()
            .where(
                FlowFields.partition_key.eq(partition),
                FlowFields.run_id.eq(ids[0]),
            )
            .return_record()
        )
        assert point.records is not None and len(point.records) == 1
        assert _text(_field(point.records[0], "id")) == ids[0]

        projected_point = client.query(
            FlowQuery.runs()
            .where(
                FlowFields.partition_key.eq(partition),
                FlowFields.run_id.eq(ids[0]),
            )
            .return_record(FlowFields.run_id, FlowFields.state)
        )
        assert projected_point.records is not None and len(projected_point.records) == 1
        assert _text(_field(projected_point.records[0], "id")) == ids[0]
        assert _text(_field(projected_point.records[0], "state")) == state
        assert _field(projected_point.records[0], "type") is None

        count = _wait_flow_query(
            client,
            (
                FlowQuery.runs()
                .where(
                    FlowFields.partition_key.eq(partition),
                    FlowFields.type.eq(flow_type),
                    FlowFields.state.eq(state),
                )
                .return_count()
            ),
            None,
            lambda result: result.count == len(ids),
        )
        assert count.page is None
        assert count.usage.result_records == 1

        events = _wait_flow_query(
            client,
            (
                FlowQuery.events()
                .where(
                    FlowFields.partition_key.eq(partition),
                    FlowFields.run_id.eq(ids[0]),
                )
                .order_by(FlowFields.event_id.asc())
                .limit(20)
                .return_records()
            ),
            None,
            lambda result: result.records is not None and bool(result.records),
        )
        assert events.records is not None
        assert all(
            _text(_field(_field(event, "fields"), "id")) == ids[0] for event in events.records
        )

        projected_events = client.query(
            FlowQuery.events()
            .where(
                FlowFields.partition_key.eq(partition),
                FlowFields.run_id.eq(ids[0]),
            )
            .order_by(FlowFields.event_id.asc())
            .limit(20)
            .return_records(FlowFields.event_id)
        )
        assert projected_events.records
        assert all(_field(event, "event_id") is not None for event in projected_events.records)
        assert all(_field(event, "run_id") is None for event in projected_events.records)

        explained = client.explain(base_query, params)
        assert explained.status == "planned"
        assert explained.actual is None
        assert _field(explained.plan, "path") is not None

        analyzed = client.explain_analyze(base_query, params)
        assert analyzed.status == "executed"
        assert analyzed.actual is not None
        assert analyzed.actual.result_records == 2

        indexes = client.query_indexes()
        assert indexes.registry.catalog_version > 0
        assert indexes.indexes
        assert all(
            index.covering_fields
            and index.format.query_row
            and index.format.key
            and index.format.entry
            and index.format.reverse
            for index in indexes.indexes
        )

        with pytest.raises(FlowQueryError) as error:
            client.query(
                "FROM runs WHERE partition_key = @partition AND unsupported = 1 "
                "ORDER BY updated_at_ms ASC LIMIT 2 RETURN RECORDS",
                {"partition": partition},
            )
        assert error.value.code == "unsupported_field"
        assert error.value.position is not None
        assert error.value.hint

        listed = _wait_flow_query(
            client,
            base_query.replace("LIMIT 2", "LIMIT 3"),
            params,
            lambda result: result.records is not None and len(result.records) == len(ids),
        )
        assert len(client.list(flow_type, partition_key=partition, state=state, count=3)) == len(
            listed.records or ()
        )
    finally:
        client.close()


def test_real_ferricstore_async_flow_query_planner_v010() -> None:
    _require_protocol_transport()

    async def run() -> None:
        client = AsyncFlowClient.from_url(
            _integration_url(), codec=JsonCodec(), **_integration_client_options()
        )
        suffix = _suffix()
        partition = f"py-sdk:async-query:{suffix}:partition"
        flow_type = f"py-sdk-async-query-{suffix}"
        flow_id = f"py-sdk:async-query:{suffix}:flow"
        state = "query-ready"
        now = int(time.time() * 1000)
        query = (
            FlowQuery.runs()
            .where(
                FlowFields.partition_key.eq(partition),
                FlowFields.type.eq(flow_type),
                FlowFields.state.eq(state),
            )
            .order_by(FlowFields.updated_at_ms.asc())
            .limit(10)
            .return_records()
        )

        try:
            await client.create(
                flow_id,
                type=flow_type,
                state=state,
                partition_key=partition,
                now_ms=now,
                idempotent=True,
            )

            deadline = time.monotonic() + 10.0
            result = await client.query(
                query,
                deadline_ms=int(time.time() * 1000) + 10_000,
            )
            while (result.records is None or len(result.records) != 1) and (
                time.monotonic() < deadline
            ):
                await asyncio.sleep(0.05)
                result = await client.query(query)

            assert result.records is not None and len(result.records) == 1
            assert _text(_field(result.records[0], "id")) == flow_id
            assert (await client.explain(query)).status == "planned"
            analyzed = await client.explain_analyze(query)
            assert analyzed.status == "executed"
            assert analyzed.actual is not None
            indexes = await client.query_indexes()
            assert indexes.indexes
            assert all(index.covering_fields and index.format.entry for index in indexes.indexes)
        finally:
            await client.close()

    asyncio.run(run())


def test_real_ferricstore_topology_aware_client_routes_flow_commands() -> None:
    _require_protocol_transport()
    _require_native_transport("topology routing")

    client = _topology_client()
    suffix = _suffix()
    flow_type = f"py-sdk-topology-{suffix}"
    flow_id = f"py-sdk:topology-flow:{suffix}"
    partition = f"{{py-sdk-topology:{suffix}}}:partition"
    now = int(time.time() * 1000)

    try:
        topology = client.refresh_topology()
        assert topology.endpoints

        route = client.route(partition)
        assert route["endpoint"]["host"]
        assert route["lane_id"] >= 0

        assert client.create(
            flow_id,
            type=flow_type,
            state="queued",
            partition_key=partition,
            payload={"routed": True},
            state_meta={"version": "1"},
            now_ms=now,
            run_at_ms=now,
            idempotent=True,
        )
        job = _claim_one(client, flow_type, "queued", partition, now_ms=now + 1)
        assert client.complete(
            flow_id,
            lease_token=job.lease_token,
            fencing_token=job.fencing_token,
            partition_key=partition,
            result={"ok": True},
            state_meta={"version": "2"},
            now_ms=now + 2,
        )
        record = _wait_flow_state(client, flow_id, partition, "completed")
        assert record.state_meta == {
            "queued": {"version": "1"},
            "completed": {"version": "2"},
        }
    finally:
        client.close()


def test_real_ferricstore_state_meta_policy_and_flow_cycle() -> None:
    client = _client()
    suffix = _suffix()
    flow_type = f"py-sdk-native-state-meta-{suffix}"
    flow_id = f"py-sdk:state-meta:{suffix}"
    partition = f"{flow_id}:partition"
    now = int(time.time() * 1000)

    try:
        assert client.install_policy(flow_type, indexed_state_meta="version")
        policy = client.policy_get(flow_type)
        assert _text(_field(policy, "indexed_state_meta")) == "version"

        assert client.create(
            flow_id,
            type=flow_type,
            state="accept",
            partition_key=partition,
            state_meta={"version": "1", "owner": "risk"},
            now_ms=now,
            run_at_ms=now,
            idempotent=True,
        )

        record = client.get(flow_id, partition_key=partition)
        assert record.state_meta == {"accept": {"version": "1", "owner": "risk"}}
        assert record.indexed_state_meta == "version"

        claimed = _claim_one(client, flow_type, "accept", partition, now_ms=now + 1)
        assert client.complete(
            flow_id,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
            partition_key=partition,
            state_meta={"version": "3"},
            now_ms=now + 2,
        )

        record = client.get(flow_id, partition_key=partition)
        assert record.state_meta == {
            "accept": {"version": "1", "owner": "risk"},
            "completed": {"version": "3"},
        }
    finally:
        client.close()


def test_real_ferricstore_fifo_state_policy_edges() -> None:
    client = _client()
    suffix = _suffix()
    parallel_type = f"py-sdk-fifo-default-parallel-{suffix}"
    fifo_type = f"py-sdk-fifo-policy-{suffix}"
    partition = f"py-sdk:fifo:{suffix}:partition"
    now = int(time.time() * 1000)

    try:
        for name in ("first", "second"):
            assert client.create(
                f"py-sdk:fifo-default:{suffix}:{name}",
                type=parallel_type,
                state="queued",
                partition_key=partition,
                payload={"name": name},
                priority=1,
                now_ms=now,
                run_at_ms=now,
            )

        default_parallel = client.claim_flows(
            parallel_type,
            state="queued",
            worker="py-sdk-default-parallel-worker",
            partition_key=partition,
            limit=2,
            priority=1,
            now_ms=now + 1,
        )
        assert len(default_parallel) == 2

        assert client.install_policy(
            fifo_type,
            states={
                "queued": FlowStatePolicy(mode=FlowStateMode.FIFO),
                "start": FlowStatePolicy(mode=FlowStateMode.PARALLEL),
            },
        )
        queued_policy = client.policy_get(fifo_type, state="queued")
        start_policy = client.policy_get(fifo_type, state="start")
        assert _text(_field(queued_policy, "mode")).lower() == "fifo"
        assert _text(_field(start_policy, "mode")).lower() == "parallel"

        with pytest.raises(FerricStoreError, match="partition_key is required for fifo state"):
            client.create(
                f"py-sdk:fifo-no-partition:{suffix}",
                type=fifo_type,
                state="queued",
                payload={"bad": "missing-partition"},
                now_ms=now + 10,
                run_at_ms=now + 10,
            )

        with pytest.raises(FerricStoreError, match="priority is not supported for fifo state"):
            client.create(
                f"py-sdk:fifo-priority:{suffix}",
                type=fifo_type,
                state="queued",
                partition_key=partition,
                payload={"bad": "priority"},
                priority=1,
                now_ms=now + 11,
                run_at_ms=now + 11,
            )

        transition_id = f"py-sdk:fifo-transition:{suffix}"
        assert client.create(
            transition_id,
            type=fifo_type,
            state="start",
            payload={"step": "start"},
            now_ms=now + 20,
            run_at_ms=now + 20,
        )
        start_jobs = client.claim_flows(
            fifo_type,
            state="start",
            worker="py-sdk-fifo-transition-worker",
            limit=1,
            priority=None,
            now_ms=now + 21,
        )
        assert len(start_jobs) == 1
        start_job = start_jobs[0]
        assert start_job.partition_key is not None

        with pytest.raises(FerricStoreError, match="partition_key is required for fifo state"):
            client.transition(
                transition_id,
                from_state=start_job.state,
                to_state="queued",
                lease_token=start_job.lease_token,
                fencing_token=start_job.fencing_token,
                priority=None,
                now_ms=now + 22,
                run_at_ms=now + 22,
            )

        assert client.transition(
            transition_id,
            from_state=start_job.state,
            to_state="queued",
            lease_token=start_job.lease_token,
            fencing_token=start_job.fencing_token,
            partition_key=start_job.partition_key,
            priority=None,
            now_ms=now + 23,
            run_at_ms=now + 23,
        )

        queued = client.claim_flows(
            fifo_type,
            state="queued",
            worker="py-sdk-fifo-queued-worker",
            partition_key=start_job.partition_key,
            limit=1,
            priority=None,
            now_ms=now + 24,
        )
        assert [job.id for job in queued] == [transition_id]
    finally:
        client.close()


def test_real_ferricstore_policy_patch_replacement_and_generation_cas() -> None:
    client = _client()
    flow_type = f"py-sdk-policy-cas-{_suffix()}"

    try:
        initial = client.install_policy(
            flow_type,
            replace=True,
            max_active_ms=60_000,
            retry=RetryPolicy(max_retries=5),
            states={"queued": FlowStatePolicy(mode=FlowStateMode.FIFO)},
        )
        assert initial.generation > 0
        assert initial.max_active_ms == 60_000
        assert initial.states is not None
        assert initial.states["queued"]["mode"] == "fifo"

        patched = client.install_policy(
            flow_type,
            indexed_state_meta="phase",
            expected_generation=initial.generation,
        )
        assert patched.generation == initial.generation + 1
        assert patched.max_active_ms == 60_000
        assert patched.indexed_state_meta == "phase"
        assert patched.states is not None
        assert patched.states["queued"]["mode"] == "fifo"

        replaced = client.install_policy(
            flow_type,
            replace=True,
            expected_generation=patched.generation,
            max_active_ms=120_000,
        )
        assert replaced.generation == patched.generation + 1
        assert replaced.max_active_ms == 120_000
        assert replaced.indexed_state_meta is None
        assert replaced.states == {}

        with pytest.raises(StalePolicyGenerationError):
            client.install_policy(
                flow_type,
                expected_generation=patched.generation,
                indexed_state_meta="must-not-apply",
            )

        after_stale = client.policy_get(flow_type)
        assert after_stale.generation == replaced.generation
        assert after_stale.max_active_ms == 120_000
        assert after_stale.indexed_state_meta is None
        assert after_stale.states == {}
    finally:
        client.close()


def test_real_ferricstore_fifo_orders_each_partition_and_claims_partitions_concurrently() -> None:
    client = _client()
    suffix = _suffix()
    flow_type = f"py-sdk-fifo-concurrency-{suffix}"
    partitions = [f"py-sdk:fifo:{suffix}:a", f"py-sdk:fifo:{suffix}:b"]
    now = int(time.time() * 1000)

    try:
        client.install_policy(
            flow_type,
            replace=True,
            states={"queued": FlowStatePolicy(mode=FlowStateMode.FIFO)},
        )
        expected_first: set[str] = set()
        expected_second: set[str] = set()
        for partition_index, partition in enumerate(partitions):
            first_id = f"py-sdk:fifo:{suffix}:{partition_index}:first"
            second_id = f"py-sdk:fifo:{suffix}:{partition_index}:second"
            expected_first.add(first_id)
            expected_second.add(second_id)
            for offset, flow_id in enumerate((first_id, second_id)):
                assert client.create(
                    flow_id,
                    type=flow_type,
                    state="queued",
                    partition_key=partition,
                    now_ms=now + offset,
                    run_at_ms=now + offset,
                )

        first = client.claim_flows(
            flow_type,
            state="queued",
            worker="py-sdk-fifo-concurrent-worker",
            partition_keys=partitions,
            limit=4,
            priority=None,
            now_ms=now + 10,
        )
        assert {job.id for job in first} == expected_first
        assert {job.partition_key for job in first} == set(partitions)

        blocked = client.claim_flows(
            flow_type,
            state="queued",
            worker="py-sdk-fifo-concurrent-worker",
            partition_keys=partitions,
            limit=4,
            priority=None,
            now_ms=now + 11,
        )
        assert blocked == []

        for job in first:
            client.complete(
                job.id,
                lease_token=job.lease_token,
                fencing_token=job.fencing_token,
                partition_key=job.partition_key,
                now_ms=now + 12,
                return_record=False,
            )

        second = client.claim_flows(
            flow_type,
            state="queued",
            worker="py-sdk-fifo-concurrent-worker",
            partition_keys=partitions,
            limit=4,
            priority=None,
            now_ms=now + 13,
        )
        assert {job.id for job in second} == expected_second
        assert {job.partition_key for job in second} == set(partitions)
    finally:
        client.close()


def test_real_ferricstore_workflow_partition_derivation_handles_unicode_colons_and_binary() -> None:
    client = _client()
    suffix = _suffix()
    workflow = WorkflowClient(client).workflow(
        type=f"py-sdk-derived-partition-{suffix}",
        initial_state="queued",
        partition_by=("tenant", "item"),
    )

    try:
        unicode_record = workflow.create(
            f"py-sdk-derived-unicode-{suffix}",
            tenant="é:a",
            item="東京",
            return_record=True,
        )
        left = workflow.create(
            f"py-sdk-derived-colon-left-{suffix}",
            tenant="a:b",
            item="c",
            return_record=True,
        )
        right = workflow.create(
            f"py-sdk-derived-colon-right-{suffix}",
            tenant="a",
            item="b:c",
            return_record=True,
        )
        binary_record = workflow.create(
            f"py-sdk-derived-binary-{suffix}",
            tenant=b"\x00\xff",
            item=b"a:b",
            return_record=True,
        )

        assert unicode_record.partition_key == "fpk:4:é:a6:東京"
        assert left.partition_key == "fpk:3:a:b1:c"
        assert right.partition_key == "fpk:1:a3:b:c"
        assert left.partition_key != right.partition_key
        assert binary_record.partition_key == b"fpk:2:\x00\xff3:a:b"

        binary_jobs = client.claim_flows(
            workflow.type,
            state="queued",
            worker="py-sdk-binary-partition-worker",
            partition_keys=[b"fpk:2:\x00\xff3:a:b"],
            limit=1,
            priority=None,
        )
        deadline = time.monotonic() + 0.5
        while not binary_jobs and time.monotonic() < deadline:
            time.sleep(0.001)
            binary_jobs = client.claim_flows(
                workflow.type,
                state="queued",
                worker="py-sdk-binary-partition-worker",
                partition_keys=[b"fpk:2:\x00\xff3:a:b"],
                limit=1,
                priority=None,
            )
        assert [job.id for job in binary_jobs] == [binary_record.id]
        assert client.complete(
            binary_jobs[0].id,
            lease_token=binary_jobs[0].lease_token,
            fencing_token=binary_jobs[0].fencing_token,
            partition_key=binary_jobs[0].partition_key,
        )
    finally:
        client.close()


def test_real_ferricstore_claim_due_partition_keys_decode_claim_data() -> None:
    client = _client()
    suffix = _suffix()
    flow_type = f"py-sdk-claim-partitions-{suffix}"
    partition_a = f"py-sdk:claim:{suffix}:a"
    partition_b = f"py-sdk:claim:{suffix}:b"
    partition_c = f"py-sdk:claim:{suffix}:c"
    now = int(time.time() * 1000)

    try:
        for partition, name in ((partition_a, "a"), (partition_b, "b"), (partition_c, "c")):
            assert client.create(
                f"py-sdk:claim:{suffix}:{name}",
                type=flow_type,
                state="queued",
                partition_key=partition,
                payload={"partition": name},
                now_ms=now,
                run_at_ms=now,
            )

        jobs = client.claim_flows(
            flow_type,
            state="queued",
            worker="py-sdk-claim-partition-worker",
            partition_keys=[partition_a, partition_b],
            limit=10,
            priority=None,
            now_ms=now + 1,
        )

        assert {job.partition_key for job in jobs} == {partition_a, partition_b}
        assert {job.id for job in jobs} == {
            f"py-sdk:claim:{suffix}:a",
            f"py-sdk:claim:{suffix}:b",
        }
        for job in jobs:
            assert isinstance(job.lease_token, bytes)
            assert job.lease_token
            assert isinstance(job.fencing_token, int)
            assert job.fencing_token > 0

        remaining = client.claim_flows(
            flow_type,
            state="queued",
            worker="py-sdk-claim-partition-worker",
            partition_key=partition_c,
            limit=10,
            priority=None,
            now_ms=now + 2,
        )
        assert [job.partition_key for job in remaining] == [partition_c]
    finally:
        client.close()


def test_real_ferricstore_native_protocol_flow_admin_surface() -> None:
    _require_protocol_transport()

    client = _client()
    suffix = _suffix()
    flow_type = f"py-sdk-native-admin-{suffix}"
    now = int(time.time() * 1000)
    partition = f"py-sdk:native-admin:{suffix}:partition"

    try:
        assert client.install_policy(
            flow_type,
            retry=RetryPolicy(max_retries=2, base_ms=10, max_ms=100, jitter_pct=0),
            indexed_state_meta="version",
        )
        policy = client.policy_get(flow_type)
        assert policy.type == flow_type
        assert policy.generation > 0

        attr_id = f"py-sdk:native-attr:{suffix}"
        client.create(
            attr_id,
            type=flow_type,
            state="attr",
            partition_key=partition,
            attributes={"tenant": "acme", "tier": "gold"},
            state_meta={"version": "1"},
            now_ms=now,
            run_at_ms=now,
            idempotent=True,
        )
        assert _wait_flow_records(
            lambda: client.list(
                flow_type,
                state="attr",
                partition_key=partition,
                attributes={"tenant": "acme"},
            ),
            attr_id,
        )
        search_matches = client.search(
            flow_type,
            state="attr",
            partition_key=partition,
            state_meta={"version": "1"},
        )
        assert any(record.id == attr_id for record in search_matches)
        assert isinstance(
            client.stats(
                flow_type,
                state="attr",
                partition_key=partition,
                attributes={"tenant": "acme"},
                consistent_projection=True,
            ),
            dict,
        )
        assert isinstance(
            client.attributes(
                flow_type,
                state="attr",
                partition_key=partition,
                consistent_projection=True,
            ),
            list,
        )
        assert isinstance(
            client.attribute_values(
                flow_type,
                "tenant",
                state="attr",
                partition_key=partition,
                consistent_projection=True,
            ),
            list,
        )

        started_id = f"py-sdk:native-start:{suffix}"
        started = client.start_and_claim(
            started_id,
            type=flow_type,
            initial_state="step-a",
            worker="py-sdk-native-step-worker",
            partition_key=partition,
            payload={"step": "a"},
            now_ms=now,
        )
        assert started.id == started_id
        continued = client.step_continue(
            started.id,
            lease_token=started.lease_token,
            fencing_token=started.fencing_token,
            from_state="step-a",
            to_state="step-b",
            partition_key=partition,
            worker="py-sdk-native-step-worker",
            payload={"step": "b"},
            return_job=True,
            now_ms=now + 1,
        )
        assert continued.id == started_id
        assert client.complete(
            continued.id,
            lease_token=continued.lease_token,
            fencing_token=continued.fencing_token,
            partition_key=partition,
            result={"done": True},
            now_ms=now + 2,
        )

        assert client.run_steps_many(
            [CreateItem(f"py-sdk:native-run-steps:{suffix}:a", {"n": 1})],
            type=flow_type,
            states=["queued", "done"],
            worker="py-sdk-native-run-worker",
            partition_key=partition,
            now_ms=now,
            result={"done": True},
        )

        schedule_id = f"py-sdk:native-schedule:{suffix}"
        scheduled_flow_id = f"py-sdk:native-scheduled-flow:{suffix}"
        schedule_target = {
            "id": scheduled_flow_id,
            "type": flow_type,
            "state": "scheduled",
            "partition_key": partition,
            "payload": {"scheduled": True},
        }
        assert client.schedule_create(
            schedule_id,
            target=schedule_target,
            kind="one_shot",
            at_ms=now + 60_000,
            overwrite=True,
            now_ms=now,
        )
        assert client.schedule_get(schedule_id) is not None
        assert client.schedule_pause(schedule_id, now_ms=now + 1)
        assert client.schedule_resume(schedule_id, now_ms=now + 2)
        assert isinstance(client.schedule_list(count=10), list)
        delete_schedule_id = f"py-sdk:native-schedule-delete:{suffix}"
        assert client.schedule_create(
            delete_schedule_id,
            target={**schedule_target, "id": f"{scheduled_flow_id}:delete"},
            kind="one_shot",
            at_ms=now + 120_000,
            overwrite=True,
            now_ms=now,
        )
        assert client.schedule_delete(delete_schedule_id, now_ms=now + 3) is None
        assert client.schedule_fire(schedule_id, now_ms=now + 3)
        assert client.schedule_fire_due(now_ms=now + 4, limit=1) is not None

        catchup_schedule_id = f"py-sdk:native-schedule-catchup:{suffix}"
        catchup_target_prefix = f"py-sdk:native-scheduled-catchup:{suffix}"
        # Far enough ahead that the server's own scheduler does not make up for it first.
        catchup_due = now + 60_000
        catchup_every = 5
        catchup_recovery = catchup_due + 10 * catchup_every
        created_catchup = client.schedule_create(
            catchup_schedule_id,
            target={
                "id_prefix": catchup_target_prefix,
                "type": flow_type,
                "state": "scheduled",
                "partition_key": partition,
            },
            kind="interval",
            every_ms=catchup_every,
            start_at_ms=catchup_due,
            catchup_policy="fire_once",
            now_ms=now,
        )
        assert created_catchup.catchup_policy == "fire_once"
        assert created_catchup.created_at_ms == now
        assert created_catchup.every_ms == catchup_every
        assert created_catchup.cron is None
        assert created_catchup.timezone is None
        assert created_catchup.overlap_retry_ms is None

        catchup_summary = client.schedule_fire_due(
            now_ms=catchup_recovery,
            worker="py-sdk-catchup-scheduler",
            limit=100,
        )
        assert catchup_summary.fired >= 1
        assert catchup_summary.coalesced >= 10

        stored_catchup = client.schedule_get(catchup_schedule_id)
        assert stored_catchup is not None
        assert stored_catchup.fire_count == 1
        assert stored_catchup.coalesced_count == 10
        assert stored_catchup.last_coalesced_count == 10
        assert stored_catchup.last_catchup_at_ms == catchup_recovery
        assert stored_catchup.next_run_at_ms == catchup_recovery + catchup_every
        assert stored_catchup.created_at_ms == now
        assert stored_catchup.every_ms == catchup_every
        assert stored_catchup.cron is None
        assert stored_catchup.timezone is None
        assert stored_catchup.overlap_retry_ms is None

        gov_flow_id, gov_partition, gov_job = _create_and_claim(
            client, flow_type, suffix, "native-governance", now_ms=now
        )
        effect_key = "send-email"
        reserved = client.effect_reserve(
            gov_flow_id,
            effect_key,
            "email.send",
            partition_key=gov_partition,
            lease_token=gov_job.lease_token,
            fencing_token=gov_job.fencing_token,
            operation_digest="digest-1",
            idempotency_key=f"idem:{suffix}",
            now_ms=now + 10,
        )
        assert reserved is not None
        assert client.effect_confirm(
            gov_flow_id,
            effect_key,
            partition_key=gov_partition,
            lease_token=gov_job.lease_token,
            fencing_token=gov_job.fencing_token,
            external_id="mail-1",
            latency_ms=12,
            now_ms=now + 11,
        )
        assert client.effect_get(gov_flow_id, effect_key, partition_key=gov_partition) is not None
        compensated_effect_key = "send-push"
        assert client.effect_reserve(
            gov_flow_id,
            compensated_effect_key,
            "push.send",
            partition_key=gov_partition,
            lease_token=gov_job.lease_token,
            fencing_token=gov_job.fencing_token,
            operation_digest="digest-1b",
            idempotency_key=f"idem:{suffix}:compensate",
            now_ms=now + 12,
        )
        assert client.effect_compensate(
            gov_flow_id,
            compensated_effect_key,
            partition_key=gov_partition,
            lease_token=gov_job.lease_token,
            fencing_token=gov_job.fencing_token,
            reason="rollback",
            now_ms=now + 13,
        )
        failed_effect_key = "send-sms"
        assert client.effect_reserve(
            gov_flow_id,
            failed_effect_key,
            "sms.send",
            partition_key=gov_partition,
            lease_token=gov_job.lease_token,
            fencing_token=gov_job.fencing_token,
            operation_digest="digest-2",
            idempotency_key=f"idem:{suffix}:fail",
            now_ms=now + 14,
        )
        assert client.effect_fail(
            gov_flow_id,
            failed_effect_key,
            partition_key=gov_partition,
            lease_token=gov_job.lease_token,
            fencing_token=gov_job.fencing_token,
            reason="provider-error",
            latency_ms=20,
            now_ms=now + 15,
        )
        assert isinstance(client.governance_ledger(gov_flow_id, partition_key=gov_partition), list)

        approval_id = f"py-sdk:native-approval:{suffix}"
        approval = client.approval_request(
            approval_id,
            flow_id=gov_flow_id,
            scope=f"approval:{suffix}",
            reason="manual check",
            requested_by="integration",
            assignees=["ops"],
            now_ms=now + 15,
        )
        assert approval is not None
        assert client.approval_get(approval_id) is not None
        assert isinstance(client.approval_list(scope=f"approval:{suffix}", limit=10), list)
        assert client.approval_approve(
            approval_id,
            approver="ops",
            reason="ok",
            now_ms=now + 16,
        )
        rejected_id = f"py-sdk:native-approval-reject:{suffix}"
        assert client.approval_request(
            rejected_id,
            flow_id=gov_flow_id,
            scope=f"approval:{suffix}",
            reason="manual reject",
            requested_by="integration",
            now_ms=now + 17,
        )
        assert client.approval_reject(
            rejected_id,
            approver="ops",
            reason="no",
            now_ms=now + 18,
        )

        circuit_scope = f"circuit:{suffix}"
        assert client.circuit_open(circuit_scope, open_ms=1_000, now_ms=now + 19)
        assert client.circuit_get(circuit_scope) is not None
        assert client.circuit_close(circuit_scope, now_ms=now + 20)

        budget_scope = f"budget:{suffix}"
        assert client.budget_reserve(
            budget_scope,
            5,
            limit=100,
            window_ms=60_000,
            reservation_id=f"reservation:{suffix}:commit",
            now_ms=now + 21,
        )
        assert client.budget_commit(
            budget_scope,
            f"reservation:{suffix}:commit",
            4,
            usage={"tokens": 4},
            now_ms=now + 22,
        )
        assert client.budget_reserve(
            budget_scope,
            3,
            limit=100,
            window_ms=60_000,
            reservation_id=f"reservation:{suffix}:release",
            now_ms=now + 23,
        )
        assert client.budget_release(
            budget_scope,
            f"reservation:{suffix}:release",
            now_ms=now + 24,
        )
        assert client.budget_get(budget_scope) is not None
        assert isinstance(client.budget_list(scope=budget_scope, limit=10), list)

        limit_scope = f"limit:{suffix}"
        assert client.limit_lease(
            limit_scope,
            shard_id=0,
            amount=5,
            ttl_ms=30_000,
            limit=10,
            now_ms=now + 25,
        )
        spent = client.limit_spend(limit_scope, shard_id=0, amount=2, now_ms=now + 26)
        spent_lease = _field(spent, "lease")
        assert _field(spent_lease, "in_use") == 2
        reservation_ids = _field(spent, "reservation_ids")
        assert isinstance(reservation_ids, list)
        assert len(reservation_ids) == 2
        assert client.limit_release(
            limit_scope,
            shard_id=0,
            reservation_ids=reservation_ids,
            now_ms=now + 27,
        )
        assert client.limit_get(limit_scope, now_ms=now + 28) is not None
        assert isinstance(client.limit_list(scope=limit_scope, limit=10, now_ms=now + 29), list)
        assert isinstance(client.governance_overview(limit=10), object)
        assert client.query_indexes() is not None
        assert isinstance(client.retention_cleanup(limit=10), dict)
    finally:
        client.close()


def test_real_ferricstore_flow_state_machine_and_repair_surface() -> None:
    client = _client()
    suffix = _suffix()
    flow_type = f"py-sdk-flow-{suffix}"
    now = int(time.time() * 1000)

    try:
        value_response = client.value_put(
            {"shared": True},
            partition_key=f"py-sdk:value:{suffix}",
            ttl_ms=60_000,
        )
        value_ref = _field(value_response, "ref")
        assert value_ref is not None
        assert client.value_mget([value_ref]) == [{"shared": True}]

        signal_id = f"py-sdk:signal:{suffix}"
        signal_partition = f"{signal_id}:partition"
        client.create(
            signal_id,
            type=flow_type,
            state="created",
            partition_key=signal_partition,
            payload={"step": "created"},
            idempotent=True,
        )
        assert client.signal(
            signal_id,
            signal="approve",
            partition_key=signal_partition,
            if_state="created",
            transition_to="approved",
        )
        signaled = client.get(signal_id, partition_key=signal_partition)
        assert signaled is not None
        assert signaled.state == "approved"

        batch_partition = f"py-sdk:batch:{suffix}:partition"
        batch_items = [
            CreateItem(f"py-sdk:batch:{suffix}:a", {"n": 1}),
            CreateItem(f"py-sdk:batch:{suffix}:b", {"n": 2}),
        ]
        assert client.create_many(
            batch_partition,
            batch_items,
            type=flow_type,
            state="batch",
            now_ms=now,
            run_at_ms=now,
            idempotent=True,
        )
        batch_jobs = client.claim_flows(
            flow_type,
            state="batch",
            worker="py-sdk-batch-worker",
            partition_key=batch_partition,
            limit=2,
            now_ms=now,
            priority=None,
        )
        assert len(batch_jobs) == 2
        assert client.complete_jobs(batch_jobs, result={"batch": True})

        release_id, release_partition, release_job = _create_and_claim(
            client, flow_type, suffix, "release", now_ms=now
        )
        assert client.release(
            release_id,
            lease_token=release_job.lease_token,
            fencing_token=release_job.fencing_token,
            partition_key=release_partition,
            reason="handoff",
            now_ms=now + 1,
        )
        released_again = _claim_one(client, flow_type, "queued", release_partition, now_ms=now + 2)
        assert client.release_many(
            release_partition,
            [released_again],
            reason="batch-handoff",
            now_ms=now + 3,
        )
        released_final = _claim_one(client, flow_type, "queued", release_partition, now_ms=now + 4)
        assert client.complete(
            released_final.id,
            lease_token=released_final.lease_token,
            fencing_token=released_final.fencing_token,
            partition_key=released_final.partition_key,
        )

        transition_id, transition_partition, transition_job = _create_and_claim(
            client, flow_type, suffix, "transition"
        )
        extended = client.extend_lease(
            transition_job.id,
            transition_job.lease_token,
            fencing_token=transition_job.fencing_token,
            partition_key=transition_job.partition_key,
            lease_ms=30_000,
        )
        assert extended.id == transition_id
        assert client.transition(
            transition_id,
            from_state=transition_job.state,
            to_state="ready",
            lease_token=transition_job.lease_token,
            fencing_token=transition_job.fencing_token,
            partition_key=transition_partition,
            payload={"step": "ready"},
        )
        ready_job = _claim_one(client, flow_type, "ready", transition_partition)
        assert client.complete(
            ready_job.id,
            lease_token=ready_job.lease_token,
            fencing_token=ready_job.fencing_token,
            partition_key=ready_job.partition_key,
            result={"ok": True},
        )

        retry_id, retry_partition, retry_job = _create_and_claim(
            client, flow_type, suffix, "retry", now_ms=now
        )
        assert client.retry(
            retry_id,
            lease_token=retry_job.lease_token,
            fencing_token=retry_job.fencing_token,
            partition_key=retry_partition,
            error={"retry": True},
            run_at_ms=now,
            now_ms=now,
        )
        retried_job = _claim_one(client, flow_type, "queued", retry_partition, now_ms=now + 1)
        assert client.complete(
            retried_job.id,
            lease_token=retried_job.lease_token,
            fencing_token=retried_job.fencing_token,
            partition_key=retried_job.partition_key,
        )

        fail_id, fail_partition, fail_job = _create_and_claim(client, flow_type, suffix, "fail")
        assert client.fail(
            fail_id,
            lease_token=fail_job.lease_token,
            fencing_token=fail_job.fencing_token,
            partition_key=fail_partition,
            error={"failed": True},
        )
        failed = client.get(fail_id, partition_key=fail_partition)
        assert failed is not None
        assert failed.state == "failed"
        assert client.failures(flow_type, partition_key=fail_partition, count=20) is not None

        cancel_id, cancel_partition, cancel_job = _create_and_claim(
            client, flow_type, suffix, "cancel"
        )
        assert client.cancel(
            cancel_id,
            lease_token=cancel_job.lease_token,
            fencing_token=cancel_job.fencing_token,
            partition_key=cancel_partition,
            reason={"cancelled": True},
        )
        cancelled = client.get(cancel_id, partition_key=cancel_partition)
        assert cancelled is not None
        assert cancelled.state == "cancelled"
        assert client.terminals(flow_type, partition_key=cancel_partition, count=50) is not None

        many_partition = f"py-sdk:many:{suffix}:partition"
        many_items = [
            CreateItem(f"py-sdk:many:{suffix}:a", {"kind": "transition"}),
            CreateItem(f"py-sdk:many:{suffix}:b", {"kind": "transition"}),
        ]
        assert client.create_many(
            many_partition,
            many_items,
            type=flow_type,
            state="many-transition",
            now_ms=now,
            run_at_ms=now,
        )
        many_jobs = client.claim_flows(
            flow_type,
            state="many-transition",
            worker="py-sdk-many-worker",
            partition_key=many_partition,
            limit=2,
            now_ms=now,
            priority=None,
        )
        assert len(many_jobs) == 2
        assert client.transition_many(
            many_partition,
            from_state=many_jobs[0].state,
            to_state="many-complete",
            items=[_fenced(job) for job in many_jobs],
            now_ms=now,
        )
        many_complete = client.claim_flows(
            flow_type,
            state="many-complete",
            worker="py-sdk-many-worker",
            partition_key=many_partition,
            limit=2,
            now_ms=now + 1,
            priority=None,
        )
        assert len(many_complete) == 2

        retry_many_partition = f"py-sdk:retry-many:{suffix}:partition"
        assert client.create_many(
            retry_many_partition,
            [
                CreateItem(f"py-sdk:retry-many:{suffix}:a"),
                CreateItem(f"py-sdk:retry-many:{suffix}:b"),
            ],
            type=flow_type,
            state="retry-many",
            now_ms=now,
            run_at_ms=now,
        )
        retry_many_jobs = client.claim_flows(
            flow_type,
            state="retry-many",
            worker="py-sdk-retry-many-worker",
            partition_key=retry_many_partition,
            limit=2,
            now_ms=now,
            priority=None,
        )
        assert len(retry_many_jobs) == 2
        assert client.retry_many(
            retry_many_partition,
            retry_many_jobs,
            error={"retry": "many"},
            run_at_ms=now,
            now_ms=now,
        )
        retry_many_again = client.claim_flows(
            flow_type,
            state="retry-many",
            worker="py-sdk-retry-many-worker",
            partition_key=retry_many_partition,
            limit=2,
            now_ms=now + 1,
            priority=None,
        )
        assert len(retry_many_again) == 2
        assert client.fail_many(retry_many_partition, retry_many_again, error={"done": True})

        cancel_many_partition = f"py-sdk:cancel-many:{suffix}:partition"
        cancel_many_ids = [
            f"py-sdk:cancel-many:{suffix}:a",
            f"py-sdk:cancel-many:{suffix}:b",
        ]
        assert client.create_many(
            cancel_many_partition,
            [CreateItem(flow_id) for flow_id in cancel_many_ids],
            type=flow_type,
            state="cancel-many",
            now_ms=now,
            run_at_ms=now,
        )
        assert client.cancel_many(
            cancel_many_partition,
            [FencedItem(flow_id, 0) for flow_id in cancel_many_ids],
            reason={"cancel": "many"},
            now_ms=now,
        )

        reclaim_id = f"py-sdk:reclaim:{suffix}"
        reclaim_partition = f"{reclaim_id}:partition"
        client.create(
            reclaim_id,
            type=flow_type,
            state="reclaim",
            partition_key=reclaim_partition,
            now_ms=now,
            run_at_ms=now,
        )
        reclaim_initial = _claim_one(
            client,
            flow_type,
            "reclaim",
            reclaim_partition,
            worker="py-sdk-reclaim-initial",
            now_ms=now,
            lease_ms=10,
        )
        assert reclaim_initial.id == reclaim_id
        time.sleep(0.02)
        reclaim_now_ms = int(time.time() * 1000)
        reclaimed = client.reclaim(
            flow_type,
            worker="py-sdk-reclaim-worker",
            partition_key=reclaim_partition,
            limit=1,
            now_ms=reclaim_now_ms,
            lease_ms=30_000,
            include_record=False,
        )
        assert len(reclaimed) == 1
        assert reclaimed[0].id == reclaim_id
        assert isinstance(reclaimed[0], ClaimedFlow)
        assert client.complete(
            reclaimed[0].id,
            lease_token=reclaimed[0].lease_token,
            fencing_token=reclaimed[0].fencing_token,
            partition_key=reclaimed[0].partition_key,
        )

        stuck_id = f"py-sdk:stuck:{suffix}"
        stuck_partition = f"{stuck_id}:partition"
        client.create(
            stuck_id,
            type=flow_type,
            state="stuck",
            partition_key=stuck_partition,
            now_ms=now,
            run_at_ms=now,
        )
        stuck_job = _claim_one(
            client,
            flow_type,
            "stuck",
            stuck_partition,
            now_ms=now,
            lease_ms=10,
        )
        assert stuck_job.id == stuck_id
        assert _wait_flow_records(
            lambda: client.stuck(
                flow_type,
                partition_key=stuck_partition,
                count=10,
                older_than_ms=0,
                now_ms=int(time.time() * 1000),
            ),
            stuck_id,
        )

        parent_flow_id = f"py-sdk:parent:{suffix}"
        parent_partition = f"{parent_flow_id}:partition"
        client.create(
            parent_flow_id,
            type=flow_type,
            state="dispatch",
            partition_key=parent_partition,
            correlation_id=f"corr:{suffix}",
            root_flow_id=f"root:{suffix}",
            now_ms=now,
            idempotent=True,
        )
        parent = client.get(parent_flow_id, partition_key=parent_partition)
        assert parent is not None
        assert client.spawn_children(
            parent_flow_id,
            [
                ChildSpec(f"py-sdk:child:{suffix}:a", flow_type, {"child": "a"}),
                ChildSpec(f"py-sdk:child:{suffix}:b", flow_type, {"child": "b"}),
            ],
            partition_key=parent_partition,
            fencing_token=parent.fencing_token,
            group_id="fanout",
            wait="any",
            from_state="dispatch",
            wait_state="waiting_children",
            success="children_done",
            failure="children_failed",
        )
        assert isinstance(client.by_parent(parent_flow_id, partition_key=parent_partition), list)
        assert isinstance(client.by_root(f"root:{suffix}", partition_key=parent_partition), list)
        assert isinstance(
            client.by_correlation(f"corr:{suffix}", partition_key=parent_partition), list
        )

        rewind_id, rewind_partition, rewind_job = _create_and_claim(
            client, flow_type, suffix, "rewind"
        )
        history_before = client.history(rewind_id, partition_key=rewind_partition, count=10)
        assert history_before
        created_event_id = _event_id(history_before[0])
        assert client.complete(
            rewind_job.id,
            lease_token=rewind_job.lease_token,
            fencing_token=rewind_job.fencing_token,
            partition_key=rewind_job.partition_key,
        )
        assert client.rewind(
            rewind_id,
            to_event=created_event_id,
            partition_key=rewind_partition,
            expect_state="completed",
            run_at_ms=now,
        )
        rewound = client.get(rewind_id, partition_key=rewind_partition)
        assert rewound is not None
        assert rewound.state == "queued"

        assert isinstance(client.list(flow_type, partition_key=parent_partition, count=100), list)
        assert isinstance(client.info(flow_type), dict)
    finally:
        client.close()
