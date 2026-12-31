"""Budgets, limits, circuits and approvals."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from ferricstore.client_helpers import (
    _append,
    _append_bool,
    _normalize_admin_response,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.config_validation import (
    validate_string_sequence,
)
from ferricstore.errors import FerricStoreError
from ferricstore.governance_validation import (
    validate_approval_decision,
    validate_approval_list,
    validate_approval_request,
    validate_budget_list,
    validate_budget_reserve,
    validate_budget_settlement,
    validate_circuit_open,
    validate_circuit_operation,
    validate_ledger_options,
    validate_limit_get,
    validate_limit_lease,
    validate_limit_list,
    validate_limit_release,
    validate_limit_spend,
    validate_nonempty_string,
    validate_retention_cleanup,
)
from ferricstore.policy_args import (
    _ARCHIVE_UNSET,
    _ArchiveUnset,
    install_policy_args,
    translate_policy_archive_error,
)
from ferricstore.policy_types import PolicySnapshot
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import (
    ApprovalResult,
    BudgetResult,
    CircuitBreakerStatus,
    FlowStatePolicyLike,
    GovernanceOverview,
)


class _ClientGovernanceMixin(_ClientMixinBase):
    """Methods of :class:`FlowClient` for policies, approvals, budgets, limits and circuits."""

    if TYPE_CHECKING:
        _append_retry_policy: Callable[[builtins.list[Any], RetryPolicy], None]
        _append_state_policy: Callable[[builtins.list[Any], FlowStatePolicyLike], None]

    def install_policy(
        self,
        type: str,
        *,
        retry: RetryPolicy | None = None,
        states: dict[str, FlowStatePolicyLike] | None = None,
        retention_ttl_ms: int | None = None,
        history_max_events: int | None = None,
        indexed_attributes: Sequence[str] | None = None,
        indexed_state_meta: str | None = None,
        max_active_ms: int | float | str | None = None,
        max_releases: int | None = None,
        archive: str | _ArchiveUnset | None = _ARCHIVE_UNSET,
        replace: bool = False,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Say how all Flows of a type behave: retries, order, and when to give up.

        Set it once, when you deploy, and leave those options out of every other call.
        What you do not name stays as it is, or goes back to its default with
        ``replace=True``.

        Args:
            type: The type of Flow.
            retry: How often ``retry`` tries again and how long it waits. A
                :class:`RetryPolicy` always sets all of its fields.
            states: Policies for single states: a :class:`FlowStatePolicy`, or a
                :class:`RetryPolicy`. ``FlowStatePolicy.fifo()`` works one Flow at a time
                in each partition, oldest first.
            retention_ttl_ms: How long to keep a Flow after it ended, in milliseconds, up to
                a year. The server's default is a week.
            history_max_events: How many events of each Flow's history to keep. The server's
                default is 100,000.
            indexed_attributes: Up to three attributes that ``attributes``,
                ``attribute_values`` and ``stats`` can count. An empty list takes them away.
            indexed_state_meta: The name of one fact in ``state_meta``, kept and shown
                with the policy. ``search`` and ``query`` filter by any fact without it.
            max_active_ms: Give up on a Flow this many milliseconds after it was
                created, or ``"infinity"``.
            max_releases: How many times a Flow may be handed back with ``release`` before
                a release counts as a retry. The server uses 100.
            archive: Archive class name (1..32 lowercase ASCII letters, digits, or ``-``)
                for finished Flows when retention ends, or ``None`` to clear archiving.
                Omit to leave the existing archive setting unchanged. Type-level only;
                needs ferricstore2 0.2.18 or newer.
            replace: ``True`` puts everything you do not name back to its default.
            expected_generation: Change it only when its ``generation`` is still this, so
                two deploys cannot overwrite each other. 0: only when there is none.

        Returns:
            The policy as it now is. Its ``generation`` goes up with every change.

        Raises:
            StalePolicyGenerationError: Somebody changed it since. Read it again with
                ``policy_get``.

        Example:
            Try a payment five times, then leave it for a person in place of failing it:

            >>> from ferricstore import RetryPolicy
            >>> policy = client.install_policy(
            ...     "payment",
            ...     retry=RetryPolicy(
            ...         max_retries=5,
            ...         backoff="exponential",
            ...         base_ms=2_000,
            ...         max_ms=60_000,
            ...         exhausted_to="needs_help",
            ...     ),
            ... )
            >>> policy.generation, policy.retry["max_retries"]
            (1, 5)
        """
        args = install_policy_args(
            type,
            retry=retry,
            states=states,
            retention_ttl_ms=retention_ttl_ms,
            history_max_events=history_max_events,
            indexed_attributes=indexed_attributes,
            indexed_state_meta=indexed_state_meta,
            max_active_ms=max_active_ms,
            max_releases=max_releases,
            archive=archive,
            replace=replace,
            expected_generation=expected_generation,
        )
        try:
            response = self.executor.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_policy_archive_error(
                exc, archive_sent=not isinstance(archive, _ArchiveUnset)
            )
            if translated is not exc:
                raise translated from exc
            raise
        return PolicySnapshot.from_resp(response)

    def policy_get(self, type: str, *, state: str | None = None) -> PolicySnapshot:
        """Read the policy of a type, defaults included: what a new Flow of it gets.

        Args:
            type: The type of Flow.
            state: Only what holds in this state. The whole policy when left out.

        Returns:
            The policy. ``generation`` is 0 for a type nobody set one for.

        Example:
            >>> policy = client.policy_get("invoice")
            >>> policy.generation, policy.retry["max_retries"]
            (0, 3)
        """
        validate_nonempty_string(type, name="type")
        args: builtins.list[Any] = ["FLOW.POLICY.GET", type]
        _append(args, "STATE", state)
        return PolicySnapshot.from_resp(self.executor.execute_command(*args))

    def governance_ledger(
        self,
        id: str,
        *,
        partition_key: str | bytes | None = None,
        limit: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
    ) -> builtins.list[dict[str, Any]]:
        """List everything that was decided about one Flow's effects, for an audit.

        Denials are in it too.

        Args:
            id: The Flow's id.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            limit: At most this many entries, up to 1,000. 100 when left out.
            from_ms: Only entries at or after this time, in milliseconds since 1970.
            to_ms: Only entries at or before this time.
            rev: ``True`` puts the newest first.

        Returns:
            A list of dicts with ``kind`` (such as ``"effect_reserved"``),
            ``effect_key``, ``status`` and ``at_ms``. Empty when nothing was decided.

        Example:
            >>> client.create("order-1", type="order")
            b'OK'
            >>> [job] = client.claim_flows("order", worker="w1")
            >>> lease = {
            ...     "lease_token": job.lease_token,
            ...     "fencing_token": job.fencing_token,
            ...     "partition_key": job.partition_key,
            ... }
            >>> reserved = client.effect_reserve(
            ...     job.id,
            ...     "charge",
            ...     "payment",
            ...     operation_digest="sha256-of-40-EUR",
            ...     idempotency_key="order-1-charge",
            ...     **lease,
            ... )
            >>> [entry["kind"] for entry in client.governance_ledger(job.id)]
            ['effect_reserved']
        """
        validate_ledger_options(id, limit=limit, from_ms=from_ms, to_ms=to_ms, rev=rev)
        args: builtins.list[Any] = ["FLOW.GOVERNANCE.LEDGER", id]
        _append(args, "PARTITION", partition_key)
        _append(args, "LIMIT", limit)
        _append(args, "FROM_MS", from_ms)
        _append(args, "TO_MS", to_ms)
        _append_bool(args, "REV", rev)
        return cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(self.executor.execute_command(*args)),
        )

    def approval_request(
        self,
        id: str,
        *,
        flow_id: str,
        scope: str,
        reason: str | None = None,
        requested_by: str | None = None,
        assignees: Sequence[str] | None = None,
        policy_hash: str | None = None,
        policy_version: str | int | None = None,
        timeout_ms: int | None = None,
        expires_at_ms: int | None = None,
        now_ms: int | None = None,
    ) -> ApprovalResult:
        """Ask a person for a decision, on record.

        The usual way: a Flow asks and moves to a state such as ``awaiting_approval``,
        your screen lists what is pending, the person decides, and your code then calls
        ``signal`` to move the Flow on. The decision by itself moves no Flow.

        Args:
            id: The approval's own id.
            flow_id: The Flow that asks.
            scope: What it is about, such as ``"refunds"``. Lists filter by it.
            reason: Why it is asked, for the person who decides.
            requested_by: Who asks.
            assignees: Who may decide. For your screen: the server does not check it.
            policy_hash: A note on the rule that made you ask.
            policy_version: The version of that rule.
            timeout_ms: Too late to answer after this many milliseconds.
            expires_at_ms: Too late to answer after this time, in milliseconds since
                1970. ``timeout_ms`` wins over it. Never when both are left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The approval, with ``status`` ``"pending"``.

        Raises:
            FlowAlreadyExistsError: There is an approval of this id.

        Example:
            >>> approval = client.approval_request(
            ...     "refund-7",
            ...     flow_id="order-1",
            ...     scope="refunds",
            ...     reason="over 100 EUR",
            ...     assignees=["ann"],
            ...     timeout_ms=86_400_000,
            ... )
            >>> approval.status
            'pending'
        """
        validate_approval_request(
            id=id,
            flow_id=flow_id,
            scope=scope,
            policy_hash=policy_hash,
            policy_version=policy_version,
            timeout_ms=timeout_ms,
            expires_at_ms=expires_at_ms,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.APPROVAL.REQUEST", id]
        _append(args, "FLOW_ID", flow_id)
        _append(args, "SCOPE", scope)
        _append(args, "REASON", reason)
        _append(args, "REQUESTED_BY", requested_by)
        _append(
            args,
            "ASSIGNEES",
            list(validate_string_sequence(assignees, name="assignees"))
            if assignees is not None
            else None,
        )
        _append(args, "POLICY_HASH", policy_hash)
        _append(args, "POLICY_VERSION", policy_version)
        _append(args, "TIMEOUT_MS", timeout_ms)
        _append(args, "EXPIRES_AT_MS", expires_at_ms)
        _append(args, "NOW", now_ms)
        return ApprovalResult.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def approval_approve(
        self,
        id: str,
        *,
        approver: str,
        reason: str | None = None,
        now_ms: int | None = None,
    ) -> ApprovalResult:
        """Say yes to a pending approval. The first answer counts.

        Args:
            id: The approval's id.
            approver: Who decided.
            reason: Why.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The approval, with ``status`` ``"approved"``.

        Raises:
            FlowNotFoundError: There is no such approval.
            FerricStoreError: It was already decided, or it expired.

        Example:
            >>> asked = client.approval_request("refund-8", flow_id="order-1", scope="refunds")
            >>> done = client.approval_approve("refund-8", approver="ann", reason="parcel was lost")
            >>> done.status, done.decided_by
            ('approved', 'ann')
        """
        return self._approval_status("FLOW.APPROVAL.APPROVE", id, approver, reason, now_ms)

    def approval_reject(
        self,
        id: str,
        *,
        approver: str,
        reason: str | None = None,
        now_ms: int | None = None,
    ) -> ApprovalResult:
        """Say no to a pending approval. The first answer counts.

        Args:
            id: The approval's id.
            approver: Who decided.
            reason: Why.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The approval, with ``status`` ``"rejected"``.

        Raises:
            FlowNotFoundError: There is no such approval.
            FerricStoreError: It was already decided, or it expired.

        Example:
            >>> asked = client.approval_request("refund-9", flow_id="order-1", scope="refunds")
            >>> done = client.approval_reject("refund-9", approver="bob", reason="too late")
            >>> done.status
            'rejected'
        """
        return self._approval_status("FLOW.APPROVAL.REJECT", id, approver, reason, now_ms)

    def _approval_status(
        self,
        command: str,
        id: str,
        approver: str,
        reason: str | None,
        now_ms: int | None,
    ) -> ApprovalResult:
        validate_approval_decision(id=id, approver=approver, now_ms=now_ms)
        args: builtins.list[Any] = [command, id]
        _append(args, "APPROVER", approver)
        _append(args, "REASON", reason)
        _append(args, "NOW", now_ms)
        return ApprovalResult.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def approval_get(self, id: str) -> ApprovalResult | None:
        """Read one approval, for example before a worker does what was asked for.

        Args:
            id: The approval's id.

        Returns:
            The approval, or ``None`` when there is none. ``status`` is ``"pending"``,
            ``"approved"``, ``"rejected"`` or ``"expired"``.

        Example:
            >>> asked = client.approval_request("refund-10", flow_id="order-1", scope="refunds")
            >>> client.approval_get("refund-10").status
            'pending'
        """
        validate_nonempty_string(id, name="id")
        response = cast(
            dict[str, Any] | None,
            _normalize_admin_response(self.executor.execute_command("FLOW.APPROVAL.GET", id)),
        )
        return ApprovalResult.from_resp(response) if response is not None else None

    def approval_list(
        self,
        *,
        status: str | None = None,
        scope: str | None = None,
        partition_key: str | bytes | None = None,
        flow_id: str | None = None,
        limit: int | None = None,
    ) -> builtins.list[ApprovalResult]:
        """List approvals, newest first: what a person has to look at.

        Args:
            status: Only ``"pending"``, ``"approved"`` or ``"rejected"``.
            scope: Only approvals about this.
            partition_key: Stands in for ``scope`` when that is left out.
            flow_id: Only approvals this Flow asked for.
            limit: At most this many, up to 1,000. 100 when left out.

        Returns:
            A list of approvals, empty when none match.

        Example:
            >>> asked = client.approval_request("refund-11", flow_id="order-1", scope="refunds")
            >>> [item.id for item in client.approval_list(status="pending", scope="refunds")]
            ['refund-11']
        """
        validate_approval_list(
            status=status,
            scope=scope,
            partition_key=partition_key,
            flow_id=flow_id,
            limit=limit,
        )
        args: builtins.list[Any] = ["FLOW.APPROVAL.LIST"]
        _append(args, "STATUS", status)
        _append(args, "SCOPE", scope)
        _append(args, "PARTITION", partition_key)
        _append(args, "FLOW_ID", flow_id)
        _append(args, "LIMIT", limit)
        response = cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(self.executor.execute_command(*args)),
        )
        return [ApprovalResult.from_resp(item) for item in response]

    def governance_overview(
        self,
        *,
        scope: str | None = None,
        partition_key: str | bytes | None = None,
        status: str | None = None,
        flow_id: str | None = None,
        limit: int | None = None,
    ) -> GovernanceOverview:
        """Read approvals, budgets, limits and circuits together, for an operator's page.

        Args:
            scope: Only this scope.
            partition_key: Stands in for ``scope`` when that is left out.
            status: Only approvals of this status.
            flow_id: Only approvals this Flow asked for.
            limit: At most this many of each. 100 when left out.

        Returns:
            The lists, and ``counts`` of them.

        Example:
            >>> asked = client.approval_request("refund-12", flow_id="order-1", scope="refunds")
            >>> overview = client.governance_overview()
            >>> overview.counts["pending_approvals"]
            1
        """
        validate_approval_list(
            status=status,
            scope=scope,
            partition_key=partition_key,
            flow_id=flow_id,
            limit=limit,
        )
        args: builtins.list[Any] = ["FLOW.GOVERNANCE.OVERVIEW"]
        _append(args, "SCOPE", scope)
        _append(args, "PARTITION", partition_key)
        _append(args, "STATUS", status)
        _append(args, "FLOW_ID", flow_id)
        _append(args, "LIMIT", limit)
        return GovernanceOverview.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def circuit_open(
        self,
        scope: str,
        *,
        open_ms: int | None = None,
        failure_threshold: int | None = None,
        window_ms: int | None = None,
        min_calls: int | None = None,
        failure_rate_pct: int | None = None,
        latency_threshold_ms: int | None = None,
        error_classes: Sequence[str] | None = None,
        half_open_max_probes: int | None = None,
        half_open_success_threshold: int | None = None,
        now_ms: int | None = None,
    ) -> CircuitBreakerStatus:
        """Open a circuit: tell all workers to leave a service alone for a while.

        A circuit is a switch that all workers can see. You open and close it, and your
        workers look at it before they call the service: the server does not watch your
        calls, and an open circuit does not stop claims.

        Args:
            scope: The service, such as ``"stripe"``.
            open_ms: How long until a worker may try it again, in milliseconds. 30,000
                when left out.
            failure_threshold: Your rule for opening it: this many failures. This and the
                fields below are kept with the circuit, so that every worker reads the
                same rules. The server does not act on them. 5 when left out.
            window_ms: Count failures over this many milliseconds.
            min_calls: Judge only after this many calls, up to 64.
            failure_rate_pct: Open at this percentage of failures.
            latency_threshold_ms: Count a call slower than this as a failure.
            error_classes: Which errors count.
            half_open_max_probes: How many trial calls to allow at once after
                ``open_ms``. 1 when left out.
            half_open_success_threshold: How many of them must work before you close it.
                1 when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The circuit, with ``status`` ``"open"``.

        Example:
            >>> client.circuit_open("stripe", open_ms=60_000).status
            'open'
        """
        validated_error_classes = validate_circuit_open(
            scope,
            open_ms=open_ms,
            failure_threshold=failure_threshold,
            window_ms=window_ms,
            min_calls=min_calls,
            failure_rate_pct=failure_rate_pct,
            latency_threshold_ms=latency_threshold_ms,
            error_classes=error_classes,
            half_open_max_probes=half_open_max_probes,
            half_open_success_threshold=half_open_success_threshold,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.CIRCUIT.OPEN", scope]
        _append(args, "OPEN_MS", open_ms)
        _append(args, "FAILURE_THRESHOLD", failure_threshold)
        _append(args, "WINDOW_MS", window_ms)
        _append(args, "MIN_CALLS", min_calls)
        _append(args, "FAILURE_RATE_PCT", failure_rate_pct)
        _append(args, "LATENCY_THRESHOLD_MS", latency_threshold_ms)
        _append(
            args,
            "ERROR_CLASSES",
            list(validated_error_classes) if validated_error_classes is not None else None,
        )
        _append(args, "HALF_OPEN_MAX_PROBES", half_open_max_probes)
        _append(args, "HALF_OPEN_SUCCESS_THRESHOLD", half_open_success_threshold)
        _append(args, "NOW", now_ms)
        return CircuitBreakerStatus.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def circuit_close(self, scope: str, *, now_ms: int | None = None) -> CircuitBreakerStatus:
        """Close a circuit: the service is back.

        Args:
            scope: The service.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The circuit, with ``status`` ``"closed"``, also when it was never open.

        Example:
            >>> opened = client.circuit_open("smtp")
            >>> client.circuit_close("smtp").status
            'closed'
        """
        validate_circuit_operation(scope, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.CIRCUIT.CLOSE", scope]
        _append(args, "NOW", now_ms)
        return CircuitBreakerStatus.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def circuit_get(self, scope: str) -> CircuitBreakerStatus | None:
        """Read a circuit, before you call the service it is about.

        Args:
            scope: The service.

        Returns:
            The circuit, or ``None`` when it was never opened. ``status`` stays
            ``"open"`` until somebody closes it: after ``opened_at_ms + open_ms`` try one
            call, and close it when that works.

        Example:
            >>> client.circuit_get("smtp") is None
            True
            >>> opened = client.circuit_open("smtp", open_ms=60_000)
            >>> client.circuit_get("smtp").status
            'open'
        """
        validate_circuit_operation(scope)
        response = cast(
            dict[str, Any] | None,
            _normalize_admin_response(self.executor.execute_command("FLOW.CIRCUIT.GET", scope)),
        )
        return CircuitBreakerStatus.from_resp(response) if response is not None else None

    def budget_reserve(
        self,
        scope: str,
        amount: int,
        *,
        limit: int | None = None,
        window_ms: int | None = None,
        reservation_id: str | None = None,
        now_ms: int | None = None,
    ) -> BudgetResult:
        """Set part of a budget aside before you spend it.

        A budget is so much of something in a window of time: 100 EUR a day, a million
        tokens an hour. Reserve what a call may cost before you make it and
        ``budget_commit`` what it did cost, so ten workers together stay under the
        budget also while their calls are running.

        Args:
            scope: The budget, such as ``"llm-tokens"``.
            amount: How much to set aside, 1 or more, in any whole unit: cents, tokens.
            limit: How much there is in a window. Needed the first time.
            window_ms: How long a window is, in milliseconds. Needed the first time.
            reservation_id: Your name for this reservation. The same one again reserves
                nothing more, so a retry is safe. Made up when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The budget and the reservation: ``remaining`` and ``reservation_id``.

        Raises:
            FerricStoreError: There is not that much left. ``retry_after_ms`` says when
                the window starts again: ``release`` the Flow until then.

        Example:
            >>> held = client.budget_reserve(
            ...     "llm-tokens", 600, limit=1_000, window_ms=3_600_000, reservation_id="call-1"
            ... )
            >>> held.remaining
            400
            >>> spent = client.budget_commit("llm-tokens", "call-1", 250)
            >>> spent.remaining
            750
        """
        validate_budget_reserve(
            scope,
            amount,
            limit=limit,
            window_ms=window_ms,
            reservation_id=reservation_id,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.BUDGET.RESERVE", scope]
        _append(args, "AMOUNT", amount)
        _append(args, "LIMIT", limit)
        _append(args, "WINDOW_MS", window_ms)
        _append(args, "RESERVATION_ID", reservation_id)
        _append(args, "NOW", now_ms)
        return BudgetResult.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def budget_commit(
        self,
        scope: str,
        reservation_id: str,
        actual_amount: int,
        *,
        usage: Mapping[str, Any] | None = None,
        now_ms: int | None = None,
    ) -> BudgetResult:
        """Say what a reserved call really cost. What was not used is free again.

        Args:
            scope: The budget.
            reservation_id: The reservation.
            actual_amount: What it cost. It may be more than was reserved, and 0.
            usage: Notes of your own, such as the model.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The budget, with ``status`` ``"committed"``.

        Raises:
            FlowNotFoundError: There is no such reservation.

        Example:
            >>> held = client.budget_reserve("sms", 5, limit=100, window_ms=86_400_000)
            >>> done = client.budget_commit("sms", held.reservation_id, 3, usage={"country": "IT"})
            >>> done.used, done.status
            (3, 'committed')
        """
        validate_budget_settlement(
            scope,
            reservation_id,
            actual_amount=actual_amount,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.BUDGET.COMMIT", scope]
        _append(args, "RESERVATION_ID", reservation_id)
        _append(args, "ACTUAL_AMOUNT", actual_amount)
        _append(args, "USAGE", dict(usage) if usage is not None else None)
        _append(args, "NOW", now_ms)
        return BudgetResult.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def budget_release(
        self,
        scope: str,
        reservation_id: str,
        *,
        now_ms: int | None = None,
    ) -> BudgetResult:
        """Give a reservation back: the call was never made.

        Args:
            scope: The budget.
            reservation_id: The reservation.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The budget, with ``status`` ``"released"``.

        Raises:
            FlowNotFoundError: There is no such reservation.

        Example:
            >>> held = client.budget_reserve("sms", 5, limit=100, window_ms=86_400_000)
            >>> client.budget_release("sms", held.reservation_id).remaining
            100
        """
        validate_budget_settlement(scope, reservation_id, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.BUDGET.RELEASE", scope]
        _append(args, "RESERVATION_ID", reservation_id)
        _append(args, "NOW", now_ms)
        return BudgetResult.from_resp(
            cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))
        )

    def budget_get(self, scope: str) -> BudgetResult | None:
        """Read how much of a budget is used and left.

        Args:
            scope: The budget.

        Returns:
            The budget, or ``None`` when nothing was ever reserved from it.

        Example:
            >>> held = client.budget_reserve("sms", 5, limit=100, window_ms=86_400_000)
            >>> budget = client.budget_get("sms")
            >>> budget.used, budget.remaining
            (5, 95)
        """
        validate_nonempty_string(scope, name="scope")
        response = cast(
            dict[str, Any] | None,
            _normalize_admin_response(self.executor.execute_command("FLOW.BUDGET.GET", scope)),
        )
        return BudgetResult.from_resp(response) if response is not None else None

    def budget_list(
        self,
        *,
        scope: str | None = None,
        partition_key: str | bytes | None = None,
        limit: int | None = None,
    ) -> builtins.list[BudgetResult]:
        """List budgets, for a page that shows what each team has spent.

        Args:
            scope: Only this one.
            partition_key: Stands in for ``scope`` when that is left out: the server lists
                the entries whose scope is this key.
            limit: At most this many, up to 1,000. 100 when left out.

        Returns:
            A list of budgets, empty when there are none.

        Example:
            >>> held = client.budget_reserve("sms", 5, limit=100, window_ms=86_400_000)
            >>> [(budget.scope, budget.used) for budget in client.budget_list()]
            [('sms', 5)]
        """
        validate_budget_list(scope=scope, partition_key=partition_key, limit=limit)
        args: builtins.list[Any] = ["FLOW.BUDGET.LIST"]
        _append(args, "SCOPE", scope)
        _append(args, "PARTITION", partition_key)
        _append(args, "LIMIT", limit)
        response = cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(self.executor.execute_command(*args)),
        )
        return [BudgetResult.from_resp(item) for item in response]

    def limit_lease(
        self,
        scope: str,
        *,
        shard_id: int,
        amount: int,
        ttl_ms: int,
        limit: int | None = None,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        """Take credits of a limit for this process, or keep the ones it has.

        A limit is how many of something may run *at once*, such as connections to an old
        database. Your process leases credits, spends one for each thing it starts, and
        releases it when that ends. Credits of a process that dies come back when its
        lease runs out.

        For the number of handlers in one worker process you need none of this: that is
        the worker's ``concurrency``.

        Args:
            scope: The limit, such as ``"old-db"``.
            shard_id: Who is asking: a number from 0, below the server's count of shards.
                Give each process its own.
            amount: How many credits, 1 to 1,000.
            ttl_ms: How long they are yours unless you ask again, in milliseconds.
            limit: How many there are in all. Needed the first time.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            A dict with ``lease``, what this process has (``available``, ``in_use``,
            ``expires_at_ms``), and ``owner``, the whole limit (``limit``, ``free``).

        Example:
            >>> held = client.limit_lease("old-db", shard_id=0, amount=2, ttl_ms=60_000, limit=5)
            >>> held["lease"]["available"], held["owner"]["free"]
            (2, 3)
        """
        validate_limit_lease(
            scope,
            shard_id=shard_id,
            amount=amount,
            ttl_ms=ttl_ms,
            limit=limit,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.LIMIT.LEASE", scope]
        _append(args, "SHARD_ID", shard_id)
        _append(args, "AMOUNT", amount)
        _append(args, "LIMIT", limit)
        _append(args, "TTL_MS", ttl_ms)
        _append(args, "NOW", now_ms)
        return cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))

    def limit_spend(
        self,
        scope: str,
        *,
        shard_id: int,
        amount: int,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        """Use credits that this process leased, for something it starts now.

        Args:
            scope: The limit.
            shard_id: The number the credits were leased with.
            amount: How many to use, 1 to 1,000.
            ttl_ms: Keep all credits of this lease for at least this many milliseconds from
                now. Their time stays as it is when left out, and never gets shorter.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            What ``limit_lease`` returns, with ``reservation_ids``: keep them for
            ``limit_release``.

        Raises:
            FerricStoreError: No credits are left. Lease more, or wait for one to be
                released.

        Example:
            >>> held = client.limit_lease("old-db", shard_id=0, amount=1, ttl_ms=60_000, limit=1)
            >>> spent = client.limit_spend("old-db", shard_id=0, amount=1)
            >>> spent["lease"]["available"], len(spent["reservation_ids"])
            (0, 1)
        """
        validate_limit_spend(scope, shard_id=shard_id, amount=amount, ttl_ms=ttl_ms, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.LIMIT.SPEND", scope]
        _append(args, "SHARD_ID", shard_id)
        _append(args, "AMOUNT", amount)
        _append(args, "TTL_MS", ttl_ms)
        _append(args, "NOW", now_ms)
        return cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))

    def limit_release(
        self,
        scope: str,
        *,
        shard_id: int,
        reservation_ids: Sequence[str],
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        """Give spent credits back: the thing they were for has ended.

        Args:
            scope: The limit.
            shard_id: The number the credits were leased with.
            reservation_ids: The ids ``limit_spend`` returned.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The whole limit: ``limit``, ``free`` and the ``leases`` by shard.

        Example:
            >>> held = client.limit_lease("old-db", shard_id=0, amount=1, ttl_ms=60_000, limit=1)
            >>> spent = client.limit_spend("old-db", shard_id=0, amount=1)
            >>> after = client.limit_release(
            ...     "old-db", shard_id=0, reservation_ids=spent["reservation_ids"]
            ... )
            >>> after["leases"]["0"]["available"]
            1
        """

        validated_reservation_ids = validate_limit_release(
            scope,
            shard_id=shard_id,
            reservation_ids=reservation_ids,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.LIMIT.RELEASE", scope]
        _append(args, "SHARD_ID", shard_id)
        _append(args, "RESERVATION_IDS", list(validated_reservation_ids))
        _append(args, "NOW", now_ms)
        return cast(dict[str, Any], _normalize_admin_response(self.executor.execute_command(*args)))

    def limit_get(self, scope: str, *, now_ms: int | None = None) -> dict[str, Any] | None:
        """Read one limit and who holds its credits.

        Args:
            scope: The limit.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            A dict with ``limit``, ``free`` and the ``leases`` by shard, or ``None`` when
            there is no such limit.

        Example:
            >>> held = client.limit_lease("old-db", shard_id=0, amount=1, ttl_ms=60_000, limit=3)
            >>> client.limit_get("old-db")["free"]
            2
        """
        validate_limit_get(scope, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.LIMIT.GET", scope]
        _append(args, "NOW", now_ms)
        return cast(
            dict[str, Any] | None,
            _normalize_admin_response(self.executor.execute_command(*args)),
        )

    def limit_list(
        self,
        *,
        scope: str | None = None,
        partition_key: str | bytes | None = None,
        limit: int | None = None,
        now_ms: int | None = None,
    ) -> builtins.list[dict[str, Any]]:
        """List limits, also those that policies set on running Flows.

        A policy's limit has a scope that starts with ``flow-running:``.

        Args:
            scope: Only this one.
            partition_key: Stands in for ``scope`` when that is left out: the server lists
                the entries whose scope is this key.
            limit: At most this many, up to 1,000. 100 when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            A list of dicts as ``limit_get`` returns them.

        Example:
            >>> held = client.limit_lease("old-db", shard_id=0, amount=1, ttl_ms=60_000, limit=3)
            >>> [item["scope"] for item in client.limit_list()]
            ['old-db']
        """
        validate_limit_list(
            scope=scope,
            partition_key=partition_key,
            limit=limit,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.LIMIT.LIST"]
        _append(args, "SCOPE", scope)
        _append(args, "PARTITION", partition_key)
        _append(args, "LIMIT", limit)
        _append(args, "NOW", now_ms)
        return cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(self.executor.execute_command(*args)),
        )

    def retention_cleanup(
        self,
        *,
        limit: int | None = None,
        now_ms: int | None = None,
    ) -> dict[Any, Any]:
        """Remove ended Flows whose retention is over, now.

        It also ends Flows that ran past their ``max_active_ms``. The server does both
        by itself: use this in tests, or to free space at once.

        Args:
            limit: At most this many Flows. 100 when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            A dict with ``bytes`` keys: how many ``b"flows"`` were removed with their
            ``b"history"`` and ``b"values"``, how many were ended
            (``b"active_timeouts"``), and ``b"more?"`` when there is more to do.

        Example:
            >>> import time
            >>> client.create("scratch-1", type="scratch", max_active_ms=20)
            b'OK'
            >>> time.sleep(0.1)
            >>> client.retention_cleanup()[b"active_timeouts"]
            1
            >>> client.get("scratch-1").state
            'failed'
        """
        validate_retention_cleanup(limit=limit, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.RETENTION_CLEANUP"]
        _append(args, "LIMIT", limit)
        _append(args, "NOW", now_ms)
        return dict(self.executor.execute_command(*args) or {})
