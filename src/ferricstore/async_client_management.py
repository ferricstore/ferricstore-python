"""Policies, worker counts, server state and users, for the ``async`` client."""

from __future__ import annotations

import builtins
import warnings
from collections.abc import Mapping, Sequence
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.client_helpers import (
    _append,
    _command_with_request_context,
    _invocation_create_args,
    _invocation_definition_put_args,
    _management_pair_args,
    _management_rule_args,
    _normalize_admin_response,
    _parse_acl_user,
)
from ferricstore.temporary_login import (
    IssuedTemporaryLogin,
    TemporaryLogin,
    TemporaryLoginRenewal,
    _build_issue_temporary_login_args,
    _build_list_temporary_logins_args,
    _build_renew_temporary_login_args,
    _build_revoke_temporary_logins_args,
    _translate_temporary_login_error,
)


class _AsyncClientManagementMixin(_AsyncClientMixinBase):
    async def capabilities(self) -> dict[str, Any]:
        """Ask the server what it can do, before you use something not every server has.

        Returns:
            A dict of names and booleans, such as ``namespace_management``. A name that
            is missing means the server does not have it.

        Example:
            >>> abilities = await client.capabilities()
            >>> abilities.get("quota_management", False)
            False
        """
        return cast(
            dict[str, Any],
            _normalize_admin_response(
                await self.executor.execute_command("FERRICSTORE.CAPABILITIES")
            ),
        )

    async def acl_set_user(self, username: str, rules: Sequence[Any] | Any) -> Any:
        """Make a user, or change what one may do.

        Give every service its own user with only the rights it needs, so that a leaked
        password does not open everything. A new user may do nothing and is switched off.
        Once one user has a password, every new connection has to sign in: make a user for
        yourself first.

        Args:
            username: The user's name.
            rules: The rules, applied in order to what is there. ``"on"`` lets the user
                sign in, ``">secret"`` sets the password, ``"~mail*"`` gives the keys and
                partitions that start so, ``"+FLOW.CLAIM_DUE"`` one command and
                ``"+@read"`` a group. A list with one rule per item: one text with
                several rules is refused.

        Returns:
            ``"OK"``.

        Raises:
            InvalidCommandError: The server does not know a rule. The user is unchanged.

        Example:
            A worker that can only do its work:

            >>> await client.acl_set_user(
            ...     "mailer",
            ...     ["on", ">a-long-secret", "~mail*", "+FLOW.CLAIM_DUE", "+FLOW.COMPLETE"],
            ... )
            'OK'
            >>> await client.acl_del_user("mailer")
            1
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                "ACL",
                "SETUSER",
                username,
                *_management_rule_args(rules),
            )
        )

    async def acl_del_user(self, username: str) -> Any:
        """Remove a user. Connections it has open lose their rights.

        Args:
            username: The user's name.

        Returns:
            ``1``. ``0`` for a user that is not there.

        Raises:
            FerricStoreError: It is the user ``default``, which cannot be removed.

        Example:
            >>> await client.acl_set_user("temp", ["on", ">a-long-secret"])
            'OK'
            >>> await client.acl_del_user("temp")
            1
        """
        return _normalize_admin_response(
            await self.executor.execute_command("ACL", "DELUSER", username)
        )

    async def acl_get_user(self, username: str) -> Any:
        """Read what one user may do. Passwords come back as hashes.

        Args:
            username: The user's name.

        Returns:
            A dict with ``enabled``, ``passwords``, ``keys`` and what else the server says:
            ``rules``. ``None`` for a user that is not there.

        Example:
            >>> user = await client.acl_get_user("default")
            >>> user["enabled"]
            True
            >>> await client.acl_get_user("nobody") is None
            True
        """
        return _parse_acl_user(await self.executor.execute_command("ACL", "GETUSER", username))

    async def acl_list_users(self) -> Any:
        """Read all users and their rules, one text per user.

        Returns:
            A list of texts that start with ``user`` and the name.

        Example:
            >>> [line.split()[1] for line in await client.acl_list_users()]
            ['default']
        """
        return _normalize_admin_response(await self.executor.execute_command("ACL", "LIST"))

    async def acl_save(self) -> Any:
        """Write the users to a file on the server, to copy them to another one.

        ferricstore2 keeps users without this.

        Returns:
            ``"OK"``.

        Example:
            >>> await client.acl_save()
            'OK'
        """
        return _normalize_admin_response(await self.executor.execute_command("ACL", "SAVE"))

    async def issue_temporary_login(
        self,
        *,
        ttl_seconds: int,
        rules: Sequence[str],
        max_seconds: int | None = None,
        name: str | None = None,
        types: Sequence[str] = (),
    ) -> TemporaryLogin:
        """Issue a short-lived temporary login for a worker or job (``ACL ISSUE``).

        The server generates a random username and password, scopes the login to ``rules``
        (and optional Flow ``types``), and expires it automatically after ``ttl_seconds``.
        Pass ``max_seconds`` to let the temporary login renew itself up to that hard cap;
        workers using such a login renew automatically without extra configuration.

        Needs ``ferricstore2`` 0.2.17 or newer.

        Args:
            ttl_seconds: Initial lifetime in seconds, from 1 to 604,800 (7 days).
            rules: Non-empty sequence of ACL rules for the login, such as
                ``("~acme:*", "+@worker")``.
            max_seconds: Hard total lifetime cap in seconds, from ``ttl_seconds`` to
                604,800. Leave out for a non-renewable login.
            name: Optional prefix for the generated username (1 to 64 ASCII characters
                matching ``[A-Za-z0-9._-]+``).
            types: Optional Flow type names the login may operate on (each non-empty, up
                to 128 UTF-8 bytes).

        Returns:
            A :class:`TemporaryLogin` holding the generated username, one-time password,
            and server-clock deadlines.

        Raises:
            ValueError: Any argument is out of range or malformed. Nothing is sent.
            FerricStoreError: The server refused the command, does not support temporary
                logins yet (older than 0.2.17), or needs ``CLUSTER.UPGRADE FINALIZE``.

        Example:
            >>> login = await client.issue_temporary_login(
            ...     ttl_seconds=60,
            ...     max_seconds=300,
            ...     name="mailer",
            ...     types=("mail",),
            ...     rules=("~acme:*", "+@worker"),
            ... )
            >>> login.username.startswith("mailer.") and login.can_self_renew
            True
            >>> await client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_issue_temporary_login_args(
            ttl_seconds=ttl_seconds,
            rules=rules,
            max_seconds=max_seconds,
            name=name,
            types=types,
        )
        try:
            response = await self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return TemporaryLogin.from_resp(response)

    async def renew_temporary_login(
        self,
        username: str,
        *,
        ttl_seconds: int,
    ) -> TemporaryLoginRenewal:
        """Extend the lifetime of an active temporary login (``ACL RENEW``).

        May be called by the issuer or, when issued with ``max_seconds``, by the temporary
        login itself (clamped by the server to its initial TTL and ``max_expires_at_ms``).

        Needs ``ferricstore2`` 0.2.17 or newer.

        Args:
            username: Temporary login username to extend.
            ttl_seconds: Requested TTL in seconds, from 1 to 604,800 (7 days).

        Returns:
            A :class:`TemporaryLoginRenewal` with the updated server-clock deadlines.

        Raises:
            ValueError: ``username`` is empty or ``ttl_seconds`` is out of range.
            FerricStoreError: The login does not exist, was revoked, cannot be renewed, or
                the server does not support temporary logins.

        Example:
            >>> login = await client.issue_temporary_login(
            ...     ttl_seconds=30, max_seconds=120, rules=("~acme:*", "+@worker")
            ... )
            >>> renewal = await client.renew_temporary_login(login.username, ttl_seconds=60)
            >>> renewal.expires_at_ms >= login.expires_at_ms
            True
            >>> await client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_renew_temporary_login_args(username, ttl_seconds=ttl_seconds)
        try:
            response = await self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return TemporaryLoginRenewal.from_resp(response)

    async def revoke_temporary_logins(
        self,
        usernames: Sequence[str] | str | None = None,
        *,
        all_logins: bool = False,
        issued_by: str | None = None,
    ) -> int:
        """Revoke one or more active temporary logins immediately (``ACL REVOKE``).

        Active connections authenticated with a revoked login are terminated by the server.
        Provide exactly one target mode: specific ``usernames``, ``all_logins=True``, or
        ``issued_by`` (optionally with ``all_logins=True``).

        Needs ``ferricstore2`` 0.2.17 or newer.

        Args:
            usernames: One temporary login username or a non-empty sequence of usernames.
                Cannot be combined with ``all_logins`` or ``issued_by``.
            all_logins: ``True`` revokes every temporary login issued by the caller (or by
                ``issued_by`` when given).
            issued_by: Revoke every temporary login issued by this static account
                (``ACL REVOKE ALL BY <issuer>``).

        Returns:
            Number of temporary logins revoked.

        Raises:
            ValueError: Target arguments are missing, empty, or ambiguous.
            FerricStoreError: The server refused the command or does not support temporary
                logins.

        Example:
            >>> login = await client.issue_temporary_login(
            ...     ttl_seconds=60, rules=("~acme:*", "+@worker")
            ... )
            >>> await client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_revoke_temporary_logins_args(
            usernames, all_logins=all_logins, issued_by=issued_by
        )
        try:
            response = await self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return int(response)

    async def list_temporary_logins(
        self,
        *,
        all_logins: bool = False,
        issued_by: str | None = None,
    ) -> builtins.list[IssuedTemporaryLogin]:
        """List live temporary logins visible to the caller (``ACL ISSUED``).

        With no arguments, lists logins issued by the current user. Pass ``all_logins=True``
        or ``issued_by`` to inspect logins across issuers (requires admin permission).

        Needs ``ferricstore2`` 0.2.17 or newer.

        Args:
            all_logins: ``True`` lists every live temporary login across all issuers
                (``ACL ISSUED ALL``). Mutually exclusive with ``issued_by``.
            issued_by: List live temporary logins issued by this static account
                (``ACL ISSUED BY <issuer>``). Mutually exclusive with ``all_logins=True``.

        Returns:
            List of :class:`IssuedTemporaryLogin` records.

        Raises:
            ValueError: ``all_logins=True`` and ``issued_by`` were both given, or
                ``issued_by`` is empty.
            FerricStoreError: The server refused the command or does not support temporary
                logins.

        Example:
            >>> login = await client.issue_temporary_login(
            ...     ttl_seconds=60, rules=("~acme:*", "+@worker")
            ... )
            >>> any(
            ...     item.username == login.username
            ...     for item in await client.list_temporary_logins()
            ... )
            True
            >>> await client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_list_temporary_logins_args(all_logins=all_logins, issued_by=issued_by)
        try:
            response = await self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return IssuedTemporaryLogin.list_from_resp(response)

    async def ensure_namespace(
        self,
        prefix: str,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Register a namespace, a key prefix that belongs to one customer or team.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The prefix, such as ``"tenant:acme:"``.
            attrs: Facts to keep with it, such as ``{"owner": "billing"}``. Names are sent
                in capitals and ``None`` values are left out.
            **kwargs: More facts, written as arguments. They win over ``attrs``.

        Returns:
            What the server answers.

        Example:
            ::

                if (await client.capabilities()).get("namespace_management"):
                    await client.ensure_namespace("tenant:acme:", owner="billing")
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                "FERRICSTORE.NAMESPACE",
                "ENSURE",
                prefix,
                *_management_pair_args(attrs, kwargs),
            )
        )

    async def get_namespace(self, prefix: str) -> Any:
        """Read one namespace and the facts kept with it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The prefix you registered.

        Returns:
            What the server knows about it.

        Example:
            ::

                await client.get_namespace("tenant:acme:")
        """
        return _normalize_admin_response(
            await self.executor.execute_command("FERRICSTORE.NAMESPACE", "GET", prefix)
        )

    async def list_namespaces(self) -> Any:
        """Read every registered namespace.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            The server's list.

        Example:
            ::

                for namespace in await client.list_namespaces():
                    print(namespace)
        """
        return _normalize_admin_response(
            await self.executor.execute_command("FERRICSTORE.NAMESPACE", "LIST")
        )

    async def delete_namespace(self, prefix: str) -> Any:
        """Remove the registration of a namespace.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The prefix you registered.

        Returns:
            What the server answers.

        Example:
            ::

                await client.delete_namespace("tenant:acme:")
        """
        return _normalize_admin_response(
            await self.executor.execute_command("FERRICSTORE.NAMESPACE", "DELETE", prefix)
        )

    async def set_quota(
        self,
        namespace: str,
        quota_spec: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Limit how much one namespace may use, so one customer cannot fill the server.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            namespace: The namespace's prefix.
            quota_spec: The limits, such as ``{"keys": 100_000}``. Names are sent in
                capitals and ``None`` values are left out.
            **kwargs: More limits, written as arguments. They win over ``quota_spec``.

        Returns:
            What the server answers.

        Example:
            ::

                await client.set_quota("tenant:acme:", keys=100_000, bytes=1_000_000_000)
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                "FERRICSTORE.QUOTA",
                "SET",
                namespace,
                *_management_pair_args(quota_spec, kwargs),
            )
        )

    async def get_quota(self, namespace: str) -> Any:
        """Read the limits of one namespace.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            namespace: The namespace's prefix.

        Returns:
            The limits.

        Example:
            ::

                await client.get_quota("tenant:acme:")
        """
        return _normalize_admin_response(
            await self.executor.execute_command("FERRICSTORE.QUOTA", "GET", namespace)
        )

    async def quota_usage(self, namespace: str) -> Any:
        """Read how much of its limits one namespace uses.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            namespace: The namespace's prefix.

        Returns:
            A dict with ``scope`` and ``usage``: ``keys``, ``bytes``, ``flow_count`` and
            ``ops_per_sec``.

        Example:
            >>> used = await client.quota_usage("tenant:acme:")
            >>> sorted(used["usage"])
            ['bytes', 'flow_count', 'keys', 'ops_per_sec']
        """
        return _normalize_admin_response(
            await self.executor.execute_command("FERRICSTORE.QUOTA", "USAGE", namespace)
        )

    async def cluster_info(self) -> dict[str, Any]:
        """Read the server's health and abilities in one call, for a status page.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``capabilities`` as ``capabilities()`` gives them, and ``health`` with
            ``status``, ``uptime_seconds``, ``shard_count`` and the ``shards``.

        Example:
            >>> info = await client.cluster_info()
            >>> info["health"]["status"]
            'ok'
        """
        return cast(
            dict[str, Any],
            _normalize_admin_response(
                await self.executor.execute_command("FERRICSTORE.TELEMETRY", "CLUSTER_INFO")
            ),
        )

    async def namespace_usage(self, prefix: str) -> dict[str, Any]:
        """Read how much is stored under one prefix.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The namespace's prefix.

        Returns:
            A dict with ``prefix``, ``keys``, ``bytes``, ``flow_count`` and
            ``ops_per_sec``.

        Example:
            >>> (await client.namespace_usage("tenant:acme:"))["prefix"]
            'tenant:acme:'
        """
        return cast(
            dict[str, Any],
            _normalize_admin_response(
                await self.executor.execute_command(
                    "FERRICSTORE.TELEMETRY", "NAMESPACE_USAGE", prefix
                )
            ),
        )

    async def _telemetry_flow_query(
        self,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> builtins.list[Any]:
        return cast(
            builtins.list[Any],
            _normalize_admin_response(
                await self.executor.execute_command(
                    "FERRICSTORE.TELEMETRY",
                    "FLOW_QUERY",
                    *_management_pair_args(attrs, kwargs),
                )
            ),
        )

    async def telemetry_flow_query(
        self,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> builtins.list[Any]:
        """Deprecated: use ``query`` instead. Sends the old ``FERRICSTORE.TELEMETRY FLOW_QUERY``.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            attrs: Filters, such as ``{"type": "order"}``.
            **kwargs: More filters, written as arguments.

        Returns:
            A list of Flows as dicts.

        Example:
            Write this instead::

                await client.query(
                    "FROM runs WHERE partition_key = @tenant AND type = 'order' RETURN RECORDS",
                    params={"tenant": "acme"},
                )
        """
        warnings.warn(
            "telemetry_flow_query() is deprecated; it sends legacy Elixir-only "
            "FERRICSTORE.TELEMETRY FLOW_QUERY (unsupported on ferricstore2 / embedded nodes). "
            "Use query() (FLOW.QUERY / FQL1) instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return await self._telemetry_flow_query(attrs, **kwargs)

    async def flow_query(
        self,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> builtins.list[Any]:
        """Deprecated: use ``query`` instead. The same as ``telemetry_flow_query``.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            attrs: Filters, such as ``{"type": "order"}``.
            **kwargs: More filters, written as arguments.

        Returns:
            A list of Flows as dicts.

        Example:
            Write this instead::

                await client.query(
                    "FROM runs WHERE partition_key = @tenant AND type = 'order' RETURN RECORDS",
                    params={"tenant": "acme"},
                )
        """
        warnings.warn(
            "flow_query() is deprecated; it sends legacy Elixir-only "
            "FERRICSTORE.TELEMETRY FLOW_QUERY (unsupported on ferricstore2 / embedded nodes). "
            "Use query() (FLOW.QUERY / FQL1) instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return await self._telemetry_flow_query(attrs, **kwargs)

    async def flow_history(
        self,
        id: str,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> builtins.list[Any]:
        """Deprecated: use ``history`` instead. Sends ``FERRICSTORE.TELEMETRY FLOW_HISTORY``.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            id: The Flow's id.
            attrs: Filters, such as ``{"limit": 10}``.
            **kwargs: More filters, written as arguments.

        Returns:
            A list of events as dicts.

        Example:
            Write this instead::

                await client.history("order-42", count=10)
        """
        warnings.warn(
            "flow_history() is deprecated; it sends legacy Elixir-only "
            "FERRICSTORE.TELEMETRY FLOW_HISTORY (unsupported on ferricstore2 / embedded nodes). "
            "Use history() (FLOW.HISTORY) instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return cast(
            builtins.list[Any],
            _normalize_admin_response(
                await self.executor.execute_command(
                    "FERRICSTORE.TELEMETRY",
                    "FLOW_HISTORY",
                    id,
                    *_management_pair_args(attrs, kwargs),
                )
            ),
        )

    async def invocation_definition_put(
        self,
        definition: Mapping[str, Any] | str,
        *,
        request_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Describe a function that others may call by name, or change the description.

        An invocation is a Flow that is made from such a description: whoever calls it
        knows the name and the input, and the description says which type of Flow, which
        state and which limits to use.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            definition: The description, as a dict or JSON text. ``name`` is required.
                ``flow_type`` and ``initial_state`` say which Flow to make
                (``"invocation:<name>"`` and ``"queued"`` when left out), ``enabled``
                switches it off, and ``limits`` may hold ``max_payload_bytes`` and
                ``idempotency_required``.
            request_context: Facts about who asks, such as ``{"subject": "user-7"}``, sent
                with the request. The server uses them only from a login it trusts to say so.

        Returns:
            ``"OK"``.

        Raises:
            FerricStoreError: The description is not valid, for example the name has a
                space in it.

        Example:
            >>> await client.invocation_definition_put(
            ...     {"name": "resize-image", "flow_type": "image", "initial_state": "queued"}
            ... )
            'OK'
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.DEFINITION.PUT",
                    _invocation_definition_put_args(definition),
                    request_context,
                )
            )
        )

    async def invocation_definition_get(
        self,
        name: str,
        *,
        request_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Read one description that ``invocation_definition_put`` stored.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            name: The function's name.
            request_context: Facts about who asks, such as ``{"subject": "user-7"}``, sent
                with the request. The server uses them only from a login it trusts to say so.

        Returns:
            The description as a dict, or ``None`` when there is none.

        Example:
            >>> await client.invocation_definition_put(
            ...     {"name": "resize-image", "flow_type": "image"}
            ... )
            'OK'
            >>> (await client.invocation_definition_get("resize-image"))["flow_type"]
            'image'
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.DEFINITION.GET",
                    [name],
                    request_context,
                )
            )
        )

    async def invocation_definition_list(
        self,
        *,
        request_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Read every description, sorted by name.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            request_context: Facts about who asks, such as ``{"subject": "user-7"}``, sent
                with the request. The server uses them only from a login it trusts to say so.

        Returns:
            A list of dicts.

        Example:
            >>> await client.invocation_definition_put({"name": "resize-image"})
            'OK'
            >>> [d["name"] for d in await client.invocation_definition_list()]
            ['resize-image']
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.DEFINITION.LIST",
                    [],
                    request_context,
                )
            )
        )

    async def invocation_create(
        self,
        name: str,
        attrs: Mapping[str, Any],
        *,
        context: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
        request_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Call a described function: make the Flow its description asks for.

        The payload is stored as JSON. A worker claims the Flow like any other, by the
        ``flow_type`` of the description.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            name: The function's name.
            attrs: The input: ``payload`` with anything JSON can hold, and maybe
                ``attributes``, ``correlation_id`` and ``run_at_ms``.
            context: Facts to send along. The server does not read them: it takes who
                asks from the connection or ``request_context``.
            idempotency_key: A text that names this call. The same name and key again
                give the first Flow instead of a second one.
            request_context: Facts about who asks, such as ``{"subject": "user-7"}``, sent
                with the request. The server uses them only from a login it trusts to say so.

        Returns:
            A dict with ``id``, ``name``, ``flow_type``, ``state`` and ``partition_key``.

        Raises:
            FerricStoreError: There is no such description, it is switched off, the
                payload is too large, or a required ``idempotency_key`` is missing. The
                text says which.

        Example:
            >>> await client.invocation_definition_put(
            ...     {"name": "resize-image", "flow_type": "image"}
            ... )
            'OK'
            >>> call = await client.invocation_create(
            ...     "resize-image", {"payload": {"file": "cat.png"}}, idempotency_key="upload-7"
            ... )
            >>> call["flow_type"], call["state"]
            ('image', 'queued')
            >>> [job] = await client.claim_due("image", worker="w1", partition_key="ANY")
            >>> job.payload
            b'{"file":"cat.png"}'
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.CREATE",
                    _invocation_create_args(
                        name,
                        attrs,
                        context=context,
                        idempotency_key=idempotency_key,
                    ),
                    request_context,
                )
            )
        )

    async def invocation_get(
        self,
        id: str,
        *,
        request_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Read which Flow a call made. Use ``get`` for the Flow's state.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            id: The ``id`` that ``invocation_create`` returned.
            request_context: Facts about who asks, such as ``{"subject": "user-7"}``, sent
                with the request. The server uses them only from a login it trusts to say so.

        Returns:
            A dict with ``id``, ``name``, ``flow_type``, ``partition_key`` and
            ``value_policy`` (the description's limits for values).

        Raises:
            FerricStoreError: There is no such call.

        Example:
            >>> await client.invocation_definition_put(
            ...     {"name": "resize-image", "flow_type": "image"}
            ... )
            'OK'
            >>> call = await client.invocation_create(
            ...     "resize-image", {"payload": {"file": "cat.png"}}
            ... )
            >>> found = await client.invocation_get(call["id"])
            >>> flow = await client.get(found["id"], partition_key=found["partition_key"])
            >>> flow.state
            'queued'
        """
        return _normalize_admin_response(
            await self.executor.execute_command(
                *_command_with_request_context("INVOCATION.GET", [id], request_context)
            )
        )

    async def invocation_partition_list(
        self,
        name: str,
        *,
        scope: str | None = None,
        request_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Read which partitions hold calls of one function, to claim or query them.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            name: The function's name.
            scope: Leave it out: FerricStore 0.12 refuses a call that has it.
            request_context: Facts about who asks, such as ``{"subject": "user-7"}``, sent
                with the request. The server uses them only from a login it trusts to say so.

        Returns:
            The partition keys, sorted.

        Example:
            >>> await client.invocation_definition_put(
            ...     {"name": "resize-image", "partition": {"key": "images"}}
            ... )
            'OK'
            >>> call = await client.invocation_create("resize-image", {"payload": "cat.png"})
            >>> await client.invocation_partition_list("resize-image")
            ['images']
        """
        args: builtins.list[Any] = [name]
        _append(args, "SCOPE", scope)
        return _normalize_admin_response(
            await self.executor.execute_command(
                *_command_with_request_context("INVOCATION.PARTITION.LIST", args, request_context)
            )
        )
