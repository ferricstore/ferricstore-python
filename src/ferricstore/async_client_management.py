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
)


class _AsyncClientManagementMixin(_AsyncClientMixinBase):
    async def capabilities(self) -> dict[str, Any]:
        """Ask the server what it can do, before you use something not every server has.

        Works on both servers.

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
        yourself first. Works on both servers.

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

        Works on both servers.

        Args:
            username: The user's name.

        Returns:
            ``1``. For a user that is not there ferricstore2 answers ``0``.

        Raises:
            FlowNotFoundError: On the FerricStore server: there is no such user.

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
            On ferricstore2 a dict with ``enabled``, ``passwords``, ``keys`` and
            ``rules``, or ``None`` for a user that is not there. On the FerricStore server
            a flat list of names and values, which is empty for a user that is not there.

        Example:
            On ferricstore2::

                user = await client.acl_get_user("mailer")
                if user is None or not user["enabled"]:
                    raise RuntimeError("the mail worker cannot sign in")
        """
        return _normalize_admin_response(
            await self.executor.execute_command("ACL", "GETUSER", username)
        )

    async def acl_list_users(self) -> Any:
        """Read all users and their rules, one text per user.

        Works on both servers.

        Returns:
            A list of texts that start with ``user`` and the name.

        Example:
            >>> [line.split()[1] for line in await client.acl_list_users()]
            ['default']
        """
        return _normalize_admin_response(await self.executor.execute_command("ACL", "LIST"))

    async def acl_save(self) -> Any:
        """Write the users to a file on the server, to copy them to another one.

        Works on both servers. ferricstore2 keeps users without this.

        Returns:
            ``"OK"``.

        Example:
            >>> await client.acl_save()
            'OK'
        """
        return _normalize_admin_response(await self.executor.execute_command("ACL", "SAVE"))

    async def ensure_namespace(
        self,
        prefix: str,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Register a namespace, a key prefix that belongs to one customer or team.

        Only a FerricStore server whose ``capabilities()`` say ``namespace_management:
        True`` answers it. Others, the open-source release and ferricstore2 among them,
        raise :class:`FerricStoreError`.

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

        Only a FerricStore server whose ``capabilities()`` say ``namespace_management:
        True`` answers it. Others, the open-source release and ferricstore2 among them,
        raise :class:`FerricStoreError`.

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

        Only a FerricStore server whose ``capabilities()`` say ``namespace_management:
        True`` answers it. Others, the open-source release and ferricstore2 among them,
        raise :class:`FerricStoreError`.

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

        Only a FerricStore server whose ``capabilities()`` say ``namespace_management:
        True`` answers it. Others, the open-source release and ferricstore2 among them,
        raise :class:`FerricStoreError`.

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

        Only a FerricStore server whose ``capabilities()`` say ``quota_management: True`` answers
        it. Others, the open-source release and ferricstore2 among them, raise
        :class:`FerricStoreError`.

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

        Only a FerricStore server whose ``capabilities()`` say ``quota_management: True`` answers
        it. Others, the open-source release and ferricstore2 among them, raise
        :class:`FerricStoreError`.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.
        The open-source release answers too, but counts nothing: every number is ``None``.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.
        The open-source release answers too, but counts nothing: every number is ``None``.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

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

        Needs the FerricStore (Elixir) server; ferricstore2 refuses it.

        Args:
            name: The function's name.
            scope: Leave it out: FerricStore 0.12.26 refuses a call that has it.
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
