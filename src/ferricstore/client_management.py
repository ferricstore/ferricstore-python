"""Policies, worker counts, server state and users."""

from __future__ import annotations

import builtins
import warnings
from collections.abc import Mapping, Sequence
from typing import Any, cast

from ferricstore.client_helpers import (
    _append,
    _command_with_request_context,
    _invocation_create_args,
    _invocation_definition_put_args,
    _management_pair_args,
    _management_rule_args,
    _named_compute_timeout,
    _normalize_admin_response,
    _ok_response,
    _parse_acl_user,
    _parse_hotness,
    _parse_kv_response,
    _validate_ownership_token,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.metrics_response import metrics_text_response, parse_metrics_response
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
from ferricstore.types import FetchOrComputeResult, KeyInfo, RateLimitResult


class _ClientManagementMixin(_ClientMixinBase):
    def cas(self, key: str, expected: Any, value: Any, *, ex: int | None = None) -> bool:
        """Replace a value only when it still is what you read.

        For changes that depend on the old value, when several programs may change the
        same key: read it, work out the new value, and write it with ``cas``. When the
        answer is ``False`` someone else was faster; read again and retry.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The key to change.
            expected: The value you read. Compared after the client's codec.
            value: The new value.
            ex: Let the key expire after this many seconds. When left out, a time to
                live the key already has stays.

        Returns:
            ``True`` when the value was replaced. ``False`` when it differs, or there is
            no such key.

        Example:
            Take one item out of stock without selling the same one twice:

            >>> client.set("stock:42", "5")
            b'OK'
            >>> client.cas("stock:42", expected="5", value="4")
            True
            >>> client.cas("stock:42", expected="5", value="3")
            False
        """
        args: builtins.list[Any] = [
            "CAS",
            key,
            self.codec.encode(expected),
            self.codec.encode(value),
        ]
        _append(args, "EX", ex)
        return bool(self.executor.execute_command(*args))

    def lock(self, key: str, owner: str, ttl_ms: int) -> bool:
        """Take a lock, so that only one program does something at a time.

        The lock ends by itself after ``ttl_ms``, so a program that crashes does not hold
        it for ever. For work that must not be lost or done twice, a Flow is the better
        choice: it keeps the work as well as the right to do it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The name of the lock.
            owner: Who takes it. Use a text no one else uses, such as a new UUID: anyone
                who gives the same owner may release or extend the lock.
            ttl_ms: How long to hold it, in milliseconds. Extend it with
                ``extend_lock`` when the work takes longer.

        Returns:
            ``True``. A lock you already hold is taken again with the new time.

        Raises:
            LockHeldError: Someone else has it. Try again later, or skip the work.

        Example:
            Let one server of many send the daily report:

            >>> client.lock("daily-report", owner="web-1", ttl_ms=60_000)
            True
            >>> client.lock("daily-report", owner="web-2", ttl_ms=60_000)
            Traceback (most recent call last):
                ...
            LockHeldError: ...
            >>> client.unlock("daily-report", owner="web-1")
            1
        """
        return _ok_response(self.executor.execute_command("LOCK", key, owner, ttl_ms))

    def unlock(self, key: str, owner: str) -> int:
        """Release a lock you hold, so the next program does not wait for it to end.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The name of the lock.
            owner: The owner you gave to ``lock``.

        Returns:
            ``1``. Also when the lock had already ended, so this does not tell you
            whether you held it all the time.

        Raises:
            LockNotOwnedError: Someone else holds it now. Your lock ended before the work
                did: take a longer ``ttl_ms`` or call ``extend_lock``.

        Example:
            >>> client.lock("invoice-run", owner="billing-1", ttl_ms=30_000)
            True
            >>> client.unlock("invoice-run", owner="billing-1")
            1
        """
        return int(self.executor.execute_command("UNLOCK", key, owner))

    def extend_lock(self, key: str, owner: str, ttl_ms: int) -> int:
        """Hold a lock longer, while the work it protects is still running.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The name of the lock.
            owner: The owner you gave to ``lock``.
            ttl_ms: The new time to hold it, in milliseconds, counted from now.

        Returns:
            ``1``.

        Raises:
            LockNotOwnedError: You do not hold the lock any more. Stop the work: someone
                else may have started it.

        Example:
            >>> client.lock("invoice-run", owner="billing-1", ttl_ms=30_000)
            True
            >>> client.extend_lock("invoice-run", owner="billing-1", ttl_ms=60_000)
            1
        """
        return int(self.executor.execute_command("EXTEND", key, owner, ttl_ms))

    def ratelimit_add(
        self,
        key: str,
        *,
        window_ms: int,
        max: int,
        count: int = 1,
    ) -> RateLimitResult:
        """Count an action and say whether it is still within the limit.

        Uses a sliding window: at most ``max`` in any ``window_ms``. A refused action is
        not counted. To limit how many Flows do something in a time, use a budget
        (``budget_reserve``) instead.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: What to count, such as ``"login:203.0.113.7"``.
            window_ms: The length of the window, in milliseconds.
            max: How many are allowed in one window.
            count: How many this action is worth.

        Returns:
            A :class:`RateLimitResult`. Read ``allowed``; when it is ``False`` wait
            ``reset_ms`` before trying again.

        Example:
            Slow down someone who guesses passwords:

            >>> for attempt in range(3):
            ...     answer = client.ratelimit_add("login:ann", window_ms=60_000, max=2)
            ...     print(answer.status, answer.remaining)
            allowed 1
            allowed 0
            denied 0
        """
        return RateLimitResult.from_resp(
            self.executor.execute_command("RATELIMIT.ADD", key, window_ms, max, count)
        )

    def key_info(self, key: str) -> KeyInfo:
        """Look at one key: its type, its size, how long it lives, and where its value is.

        For finding out why something is slow or uses much memory.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The key to look at.

        Returns:
            A :class:`KeyInfo`. Its ``type`` is ``"none"`` when there is no such key.

        Example:
            >>> client.set("report:2026", "x" * 5000)
            b'OK'
            >>> info = client.key_info("report:2026")
            >>> info.type, info.value_size
            ('string', 5000)
        """
        return KeyInfo.from_resp(self.executor.execute_command("FERRICSTORE.KEY_INFO", key))

    def fetch_or_compute(
        self,
        key: str,
        *,
        ttl_ms: int,
        hint: str | None = None,
    ) -> FetchOrComputeResult:
        """Read a cached value, or be told that it is your turn to make it.

        For values that are slow to make and asked for by many at once. When the value is
        missing, one caller gets the job of making it. The others wait for that caller's
        answer, so the database behind the cache gets one query and not a thousand.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The cache key.
            ttl_ms: How long you may take to make the value, in milliseconds. After that
                the next caller gets the job.
            hint: A short text for whoever makes the value. It comes back in the result.

        Returns:
            A :class:`FetchOrComputeResult`. With ``hit`` the value is in ``value``. With
            ``should_compute`` make it, and hand it in with ``fetch_or_compute_result``, or
            with ``fetch_or_compute_error`` when that fails.

        Raises:
            FerricStoreError: The caller that had the job reported an error, or did not
                answer in time.

        Example:
            >>> found = client.fetch_or_compute("weather:oslo", ttl_ms=5_000)
            >>> found.should_compute
            True
            >>> client.fetch_or_compute_result(
            ...     "weather:oslo", found.ownership_token, "sunny", ttl_ms=60_000
            ... )
            True
            >>> client.fetch_or_compute("weather:oslo", ttl_ms=5_000).value
            b'sunny'
        """
        args: builtins.list[Any] = ["FETCH_OR_COMPUTE", key, ttl_ms]
        if hint is not None:
            args.append(hint)
        with _named_compute_timeout():
            response = self.executor.execute_command(*args)
        return FetchOrComputeResult.from_resp(response, decode=self.codec.decode)

    def fetch_or_compute_result(
        self,
        key: str,
        ownership_token: bytes,
        value: Any,
        *,
        ttl_ms: int,
    ) -> bool:
        """Hand in the value ``fetch_or_compute`` asked you to make.

        Stores it and gives it to every caller that is waiting for it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The cache key.
            ownership_token: The token from the :class:`FetchOrComputeResult`.
            value: The value, run through the client's codec.
            ttl_ms: How long to keep it, in milliseconds.

        Returns:
            ``True``.

        Raises:
            FerricStoreError: The job is not yours any more, because it took longer than
                the ``ttl_ms`` of ``fetch_or_compute``. Nothing is stored; the value you
                made is still good to use yourself.

        Example:
            >>> found = client.fetch_or_compute("menu:today", ttl_ms=5_000)
            >>> client.fetch_or_compute_result(
            ...     "menu:today", found.ownership_token, "soup", ttl_ms=3_600_000
            ... )
            True
        """
        _validate_ownership_token(ownership_token)
        response = self.executor.execute_command(
            "FETCH_OR_COMPUTE_RESULT",
            key,
            ownership_token,
            self.codec.encode(value),
            ttl_ms,
        )
        return _ok_response(response)

    def fetch_or_compute_error(self, key: str, ownership_token: bytes, message: str) -> bool:
        """Say that you could not make the value ``fetch_or_compute`` asked you for.

        The callers that are waiting get the error at once, and the next call gets the
        job again. Without this they wait until your time is over.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The cache key.
            ownership_token: The token from the :class:`FetchOrComputeResult`.
            message: What went wrong. The waiting callers see it.

        Returns:
            ``True``.

        Example:
            >>> found = client.fetch_or_compute("weather:oslo", ttl_ms=5_000)
            >>> client.fetch_or_compute_error(
            ...     "weather:oslo", found.ownership_token, "weather service is down"
            ... )
            True
        """
        _validate_ownership_token(ownership_token)
        return _ok_response(
            self.executor.execute_command(
                "FETCH_OR_COMPUTE_ERROR",
                key,
                ownership_token,
                message,
            )
        )

    def cluster_health(self) -> Any:
        """Read whether every shard of the server works.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            One entry per shard (``"shard_0"``, ...) with ``role``, ``status``, ``keys``
            and ``memory_bytes``.

        Example:
            A health check for monitoring:

            >>> health = client.cluster_health()
            >>> all(shard["status"] == "ok" for shard in health.values())
            True
        """
        return _parse_kv_response(self.executor.execute_command("CLUSTER.HEALTH"))

    def cluster_stats(self) -> Any:
        """Read how many keys each shard holds and how much memory they take.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``keys`` and ``memory_bytes`` for each shard, and ``total_keys`` and
            ``total_memory_bytes`` for the server.

        Example:
            >>> client.set("order:1", "paid")
            b'OK'
            >>> stats = client.cluster_stats()
            >>> stats["total_keys"] >= 1
            True
        """
        return _parse_kv_response(self.executor.execute_command("CLUSTER.STATS"))

    def cluster_keyslot(self, key: str) -> int:
        """Work out which of the 1,024 slots a key belongs to.

        Keys in one slot can be used together in one command or transaction. Give keys
        the same text in braces to put them in one slot.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The key.

        Returns:
            The slot, 0 to 1,023.

        Example:
            >>> cart = client.cluster_keyslot("{user-7}:cart")
            >>> cart == client.cluster_keyslot("{user-7}:orders")
            True
        """
        return int(self.executor.execute_command("CLUSTER.KEYSLOT", key))

    def cluster_slots(self) -> Any:
        """Read which shard holds which slots.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            A list of ``[first slot, last slot, shard]``.

        Example:
            On a server with two shards::

                client.cluster_slots()
                # [[0, 511, 0], [512, 1023, 1]]
        """
        return self.executor.execute_command("CLUSTER.SLOTS")

    def cluster_status(self) -> Any:
        """Read the state of the cluster: its nodes, and who leads each shard.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            A dict with ``mode``, ``role`` and ``node`` of the server that answered,
            ``sync_status``, ``connected_nodes``, and for each shard its ``leader`` and
            ``members``.

        Example:
            >>> status = client.cluster_status()
            >>> status["mode"], status["role"]
            ('standalone', 'voter')
        """
        return _parse_kv_response(self.executor.execute_command("CLUSTER.STATUS"))

    def cluster_role(self) -> Any:
        """Read what the server that answers does in its cluster.

        Returns:
            ``b"voter"``: it takes part in every decision and can lead. ``b"replica"``: it
            copies everything and answers reads. A server on its own is a voter.

        Example:
            >>> client.cluster_role()
            b'voter'
        """
        return self.executor.execute_command("CLUSTER.ROLE")

    def cluster_features(self) -> Any:
        """Read which feature level the cluster uses, and which it could use.

        After an upgrade the servers stay on the old level, so that you can still go back.
        ``cluster_features_raise`` ends that.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``supported`` (the highest level this release knows), ``active`` (the level in
            use) and the level of each shard.

        Example:
            >>> levels = client.cluster_features()
            >>> levels["supported"] >= levels["active"]
            True
        """
        return _parse_kv_response(self.executor.execute_command("CLUSTER.FEATURES"))

    def cluster_features_raise(self, level: int) -> Any:
        """Switch the cluster to a newer feature level after an upgrade.

        Do this once every server runs the new release and you do not want to go back: an
        older release cannot read what the new level writes.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            level: The new level, up to ``cluster_features()["supported"]``.

        Returns:
            The levels after the change, as ``cluster_features`` gives them.

        Raises:
            FerricStoreError: A member does not support the level yet. Upgrade it first.

        Example:
            ::

                levels = client.cluster_features()
                client.cluster_features_raise(levels["supported"])
        """
        return _parse_kv_response(self.executor.execute_command("CLUSTER.FEATURES.RAISE", level))

    def cluster_join(self, node: str, *, replace: bool = False) -> bool:
        """Add a server to the cluster.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            node: The new server's node name. The servers must be connected already.
            replace: ``True`` accepts a server that has data already, and deletes that
                data. Without it such a server is refused.

        Returns:
            ``True`` when it was added.

        Raises:
            FerricStoreError: The node name is not known, or adding it failed.

        Example:
            ::

                client.cluster_join("ferricstore@db-3")
        """
        args: builtins.list[Any] = ["CLUSTER.JOIN", node]
        if replace:
            args.append("REPLACE")
        return _ok_response(self.executor.execute_command(*args))

    def cluster_leave(self) -> bool:
        """Take the server that answers out of its cluster, before you switch it off.

        Connect to that server directly: the command acts on whichever server gets it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``True`` when it left.

        Example:
            ::

                from ferricstore import FlowClient

                leaving = FlowClient.from_url("ferric://db-3:6388")
                try:
                    leaving.cluster_leave()
                finally:
                    leaving.close()
        """
        return _ok_response(self.executor.execute_command("CLUSTER.LEAVE"))

    def cluster_failover(self, shard_index: int, target_node: str) -> bool:
        """Move the lead of one shard to another server.

        For moving work away from a server before you restart it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            shard_index: The shard, from 0.
            target_node: The node name of the member that should lead.

        Returns:
            ``True`` when the lead moved.

        Raises:
            FerricStoreError: The node is not known or cannot lead.

        Example:
            ::

                client.cluster_failover(0, "ferricstore@db-2")
        """
        return _ok_response(
            self.executor.execute_command("CLUSTER.FAILOVER", shard_index, target_node)
        )

    def cluster_promote(self, node: str) -> bool:
        """Make a replica a voter, so that it takes part in decisions and can lead.

        The server must run as a cluster.

        Args:
            node: The member's name.

        Returns:
            ``True`` when it is a voter for every shard.

        Raises:
            FerricStoreError: The server is not in a cluster, or the change failed for
                some shards. Call it again when it did.

        Example:
            ::

                client.cluster_promote("ferricstore@db-3")
        """
        return _ok_response(self.executor.execute_command("CLUSTER.PROMOTE", node))

    def cluster_demote(self, node: str) -> bool:
        """Make a voter a replica: it keeps a copy and answers reads, but does not vote.

        The server must run as a cluster.

        Args:
            node: The member's name.

        Returns:
            ``True`` when it is a replica for every shard.

        Raises:
            FerricStoreError: The server is not in a cluster, or the change was refused.

        Example:
            ::

                client.cluster_demote("ferricstore@db-3")
        """
        return _ok_response(self.executor.execute_command("CLUSTER.DEMOTE", node))

    def ferricstore_config(self, *args: Any) -> Any:
        """Read or change how long the server collects writes before it saves them.

        A write waits up to ``window_ms`` for others, and all of them are saved together. A
        longer window means fewer disk writes and slower answers. It is set for each
        prefix, the part of the key before the first ``:``.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: ``"GET"`` and maybe a prefix; ``"SET"``, a prefix, ``"window_ms"`` and a
                number; or ``"RESET"`` and a prefix.

        Returns:
            For ``GET`` a flat list of names and values, else ``b"OK"``.

        Example:
            Counters may wait 5 ms, so that many are saved at once:

            >>> client.ferricstore_config("SET", "counter", "window_ms", 5)
            b'OK'
            >>> client.ferricstore_config("GET", "counter")[:4]
            [b'prefix', b'counter', b'window_ms', b'5']
            >>> client.ferricstore_config("RESET", "counter")
            b'OK'
        """
        return self.executor.execute_command("FERRICSTORE.CONFIG", *args)

    def ferricstore_hotness(self, *args: Any) -> Any:
        """Read how many reads came from memory and how many went to disk.

        A low ``hot_read_pct`` means the values in use do not fit in the server's memory,
        or are larger than it keeps there (64 KB by default).

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: ``"TOP"`` and a number, for how many prefixes to count.

        Returns:
            A dict with ``hot_reads``, ``cold_reads``, ``hot_read_pct``,
            ``cold_reads_per_second`` and ``top_n``, as texts in bytes, and ``prefixes``: a
            list with a dict for each prefix, with ``prefix``, ``hot``, ``cold`` and
            ``cold_pct``. A prefix is the part of a key before its first ``:``.

        Example:
            >>> reads = client.ferricstore_hotness()
            >>> float(reads["hot_read_pct"]) >= 0
            True
        """
        return _parse_hotness(self.executor.execute_command("FERRICSTORE.HOTNESS", *args))

    def ferricstore_metrics(self, *args: Any) -> Any:
        """Read the server's counters as numbers, to use in a program.

        ``ferricstore_metrics_text`` gives the same in Prometheus's format.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: Not used: the server takes none.

        Returns:
            A dict of metric names and values.

        Example:
            >>> metrics = client.ferricstore_metrics()
            >>> metrics["ferricstore_connected_clients"] >= 1
            True
        """
        return parse_metrics_response(self.executor.execute_command("FERRICSTORE.METRICS", *args))

    def ferricstore_metrics_text(self, *args: Any) -> str:
        """Read the server's counters as Prometheus text, to pass on to your monitoring.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: Not used: the server takes none.

        Returns:
            The text a Prometheus server reads.

        Example:
            >>> text = client.ferricstore_metrics_text()
            >>> text.splitlines()[1]
            '# TYPE ferricstore_connected_clients gauge'
        """
        return metrics_text_response(self.executor.execute_command("FERRICSTORE.METRICS", *args))

    def ferricstore_blobgc(self, *args: Any) -> Any:
        """Remove the files of large values that nothing uses any more, now.

        The server does this by itself from time to time. Call it when the disk is nearly
        full and you have just deleted many large values.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: Not used: the server takes none.

        Returns:
            A flat list of names and counts, such as ``b"deleted_files"`` and
            ``b"deleted_bytes"``.

        Example:
            >>> answer = client.ferricstore_blobgc()
            >>> dict(zip(answer[::2], answer[1::2]))[b"deleted_files"]
            0
        """
        return self.executor.execute_command("FERRICSTORE.BLOBGC", *args)

    def capabilities(self) -> dict[str, Any]:
        """Ask the server what it can do, before you use something not every server has.

        Returns:
            A dict of names and booleans, such as ``namespace_management``. A name that
            is missing means the server does not have it.

        Example:
            >>> abilities = client.capabilities()
            >>> abilities.get("quota_management", False)
            False
        """
        return cast(
            dict[str, Any],
            _normalize_admin_response(self.executor.execute_command("FERRICSTORE.CAPABILITIES")),
        )

    def acl_set_user(self, username: str, rules: Sequence[Any] | Any) -> Any:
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

            >>> client.acl_set_user(
            ...     "mailer",
            ...     ["on", ">a-long-secret", "~mail*", "+FLOW.CLAIM_DUE", "+FLOW.COMPLETE"],
            ... )
            'OK'
            >>> client.acl_del_user("mailer")
            1
        """
        return _normalize_admin_response(
            self.executor.execute_command("ACL", "SETUSER", username, *_management_rule_args(rules))
        )

    def acl_del_user(self, username: str) -> Any:
        """Remove a user. Connections it has open lose their rights.

        Args:
            username: The user's name.

        Returns:
            ``1``. ``0`` for a user that is not there.

        Raises:
            FerricStoreError: It is the user ``default``, which cannot be removed.

        Example:
            >>> client.acl_set_user("temp", ["on", ">a-long-secret"])
            'OK'
            >>> client.acl_del_user("temp")
            1
        """
        return _normalize_admin_response(self.executor.execute_command("ACL", "DELUSER", username))

    def acl_get_user(self, username: str) -> Any:
        """Read what one user may do. Passwords come back as hashes.

        Args:
            username: The user's name.

        Returns:
            A dict with ``enabled``, ``passwords``, ``keys`` and what else the server says:
            ``rules``. ``None`` for a user that is not there.

        Example:
            >>> user = client.acl_get_user("default")
            >>> user["enabled"]
            True
            >>> client.acl_get_user("nobody") is None
            True
        """
        return _parse_acl_user(self.executor.execute_command("ACL", "GETUSER", username))

    def acl_list_users(self) -> Any:
        """Read all users and their rules, one text per user.

        Returns:
            A list of texts that start with ``user`` and the name.

        Example:
            >>> [line.split()[1] for line in client.acl_list_users()]
            ['default']
        """
        return _normalize_admin_response(self.executor.execute_command("ACL", "LIST"))

    def acl_save(self) -> Any:
        """Write the users to a file on the server, to copy them to another one.

        ferricstore2 keeps users without this.

        Returns:
            ``"OK"``.

        Example:
            >>> client.acl_save()
            'OK'
        """
        return _normalize_admin_response(self.executor.execute_command("ACL", "SAVE"))

    def issue_temporary_login(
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
            >>> login = client.issue_temporary_login(
            ...     ttl_seconds=60,
            ...     max_seconds=300,
            ...     name="mailer",
            ...     types=("mail",),
            ...     rules=("~acme:*", "+@worker"),
            ... )
            >>> login.username.startswith("mailer.") and login.can_self_renew
            True
            >>> client.revoke_temporary_logins(login.username)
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
            response = self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return TemporaryLogin.from_resp(response)

    def renew_temporary_login(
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
            >>> login = client.issue_temporary_login(
            ...     ttl_seconds=30, max_seconds=120, rules=("~acme:*", "+@worker")
            ... )
            >>> renewal = client.renew_temporary_login(login.username, ttl_seconds=60)
            >>> renewal.expires_at_ms >= login.expires_at_ms
            True
            >>> client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_renew_temporary_login_args(username, ttl_seconds=ttl_seconds)
        try:
            response = self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return TemporaryLoginRenewal.from_resp(response)

    def revoke_temporary_logins(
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
            >>> login = client.issue_temporary_login(
            ...     ttl_seconds=60, rules=("~acme:*", "+@worker")
            ... )
            >>> client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_revoke_temporary_logins_args(
            usernames, all_logins=all_logins, issued_by=issued_by
        )
        try:
            response = self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return int(response)

    def list_temporary_logins(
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
            >>> login = client.issue_temporary_login(
            ...     ttl_seconds=60, rules=("~acme:*", "+@worker")
            ... )
            >>> any(item.username == login.username for item in client.list_temporary_logins())
            True
            >>> client.revoke_temporary_logins(login.username)
            1
        """
        args = _build_list_temporary_logins_args(all_logins=all_logins, issued_by=issued_by)
        try:
            response = self.executor.execute_command(*args)
        except Exception as exc:
            translated = _translate_temporary_login_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return IssuedTemporaryLogin.list_from_resp(response)

    def ensure_namespace(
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

                if (client.capabilities()).get("namespace_management"):
                    client.ensure_namespace("tenant:acme:", owner="billing")
        """
        return _normalize_admin_response(
            self.executor.execute_command(
                "FERRICSTORE.NAMESPACE",
                "ENSURE",
                prefix,
                *_management_pair_args(attrs, kwargs),
            )
        )

    def get_namespace(self, prefix: str) -> Any:
        """Read one namespace and the facts kept with it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The prefix you registered.

        Returns:
            What the server knows about it.

        Example:
            ::

                client.get_namespace("tenant:acme:")
        """
        return _normalize_admin_response(
            self.executor.execute_command("FERRICSTORE.NAMESPACE", "GET", prefix)
        )

    def list_namespaces(self) -> Any:
        """Read every registered namespace.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            The server's list.

        Example:
            ::

                for namespace in client.list_namespaces():
                    print(namespace)
        """
        return _normalize_admin_response(
            self.executor.execute_command("FERRICSTORE.NAMESPACE", "LIST")
        )

    def delete_namespace(self, prefix: str) -> Any:
        """Remove the registration of a namespace.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The prefix you registered.

        Returns:
            What the server answers.

        Example:
            ::

                client.delete_namespace("tenant:acme:")
        """
        return _normalize_admin_response(
            self.executor.execute_command("FERRICSTORE.NAMESPACE", "DELETE", prefix)
        )

    def set_quota(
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

                client.set_quota("tenant:acme:", keys=100_000, bytes=1_000_000_000)
        """
        return _normalize_admin_response(
            self.executor.execute_command(
                "FERRICSTORE.QUOTA",
                "SET",
                namespace,
                *_management_pair_args(quota_spec, kwargs),
            )
        )

    def get_quota(self, namespace: str) -> Any:
        """Read the limits of one namespace.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            namespace: The namespace's prefix.

        Returns:
            The limits.

        Example:
            ::

                client.get_quota("tenant:acme:")
        """
        return _normalize_admin_response(
            self.executor.execute_command("FERRICSTORE.QUOTA", "GET", namespace)
        )

    def quota_usage(self, namespace: str) -> Any:
        """Read how much of its limits one namespace uses.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            namespace: The namespace's prefix.

        Returns:
            A dict with ``scope`` and ``usage``: ``keys``, ``bytes``, ``flow_count`` and
            ``ops_per_sec``.

        Example:
            >>> used = client.quota_usage("tenant:acme:")
            >>> sorted(used["usage"])
            ['bytes', 'flow_count', 'keys', 'ops_per_sec']
        """
        return _normalize_admin_response(
            self.executor.execute_command("FERRICSTORE.QUOTA", "USAGE", namespace)
        )

    def cluster_info(self) -> dict[str, Any]:
        """Read the server's health and abilities in one call, for a status page.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``capabilities`` as ``capabilities()`` gives them, and ``health`` with
            ``status``, ``uptime_seconds``, ``shard_count`` and the ``shards``.

        Example:
            >>> info = client.cluster_info()
            >>> info["health"]["status"]
            'ok'
        """
        return cast(
            dict[str, Any],
            _normalize_admin_response(
                self.executor.execute_command("FERRICSTORE.TELEMETRY", "CLUSTER_INFO")
            ),
        )

    def namespace_usage(self, prefix: str) -> dict[str, Any]:
        """Read how much is stored under one prefix.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            prefix: The namespace's prefix.

        Returns:
            A dict with ``prefix``, ``keys``, ``bytes``, ``flow_count`` and
            ``ops_per_sec``.

        Example:
            >>> client.namespace_usage("tenant:acme:")["prefix"]
            'tenant:acme:'
        """
        return cast(
            dict[str, Any],
            _normalize_admin_response(
                self.executor.execute_command("FERRICSTORE.TELEMETRY", "NAMESPACE_USAGE", prefix)
            ),
        )

    def _telemetry_flow_query(
        self,
        attrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> builtins.list[Any]:
        return cast(
            builtins.list[Any],
            _normalize_admin_response(
                self.executor.execute_command(
                    "FERRICSTORE.TELEMETRY",
                    "FLOW_QUERY",
                    *_management_pair_args(attrs, kwargs),
                )
            ),
        )

    def telemetry_flow_query(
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

                client.query(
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
        return self._telemetry_flow_query(attrs, **kwargs)

    def flow_query(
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

                client.query(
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
        return self._telemetry_flow_query(attrs, **kwargs)

    def flow_history(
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

                client.history("order-42", count=10)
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
                self.executor.execute_command(
                    "FERRICSTORE.TELEMETRY",
                    "FLOW_HISTORY",
                    id,
                    *_management_pair_args(attrs, kwargs),
                )
            ),
        )

    def invocation_definition_put(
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
            >>> client.invocation_definition_put(
            ...     {"name": "resize-image", "flow_type": "image", "initial_state": "queued"}
            ... )
            'OK'
        """
        return _normalize_admin_response(
            self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.DEFINITION.PUT",
                    _invocation_definition_put_args(definition),
                    request_context,
                )
            )
        )

    def invocation_definition_get(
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
            >>> client.invocation_definition_put({"name": "resize-image", "flow_type": "image"})
            'OK'
            >>> client.invocation_definition_get("resize-image")["flow_type"]
            'image'
        """
        return _normalize_admin_response(
            self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.DEFINITION.GET",
                    [name],
                    request_context,
                )
            )
        )

    def invocation_definition_list(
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
            >>> client.invocation_definition_put({"name": "resize-image"})
            'OK'
            >>> [d["name"] for d in client.invocation_definition_list()]
            ['resize-image']
        """
        return _normalize_admin_response(
            self.executor.execute_command(
                *_command_with_request_context(
                    "INVOCATION.DEFINITION.LIST",
                    [],
                    request_context,
                )
            )
        )

    def invocation_create(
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
            >>> client.invocation_definition_put({"name": "resize-image", "flow_type": "image"})
            'OK'
            >>> call = client.invocation_create(
            ...     "resize-image", {"payload": {"file": "cat.png"}}, idempotency_key="upload-7"
            ... )
            >>> call["flow_type"], call["state"]
            ('image', 'queued')
            >>> [job] = client.claim_due("image", worker="w1", partition_key="ANY")
            >>> job.payload
            b'{"file":"cat.png"}'
        """
        return _normalize_admin_response(
            self.executor.execute_command(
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

    def invocation_get(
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
            >>> client.invocation_definition_put({"name": "resize-image", "flow_type": "image"})
            'OK'
            >>> call = client.invocation_create("resize-image", {"payload": {"file": "cat.png"}})
            >>> found = client.invocation_get(call["id"])
            >>> flow = client.get(found["id"], partition_key=found["partition_key"])
            >>> flow.state
            'queued'
        """
        return _normalize_admin_response(
            self.executor.execute_command(
                *_command_with_request_context("INVOCATION.GET", [id], request_context)
            )
        )

    def invocation_partition_list(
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
            >>> client.invocation_definition_put(
            ...     {"name": "resize-image", "partition": {"key": "images"}}
            ... )
            'OK'
            >>> call = client.invocation_create("resize-image", {"payload": "cat.png"})
            >>> client.invocation_partition_list("resize-image")
            ['images']
        """
        args: builtins.list[Any] = [name]
        _append(args, "SCOPE", scope)
        return _normalize_admin_response(
            self.executor.execute_command(
                *_command_with_request_context("INVOCATION.PARTITION.LIST", args, request_context)
            )
        )
