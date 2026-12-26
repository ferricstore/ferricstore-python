"""Key-value, data-structure, pub/sub and transaction commands of ``FlowClient``.

Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
"""

from __future__ import annotations

import builtins
from typing import TYPE_CHECKING, Any

from ferricstore.codecs import Codec
from ferricstore.command_helpers import (
    _expire_args,
    _getex_args,
    _set_args,
    _validate_mset_slots,
    _xread_args,
    _zadd_conditions,
)
from ferricstore.config_validation import validate_bool, validate_positive_int

if TYPE_CHECKING:
    from ferricstore.async_commands import AsyncDataCommandsMixin


class DataCommandsMixin:
    """Key-value and data-structure commands, as methods of ``FlowClient``.

    Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.

    Use these for state that is not a unit of work: caches, counters, sessions,
    leaderboards, feature flags. Use Flows for work that must be finished.

    You do not create this class; every ``FlowClient`` has its methods. Three rules
    hold for all of them:

    - Keys are strings. Values given as ``value`` go through the client's codec
      when they are written: bytes and text with the default ``RawCodec``, any JSON
      value with ``JsonCodec``.
    - Methods with a ``decode`` argument run the codec again when they read. The
      others return what the server sent, which is ``bytes`` for text.
    - A command on a key of another type, such as ``incr`` on a list, raises
      ``FerricStoreError`` with ``WRONGTYPE`` in its message.

    A command without a method of its own can be sent with ``client.command(...)``.

    Example:
        >>> client.kv_set("session:81f2", "user-42", ex=1800)
        b'OK'
        >>> client.kv_get("session:81f2")
        b'user-42'
        >>> client.incr("page-views:/pricing")
        1
    """

    codec: Codec

    def command(self, *args: Any) -> Any:  # pragma: no cover - protocol hook
        """Send one command by name, for anything that has no method of its own.

        ``FlowClient`` implements this; the class here only declares it.

        Args:
            *args: The command name, then its arguments in the server's order. They are
                sent as they are, without the client's codec.

        Returns:
            The server's answer, not decoded.

        Example:
            >>> client.command("SET", "greeting", "hello")
            b'OK'
            >>> client.command("TOUCH", "greeting", "no-such-key")
            1
        """
        raise NotImplementedError

    def ping(self, message: Any | None = None) -> Any:
        """Ask the server for a sign of life, for a health check or a first connection test.

        Args:
            message: Text to get back instead of ``PONG``.

        Returns:
            ``b'PONG'``, or the message.

        Example:
            >>> client.ping()
            b'PONG'
            >>> client.ping("still there?")
            b'still there?'
        """
        return self.command("PING", message) if message is not None else self.command("PING")

    def echo(self, message: Any) -> Any:
        r"""Get a message back unchanged, to check that bytes survive the whole way.

        Use ``ping`` for a health check; it needs no argument.

        Example:
            >>> client.echo("caf\u00e9".encode())
            b'caf\xc3\xa9'
        """
        return self.command("ECHO", message)

    def set(self, key: str, value: Any, **kwargs: Any) -> Any:
        """Store a value under a key, replacing what is there. The same as ``kv_set``.

        Args:
            key: The key to write.
            value: The value, encoded by the client's codec.
            **kwargs: ``ex``, ``px``, ``exat``, ``pxat``, ``nx``, ``xx``, ``get``,
                ``keepttl`` and ``encode``. ``kv_set`` explains each of them.

        Returns:
            Something true when the value was written, something false when ``nx`` or
            ``xx`` stopped it.

        Example:
            >>> client.set("feature:new-checkout", "on")
            b'OK'
        """
        return self.command(*_set_args(self.codec, key, value, **kwargs))

    def delete(self, *keys: str) -> int:
        """Delete keys of any type. The same as ``kv_delete``.

        Args:
            *keys: The keys to delete. A key that does not exist is not an error.

        Returns:
            How many of them existed.

        Example:
            >>> client.kv_set("cart:42", "3 items")
            b'OK'
            >>> client.delete("cart:42", "cart:43")
            1
        """
        return int(self.command("DEL", *keys))

    def kv_get(self, key: str, *, decode: bool = True) -> Any:
        """Read the value stored under a key.

        It has the prefix ``kv_`` because ``client.get`` reads a Flow. To read many keys
        at once use ``mget``; to read and delete in one step use ``getdel``.

        Args:
            key: The key to read.
            decode: Run the client's codec on the value. Pass ``False`` for the stored
                bytes, for example when the value was not written by this codec.

        Returns:
            The value, or ``None`` when the key does not exist or has expired. With
            ``JsonCodec`` a stored JSON ``null`` also reads as ``None``.

        Example:
            >>> client.kv_set("order:1001:status", "paid")
            b'OK'
            >>> client.kv_get("order:1001:status")
            b'paid'
            >>> print(client.kv_get("order:9999:status"))
            None
        """
        value = self.command("GET", key)
        return self.codec.decode(value) if decode else value

    def kv_set(self, key: str, value: Any, **kwargs: Any) -> Any:
        """Store a value under a key, with an optional expiry or condition.

        A plain write replaces the old value and removes the expiry the key had.

        Args:
            key: The key to write.
            value: The value, encoded by the client's codec.
            **kwargs: Options, all left out by default:

                - ``ex`` / ``px``: expire after this many seconds / milliseconds.
                - ``exat`` / ``pxat``: expire at this Unix time in seconds /
                  milliseconds. Give at most one of the four.
                - ``nx=True``: write only when the key does not exist, so the first
                  writer wins.
                - ``xx=True``: write only when the key exists.
                - ``get=True``: return the old value, not decoded, instead of ``OK``.
                - ``keepttl=True``: keep the expiry the key already has.
                - ``encode=False``: send the value as it is, without the codec.

        Returns:
            Something true when the value was written, something false when ``nx`` or
            ``xx`` stopped it. Test it with ``if``; the exact value differs: ``b'OK'``
            or ``None`` in general, ``True`` or ``False`` with ``nx``. With ``get=True``,
            the old value or ``None``, which does not tell whether it was written.

        Raises:
            ValueError: Options that exclude each other were given together, such as
                ``ex`` with ``keepttl``, or ``nx`` with ``xx``.

        Example:
            Handle a webhook once, even when the sender delivers it twice:

            >>> bool(client.kv_set("webhook:evt-77", "seen", nx=True, ex=86_400))
            True
            >>> bool(client.kv_set("webhook:evt-77", "seen", nx=True, ex=86_400))
            False
        """
        return self.command(*_set_args(self.codec, key, value, **kwargs))

    def kv_delete(self, *keys: str) -> int:
        """Delete keys of any type: values, hashes, lists, sets and the others.

        Args:
            *keys: The keys to delete. A key that does not exist is not an error.

        Returns:
            How many of them existed.

        Example:
            Drop a cached page after the product changed:

            >>> client.kv_set("cache:product:7", "<html>")
            b'OK'
            >>> client.kv_delete("cache:product:7")
            1
            >>> client.kv_delete("cache:product:7")
            0
        """
        return int(self.command("DEL", *keys))

    def exists(self, *keys: str) -> int:
        """Count how many of the given keys exist, without reading their values.

        Args:
            *keys: The keys to look for. A key given twice is counted twice.

        Returns:
            The count: for one key, ``1`` or ``0``.

        Example:
            >>> client.kv_set("invoice:2026-12", "pdf bytes")
            b'OK'
            >>> client.exists("invoice:2026-12", "invoice:2027-01")
            1
        """
        return int(self.command("EXISTS", *keys))

    def mget(self, *keys: str, decode: bool = True) -> builtins.list[Any]:
        """Read many keys in one request, which is much faster than one ``kv_get`` each.

        The same as ``kv_mget``.

        Args:
            *keys: The keys to read. They may live on different shards.
            decode: Run the client's codec on each value.

        Returns:
            One item per key, in the order asked, with ``None`` for a missing key.

        Example:
            >>> client.kv_set("price:apple", "3")
            b'OK'
            >>> client.kv_set("price:pear", "4")
            b'OK'
            >>> client.mget("price:apple", "price:kiwi", "price:pear")
            [b'3', None, b'4']
        """
        values = list(self.command("MGET", *keys))
        return [self.codec.decode(value) if decode else value for value in values]

    def mset(self, mapping: dict[str, Any], *, encode: bool = True) -> Any:
        """Store several keys in one atomic step: readers see all new values or none.

        The same as ``kv_mset``. All keys must belong to one hash slot. Give them a
        common part in braces, such as ``{user:42}``, and only that part decides the
        slot. For unrelated keys use a ``pipeline``, which is fast but not atomic.

        Args:
            mapping: Keys and their values.
            encode: Run the client's codec on each value.

        Raises:
            InvalidCommandError: The keys belong to different slots. Nothing was
                written.

        Example:
            >>> client.mset({"{user:42}:name": "Ada", "{user:42}:plan": "pro"})
            b'OK'
            >>> client.mget("{user:42}:name", "{user:42}:plan")
            [b'Ada', b'pro']
        """
        _validate_mset_slots(list(mapping))
        args: builtins.list[Any] = ["MSET"]
        for key, value in mapping.items():
            args.extend([key, self.codec.encode(value) if encode else value])
        return self.command(*args)

    def kv_mget(self, *keys: str, decode: bool = True) -> builtins.list[Any]:
        """Read many keys in one request. The same as ``mget``.

        Args:
            *keys: The keys to read. They may live on different shards.
            decode: Run the client's codec on each value.

        Returns:
            One item per key, in the order asked, with ``None`` for a missing key.

        Example:
            >>> client.kv_set("stock:sku-1", "12")
            b'OK'
            >>> client.kv_mget("stock:sku-1", "stock:sku-2")
            [b'12', None]
        """
        values = list(self.command("MGET", *keys))
        return [self.codec.decode(value) if decode else value for value in values]

    def kv_mset(self, mapping: dict[str, Any], *, encode: bool = True) -> Any:
        """Store several keys in one atomic step. The same as ``mset``.

        Args:
            mapping: Keys and their values. All keys must belong to one hash slot, so
                give them a common part in braces.
            encode: Run the client's codec on each value.

        Raises:
            InvalidCommandError: The keys belong to different slots. Nothing was
                written.

        Example:
            >>> client.kv_mset({"{order:7}:status": "paid", "{order:7}:total": "49.90"})
            b'OK'
        """
        _validate_mset_slots(list(mapping))
        args: builtins.list[Any] = ["MSET"]
        for key, value in mapping.items():
            args.extend([key, self.codec.encode(value) if encode else value])
        return self.command(*args)

    def incr(self, key: str) -> int:
        """Add one to a counter in one atomic step, so concurrent callers never lose a count.

        A key that does not exist starts at 0. The value is stored as text, so
        ``kv_get`` returns it as ``b'1'``. For other steps use ``incrby``.

        Returns:
            The new value.

        Raises:
            FerricStoreError: The stored value is not a whole number.

        Example:
            >>> client.incr("downloads:report.pdf")
            1
            >>> client.incr("downloads:report.pdf")
            2
        """
        return int(self.command("INCR", key))

    def decr(self, key: str) -> int:
        """Subtract one from a counter in one atomic step.

        A key that does not exist starts at 0, so the first call gives -1: the counter
        does not stop at zero.

        Returns:
            The new value.

        Example:
            Count free seats down as people book:

            >>> client.kv_set("seats:show-12", "2")
            b'OK'
            >>> client.decr("seats:show-12")
            1
        """
        return int(self.command("DECR", key))

    def incrby(self, key: str, amount: int) -> int:
        """Add any whole number to a counter in one atomic step.

        Args:
            key: The counter. It starts at 0 when it does not exist.
            amount: How much to add. A negative number subtracts.

        Returns:
            The new value.

        Example:
            >>> client.incrby("bytes-sent:customer-7", 4096)
            4096
            >>> client.incrby("bytes-sent:customer-7", 1024)
            5120
        """
        return int(self.command("INCRBY", key, amount))

    def decrby(self, key: str, amount: int) -> int:
        """Subtract any whole number from a counter in one atomic step.

        Args:
            key: The counter. It starts at 0 when it does not exist, and may go below 0.
            amount: How much to subtract.

        Returns:
            The new value.

        Example:
            >>> client.kv_set("stock:sku-9", "10")
            b'OK'
            >>> client.decrby("stock:sku-9", 3)
            7
        """
        return int(self.command("DECRBY", key, amount))

    def incrbyfloat(self, key: str, amount: float) -> Any:
        """Add a decimal number to a counter in one atomic step.

        Decimal numbers are rounded by the computer, so do not keep money this way. Count
        cents with ``incrby`` instead.

        Args:
            key: The counter. It starts at 0 when it does not exist.
            amount: How much to add. Infinity and NaN are refused.

        Returns:
            The new value as text in ``bytes``. Wrap it in ``float(...)`` to compute
            with it.

        Example:
            >>> client.incrbyfloat("cpu-hours:job-3", 1.5)
            b'1.5'
            >>> client.incrbyfloat("cpu-hours:job-3", 0.25)
            b'1.75'
        """
        return self.command("INCRBYFLOAT", key, amount)

    def append(self, key: str, value: Any, *, encode: bool = True) -> int:
        r"""Add bytes to the end of a value, creating the key when it does not exist.

        Good for a short text that grows. For a log that other programs follow use
        ``xadd``; for a list of items use ``rpush``.

        Args:
            key: The key to extend.
            value: What to add.
            encode: Run the client's codec on it. With ``JsonCodec``, two appended
                values are no longer one JSON document.

        Returns:
            The new length in bytes.

        Example:
            >>> client.append("build:88:output", "compiling\n")
            10
            >>> client.append("build:88:output", "done\n")
            15
        """
        return int(self.command("APPEND", key, self.codec.encode(value) if encode else value))

    def strlen(self, key: str) -> int:
        r"""Get the length of a value in bytes without reading it.

        Returns:
            The length, or ``0`` when the key does not exist.

        Example:
            >>> client.kv_set("avatar:42", b"\x89PNG....")
            b'OK'
            >>> client.strlen("avatar:42")
            8
        """
        return int(self.command("STRLEN", key))

    def getdel(self, key: str, *, decode: bool = True) -> Any:
        """Read a value and delete it in one step, so only one caller can get it.

        Args:
            key: The key to take.
            decode: Run the client's codec on the value.

        Returns:
            The value, or ``None`` when the key does not exist.

        Example:
            Use a login code once:

            >>> client.kv_set("login-code:593021", "user-42", ex=300)
            b'OK'
            >>> client.getdel("login-code:593021")
            b'user-42'
            >>> print(client.getdel("login-code:593021"))
            None
        """
        value = self.command("GETDEL", key)
        return self.codec.decode(value) if decode else value

    def getex(self, key: str, *, decode: bool = True, **kwargs: Any) -> Any:
        """Read a value and change its expiry in one step.

        Args:
            key: The key to read.
            decode: Run the client's codec on the value.
            **kwargs: One of ``ex`` (seconds from now), ``px`` (milliseconds from now),
                ``exat`` (Unix time in seconds), ``pxat`` (Unix time in milliseconds) or
                ``persist=True`` (never expire). With none of them the expiry stays.

        Returns:
            The value, or ``None`` when the key does not exist.

        Example:
            Keep a session alive for 30 more minutes each time it is used:

            >>> client.kv_set("session:81f2", "user-42", ex=60)
            b'OK'
            >>> client.getex("session:81f2", ex=1800)
            b'user-42'
            >>> client.ttl("session:81f2") > 1700
            True
        """
        value = self.command(*_getex_args(key, **kwargs))
        return self.codec.decode(value) if decode else value

    def setnx(self, key: str, value: Any, *, encode: bool = True) -> int:
        """Store a value only when the key does not exist yet.

        ``kv_set(key, value, nx=True, ex=...)`` does the same and can set an expiry in
        the same step, which you nearly always want.

        Args:
            key: The key to write.
            value: The value.
            encode: Run the client's codec on the value.

        Returns:
            ``1`` when it was stored, ``0`` when the key already existed.

        Example:
            >>> client.setnx("installation-id", "b7c1")
            1
            >>> client.setnx("installation-id", "ffff")
            0
        """
        return int(self.command("SETNX", key, self.codec.encode(value) if encode else value))

    def setex(self, key: str, seconds: int, value: Any, *, encode: bool = True) -> Any:
        """Store a value that expires after a number of seconds.

        ``kv_set(key, value, ex=seconds)`` does the same.

        Args:
            key: The key to write.
            seconds: How long to keep it. Must be more than 0.
            value: The value.
            encode: Run the client's codec on the value.

        Example:
            >>> client.setex("weather:paris", 600, "12 C, rain")
            b'OK'
        """
        return self.command("SETEX", key, seconds, self.codec.encode(value) if encode else value)

    def psetex(self, key: str, ms: int, value: Any, *, encode: bool = True) -> Any:
        """Store a value that expires after a number of milliseconds.

        ``kv_set(key, value, px=ms)`` does the same.

        Args:
            key: The key to write.
            ms: How long to keep it. Must be more than 0.
            value: The value.
            encode: Run the client's codec on the value.

        Example:
            >>> client.psetex("typing:chat-5:ada", 1500, "1")
            b'OK'
        """
        return self.command("PSETEX", key, ms, self.codec.encode(value) if encode else value)

    def getrange(self, key: str, start: int, end: int) -> Any:
        """Read part of a value, without moving the whole of it over the network.

        Args:
            key: The key to read.
            start: First byte, counted from 0. Negative numbers count from the end.
            end: Last byte, included. ``-1`` is the last one.

        Returns:
            The bytes, not decoded; ``b''`` when the key or the range is empty.

        Example:
            >>> client.kv_set("video:7:head", b"ftypisom-and-more")
            b'OK'
            >>> client.getrange("video:7:head", 0, 3)
            b'ftyp'
        """
        return self.command("GETRANGE", key, start, end)

    def setrange(self, key: str, offset: int, value: Any, *, encode: bool = True) -> int:
        """Overwrite part of a value from a byte position on.

        Args:
            key: The key to change. A missing key is created, filled with zero bytes up
                to ``offset``.
            offset: The first byte to overwrite, counted from 0.
            value: The new bytes. The value grows when they pass its end.
            encode: Run the client's codec on ``value``.

        Returns:
            The length of the whole value after the change.

        Example:
            >>> client.kv_set("status-line", "job: waiting")
            b'OK'
            >>> client.setrange("status-line", 5, "running")
            12
            >>> client.kv_get("status-line")
            b'job: running'
        """
        return int(
            self.command("SETRANGE", key, offset, self.codec.encode(value) if encode else value)
        )

    def msetnx(self, mapping: dict[str, Any], *, encode: bool = True) -> int:
        """Store several keys in one atomic step, only when none of them exists.

        Args:
            mapping: Keys and their values. All keys must belong to one hash slot, so
                give them a common part in braces.
            encode: Run the client's codec on each value.

        Returns:
            ``1`` when all were stored, ``0`` when one existed and nothing was written.

        Raises:
            InvalidCommandError: The keys belong to different slots.

        Example:
            Take two seats together or none:

            >>> client.msetnx({"{show:12}:seat:A1": "ada", "{show:12}:seat:A2": "ada"})
            1
            >>> client.msetnx({"{show:12}:seat:A2": "bob", "{show:12}:seat:A3": "bob"})
            0
        """
        _validate_mset_slots(list(mapping))
        args: builtins.list[Any] = ["MSETNX"]
        for key, value in mapping.items():
            args.extend([key, self.codec.encode(value) if encode else value])
        return int(self.command(*args))

    def expire(self, key: str, seconds: int, **kwargs: Any) -> int:
        """Delete a key of any type after a number of seconds.

        ``kv_set`` without ``keepttl`` removes the expiry again; ``incr``, ``hset`` and
        the other changes keep it.

        Args:
            key: The key to expire.
            seconds: How long from now.
            **kwargs: Conditions, each ``True`` or left out: ``nx`` only when it has no
                expiry, ``xx`` only when it has one, ``gt`` only when the new one is
                later, ``lt`` only when it is earlier.

        Returns:
            ``1`` when the expiry was set, ``0`` when the key does not exist or the
            condition did not hold.

        Example:
            Count requests per minute, and let the counter remove itself:

            >>> client.incr("requests:customer-7:12h05")
            1
            >>> client.expire("requests:customer-7:12h05", 60, nx=True)
            1
            >>> client.expire("no-such-key", 60)
            0
        """
        return int(self.command(*_expire_args("EXPIRE", key, seconds, **kwargs)))

    def pexpire(self, key: str, ms: int, **kwargs: Any) -> int:
        """Delete a key of any type after a number of milliseconds.

        Args:
            key: The key to expire.
            ms: How long from now.
            **kwargs: The conditions ``nx``, ``xx``, ``gt`` and ``lt`` of ``expire``.

        Returns:
            ``1`` when the expiry was set, ``0`` when the key does not exist or the
            condition did not hold.

        Example:
            >>> client.kv_set("debounce:save:doc-3", "1")
            b'OK'
            >>> client.pexpire("debounce:save:doc-3", 250)
            1
        """
        return int(self.command(*_expire_args("PEXPIRE", key, ms, **kwargs)))

    def expireat(self, key: str, unix_seconds: int, **kwargs: Any) -> int:
        """Delete a key of any type at a fixed time, given in Unix seconds.

        Args:
            key: The key to expire.
            unix_seconds: When to delete it. A time in the past deletes it now.
            **kwargs: The conditions ``nx``, ``xx``, ``gt`` and ``lt`` of ``expire``.

        Returns:
            ``1`` when the expiry was set, ``0`` when the key does not exist or the
            condition did not hold.

        Example:
            End an offer at midnight UTC on 1 January 2030:

            >>> client.kv_set("offer:winter", "-20%")
            b'OK'
            >>> client.expireat("offer:winter", 1_893_456_000)
            1
        """
        return int(self.command(*_expire_args("EXPIREAT", key, unix_seconds, **kwargs)))

    def pexpireat(self, key: str, unix_ms: int, **kwargs: Any) -> int:
        """Delete a key of any type at a fixed time, given in Unix milliseconds.

        Args:
            key: The key to expire.
            unix_ms: When to delete it. A time in the past deletes it now.
            **kwargs: The conditions ``nx``, ``xx``, ``gt`` and ``lt`` of ``expire``.

        Returns:
            ``1`` when the expiry was set, ``0`` when the key does not exist or the
            condition did not hold.

        Example:
            >>> client.kv_set("auction:9:open", "1")
            b'OK'
            >>> client.pexpireat("auction:9:open", 1_893_456_000_000)
            1
        """
        return int(self.command(*_expire_args("PEXPIREAT", key, unix_ms, **kwargs)))

    def ttl(self, key: str) -> int:
        """Get how many seconds a key has left.

        Returns:
            The seconds, ``-1`` when the key never expires, ``-2`` when it does not
            exist.

        Example:
            >>> client.kv_set("session:81f2", "user-42", ex=1800)
            b'OK'
            >>> 1790 < client.ttl("session:81f2") <= 1800
            True
            >>> client.ttl("no-such-key")
            -2
        """
        return int(self.command("TTL", key))

    def pttl(self, key: str) -> int:
        """Get how many milliseconds a key has left.

        Returns:
            The milliseconds, ``-1`` when the key never expires, ``-2`` when it does not
            exist.

        Example:
            >>> client.kv_set("debounce:save:doc-3", "1", px=5000)
            b'OK'
            >>> 0 < client.pttl("debounce:save:doc-3") <= 5000
            True
        """
        return int(self.command("PTTL", key))

    def persist(self, key: str) -> int:
        """Remove a key's expiry, so it stays until it is deleted.

        Returns:
            ``1`` when an expiry was removed, ``0`` when there was none or the key does
            not exist.

        Example:
            Keep a trial account's data after the customer pays:

            >>> client.kv_set("trial:acme", "settings", ex=1_209_600)
            b'OK'
            >>> client.persist("trial:acme")
            1
            >>> client.ttl("trial:acme")
            -1
        """
        return int(self.command("PERSIST", key))

    def expiretime(self, key: str) -> int:
        """Get the time a key expires, in Unix seconds.

        Returns:
            The time, ``-1`` when the key never expires, ``-2`` when it does not exist.

        Example:
            >>> client.kv_set("offer:winter", "-20%", exat=1_893_456_000)
            b'OK'
            >>> client.expiretime("offer:winter")
            1893456000
        """
        return int(self.command("EXPIRETIME", key))

    def pexpiretime(self, key: str) -> int:
        """Get the time a key expires, in Unix milliseconds.

        Returns:
            The time, ``-1`` when the key never expires, ``-2`` when it does not exist.

        Example:
            >>> client.kv_set("auction:9:open", "1", pxat=1_893_456_000_000)
            b'OK'
            >>> client.pexpiretime("auction:9:open")
            1893456000000
        """
        return int(self.command("PEXPIRETIME", key))

    def type(self, key: str) -> Any:
        """Get which kind of data a key holds, before choosing the command to read it.

        Returns:
            ``string``, ``hash``, ``list``, ``set``, ``zset`` or ``stream``, and
            ``none`` when the key does not exist, all as ``bytes``.

        Example:
            >>> client.rpush("inbox:ada", "hello")
            1
            >>> client.type("inbox:ada")
            b'list'
        """
        return self.command("TYPE", key)

    def unlink(self, *keys: str) -> int:
        """Delete keys of any type. FerricStore treats it exactly like ``delete``.

        It exists for programs written for Redis, where it frees memory in the background.

        Returns:
            How many of the keys existed.

        Example:
            >>> client.kv_set("cache:home", "<html>")
            b'OK'
            >>> client.unlink("cache:home")
            1
        """
        return int(self.command("UNLINK", *keys))

    def rename(self, key: str, new_key: str) -> Any:
        """Give a key a new name, replacing the key that had it. The expiry moves along.

        Raises:
            FerricStoreError: The key does not exist.

        Example:
            Build a new version aside, then put it in place in one step:

            >>> client.kv_set("{menu}:next", "winter dishes")
            b'OK'
            >>> client.rename("{menu}:next", "{menu}:current")
            b'OK'
            >>> client.kv_get("{menu}:current")
            b'winter dishes'
        """
        return self.command("RENAME", key, new_key)

    def renamenx(self, key: str, new_key: str) -> int:
        """Give a key a new name, only when no key has that name yet.

        Returns:
            ``1`` when it was renamed, ``0`` when the new name was taken.

        Example:
            >>> client.kv_set("{doc:3}:draft", "text")
            b'OK'
            >>> client.renamenx("{doc:3}:draft", "{doc:3}:published")
            1
        """
        return int(self.command("RENAMENX", key, new_key))

    def copy(self, source: str, destination: str, *args: Any) -> int:
        """Copy a key's data and its expiry to another key.

        Args:
            source: The key to copy.
            destination: The new key.
            *args: Pass ``"REPLACE"`` to overwrite a destination that exists.

        Returns:
            ``1`` when it was copied, ``0`` when the source does not exist, or the
            destination exists and ``"REPLACE"`` was not given.

        Example:
            >>> client.kv_set("{config}:live", "v7")
            b'OK'
            >>> client.copy("{config}:live", "{config}:backup", "REPLACE")
            1
        """
        return int(self.command("COPY", source, destination, *args))

    def randomkey(self) -> Any:
        """Get the name of any one key, to look at a store you do not know.

        Returns:
            A key, or ``None`` when the store is empty.

        Example:
            >>> client.kv_set("only-key", "1")
            b'OK'
            >>> client.randomkey()
            b'only-key'
        """
        return self.command("RANDOMKEY")

    def scan(self, cursor: int = 0, *args: Any) -> Any:
        """Walk through the keys of a large store a page at a time.

        Use it in place of ``keys``, which answers with everything at once.

        Args:
            cursor: ``0`` to start; after that, the cursor of the answer before. It is
                not a number, so pass it on unchanged.
            *args: ``"MATCH", pattern`` to filter by name, ``"COUNT", n`` for the page
                size, ``"TYPE", name`` to keep one type.

        Returns:
            ``[next_cursor, keys]``. The walk is over when the cursor is ``b'0'``, not
            when a page is empty: a page can be empty in the middle. Keys written during
            the walk may be missed.

        Example:
            Delete one customer's cache without stopping the server for others:

            >>> client.kv_set("cache:acme:home", "x")
            b'OK'
            >>> cursor = 0
            >>> while cursor != b"0":
            ...     cursor, keys = client.scan(cursor, "MATCH", "cache:acme:*", "COUNT", 100)
            ...     for key in keys:
            ...         deleted = client.kv_delete(key.decode())
            >>> client.exists("cache:acme:home")
            0
        """
        return self.command("SCAN", cursor, *args)

    def object(self, subcommand: str, *args: Any) -> Any:
        """Ask how the server keeps a key, for example how long it has not been used.

        Args:
            subcommand: ``"IDLETIME"`` (seconds since last use), ``"FREQ"`` (how often
                it is used), ``"ENCODING"`` (how it is stored) or ``"REFCOUNT"``.
            *args: The key.

        Example:
            >>> client.kv_set("report:2026", "short text")
            b'OK'
            >>> client.object("ENCODING", "report:2026")
            b'embstr'
        """
        return self.command("OBJECT", subcommand, *args)

    def hset(self, key: str, mapping: dict[str, Any] | None = None, **fields: Any) -> int:
        """Set fields of a hash: one key that holds a small record.

        A hash lets you read and change single fields. A JSON value under ``kv_set`` has
        to be read and written whole.

        Args:
            key: The hash. It is created when it does not exist.
            mapping: Fields and values. Values go through the client's codec.
            **fields: More fields, for names that are valid in Python.

        Returns:
            How many fields are new. Changed fields do not count, so ``0`` is not a
            failure.

        Example:
            >>> client.hset("user:42", {"name": "Ada", "plan": "free"})
            2
            >>> client.hset("user:42", plan="pro")
            0
            >>> client.hget("user:42", "plan")
            b'pro'
        """
        data = dict(mapping or {})
        data.update(fields)
        args: builtins.list[Any] = ["HSET", key]
        for field, value in data.items():
            args.extend([field, self.codec.encode(value)])
        return int(self.command(*args))

    def hget(self, key: str, field: str, *, decode: bool = True) -> Any:
        """Read one field of a hash.

        Args:
            key: The hash.
            field: The field's name.
            decode: Run the client's codec on the value.

        Returns:
            The value, or ``None`` when the hash or the field does not exist.

        Example:
            >>> client.hset("user:42", {"email": "ada@example.com"})
            1
            >>> client.hget("user:42", "email")
            b'ada@example.com'
        """
        value = self.command("HGET", key, field)
        return self.codec.decode(value) if decode else value

    def hmget(self, key: str, *fields: str, decode: bool = True) -> builtins.list[Any]:
        """Read some fields of a hash in one request.

        Args:
            key: The hash.
            *fields: The fields to read.
            decode: Run the client's codec on each value.

        Returns:
            One item per field, in the order asked, with ``None`` for a missing one.

        Example:
            >>> client.hset("user:42", {"name": "Ada", "plan": "pro"})
            2
            >>> client.hmget("user:42", "name", "phone")
            [b'Ada', None]
        """
        values = list(self.command("HMGET", key, *fields))
        return [self.codec.decode(value) if decode else value for value in values]

    def hgetall(self, key: str, *, decode: bool = True) -> dict[Any, Any]:
        """Read a whole hash as a dict.

        For a hash with thousands of fields use ``hscan``, or ``hmget`` for the fields
        you need.

        Args:
            key: The hash.
            decode: Run the client's codec on the values. Field names are never decoded.

        Returns:
            Field names, as ``bytes``, and their values. ``{}`` when the hash does not
            exist.

        Example:
            >>> client.hset("user:42", {"name": "Ada", "plan": "pro"})
            2
            >>> client.hgetall("user:42") == {b"name": b"Ada", b"plan": b"pro"}
            True
        """
        raw = self.command("HGETALL", key)
        if isinstance(raw, dict):
            return {k: self.codec.decode(v) if decode else v for k, v in raw.items()}
        items = list(raw or [])
        return {
            items[i]: self.codec.decode(items[i + 1]) if decode else items[i + 1]
            for i in range(0, len(items), 2)
        }

    def hdel(self, key: str, *fields: str) -> int:
        """Delete fields of a hash. The hash itself goes when its last field does.

        Returns:
            How many of the fields existed.

        Example:
            >>> client.hset("cart:42", {"sku-1": "2", "sku-9": "1"})
            2
            >>> client.hdel("cart:42", "sku-9", "sku-77")
            1
        """
        return int(self.command("HDEL", key, *fields))

    def hexists(self, key: str, field: str) -> int:
        """Check whether a hash has a field.

        Returns:
            ``1`` or ``0``.

        Example:
            >>> client.hset("cart:42", {"sku-1": "2"})
            1
            >>> client.hexists("cart:42", "sku-1")
            1
        """
        return int(self.command("HEXISTS", key, field))

    def hkeys(self, key: str) -> Any:
        """List the field names of a hash.

        Returns:
            The names as ``bytes``, in no fixed order; ``[]`` when the hash does not
            exist.

        Example:
            >>> client.hset("cart:42", {"sku-1": "2"})
            1
            >>> client.hkeys("cart:42")
            [b'sku-1']
        """
        return self.command("HKEYS", key)

    def hvals(self, key: str, *, decode: bool = True) -> builtins.list[Any]:
        """List the values of a hash, without the field names.

        Args:
            key: The hash.
            decode: Run the client's codec on each value.

        Returns:
            The values in no fixed order; ``[]`` when the hash does not exist.

        Example:
            >>> client.hset("cart:42", {"sku-1": "2"})
            1
            >>> client.hvals("cart:42")
            [b'2']
        """
        values = list(self.command("HVALS", key))
        return [self.codec.decode(value) if decode else value for value in values]

    def hlen(self, key: str) -> int:
        """Count the fields of a hash.

        Returns:
            The count, or ``0`` when the hash does not exist.

        Example:
            >>> client.hset("cart:42", {"sku-1": "2", "sku-9": "1"})
            2
            >>> client.hlen("cart:42")
            2
        """
        return int(self.command("HLEN", key))

    def hincrby(self, key: str, field: str, amount: int) -> int:
        """Add a whole number to one field in one atomic step.

        Keeps related counters together under one key.

        Args:
            key: The hash.
            field: The field. It starts at 0 when it does not exist.
            amount: How much to add. A negative number subtracts.

        Returns:
            The field's new value.

        Example:
            >>> client.hincrby("stats:campaign-5", "opened", 1)
            1
            >>> client.hincrby("stats:campaign-5", "clicked", 3)
            3
        """
        return int(self.command("HINCRBY", key, field, amount))

    def hincrbyfloat(self, key: str, field: str, amount: float) -> Any:
        """Add a decimal number to one field in one atomic step.

        Args:
            key: The hash.
            field: The field. It starts at 0 when it does not exist.
            amount: How much to add. A negative number subtracts.

        Returns:
            The field's new value as text in ``bytes``.

        Example:
            >>> client.hincrbyfloat("usage:customer-7", "gpu-hours", 0.5)
            b'0.5'
        """
        return self.command("HINCRBYFLOAT", key, field, amount)

    def hsetnx(self, key: str, field: str, value: Any, *, encode: bool = True) -> int:
        """Set one field only when the hash does not have it yet.

        Args:
            key: The hash.
            field: The field.
            value: The value.
            encode: Run the client's codec on the value.

        Returns:
            ``1`` when it was set, ``0`` when the field already existed.

        Example:
            Remember when a customer was first seen:

            >>> client.hsetnx("user:42", "first-seen", "2026-12-24")
            1
            >>> client.hsetnx("user:42", "first-seen", "2027-01-01")
            0
        """
        return int(
            self.command("HSETNX", key, field, self.codec.encode(value) if encode else value)
        )

    def hstrlen(self, key: str, field: str) -> int:
        """Get the length of one field's value in bytes, without reading it.

        Returns:
            The length, or ``0`` when the field does not exist.

        Example:
            >>> client.hset("article:3", {"body": "Hello, world"})
            1
            >>> client.hstrlen("article:3", "body")
            12
        """
        return int(self.command("HSTRLEN", key, field))

    def hrandfield(self, key: str, *args: Any) -> Any:
        """Pick random fields of a hash, for example to draw a prize.

        Args:
            key: The hash.
            *args: Nothing for one field name, or a count, then ``"WITHVALUES"`` to get
                the values too. A negative count may repeat a field.

        Returns:
            One name as ``bytes``, or a list when a count was given.

        Example:
            >>> client.hset("raffle", {"ticket-1": "ada"})
            1
            >>> client.hrandfield("raffle")
            b'ticket-1'
        """
        return self.command("HRANDFIELD", key, *args)

    def hscan(self, key: str, cursor: int = 0, *args: Any) -> Any:
        """Walk through a large hash a page at a time, instead of ``hgetall``.

        Args:
            key: The hash.
            cursor: ``0`` to start; after that, the cursor of the answer before,
                unchanged. It is ``bytes``.
            *args: ``"MATCH", pattern`` to filter field names, ``"COUNT", n`` for the
                page size, 10 when left out.

        Returns:
            ``[next_cursor, [field, value, ...]]``, not decoded. The walk is over when
            the cursor is ``b'0'``.

        Example:
            >>> client.hset("prices", {"apple": "3", "axe": "20", "pear": "4"})
            3
            >>> cursor, items = client.hscan("prices", 0, "MATCH", "ap*")
            >>> items
            [b'apple', b'3']
        """
        return self.command("HSCAN", key, cursor, *args)

    def httl(self, key: str, *fields: str) -> Any:
        """Get how many seconds single fields of a hash have left.

        Returns:
            One number per field: the seconds, ``-1`` when it never expires, ``-2`` when
            the field does not exist.

        Example:
            >>> client.hset("devices:ada", {"phone": "online", "laptop": "online"})
            2
            >>> client.hexpire("devices:ada", 60, "phone")
            [1]
            >>> client.httl("devices:ada", "laptop", "tablet")
            [-1, -2]
        """
        return self.command("HTTL", key, "FIELDS", len(fields), *fields)

    def hpttl(self, key: str, *fields: str) -> Any:
        """Get how many milliseconds single fields of a hash have left.

        Returns:
            One number per field: the milliseconds, ``-1`` when it never expires, ``-2``
            when the field does not exist.

        Example:
            >>> client.hset("devices:ada", {"laptop": "online"})
            1
            >>> client.hpttl("devices:ada", "laptop")
            [-1]
        """
        return self.command("HPTTL", key, "FIELDS", len(fields), *fields)

    def hpersist(self, key: str, *fields: str) -> Any:
        """Remove the expiry of single fields of a hash.

        Returns:
            One number per field: ``1`` when an expiry was removed, ``-1`` when it had
            none, ``-2`` when the field does not exist.

        Example:
            >>> client.hset("devices:ada", {"phone": "online"})
            1
            >>> client.hexpire("devices:ada", 60, "phone")
            [1]
            >>> client.hpersist("devices:ada", "phone")
            [1]
        """
        return self.command("HPERSIST", key, "FIELDS", len(fields), *fields)

    def hexpire(self, key: str, seconds: int, *fields: str) -> Any:
        """Let single fields of a hash expire, while the rest of it stays.

        Args:
            key: The hash.
            seconds: How long from now.
            *fields: The fields that expire.

        Returns:
            One number per field: ``1`` when the expiry was set, ``-2`` when the field
            does not exist.

        Example:
            Show a device as online until it has been silent for a minute:

            >>> client.hset("devices:ada", {"phone": "online"})
            1
            >>> client.hexpire("devices:ada", 60, "phone", "tablet")
            [1, -2]
        """
        return self.command("HEXPIRE", key, seconds, "FIELDS", len(fields), *fields)

    def hpexpire(self, key: str, ms: int, *fields: str) -> Any:
        """Let single fields of a hash expire after a number of milliseconds.

        Args:
            key: The hash.
            ms: How long from now.
            *fields: The fields that expire.

        Returns:
            One number per field: ``1`` when the expiry was set, ``-2`` when the field
            does not exist.

        Example:
            >>> client.hset("typing:chat-5", {"ada": "1"})
            1
            >>> client.hpexpire("typing:chat-5", 1500, "ada")
            [1]
        """
        return self.command("HPEXPIRE", key, ms, "FIELDS", len(fields), *fields)

    def hexpiretime(self, key: str, *fields: str) -> Any:
        """Get the time single fields of a hash expire, in Unix seconds.

        Returns:
            One number per field: the time, ``-1`` when it never expires, ``-2`` when
            the field does not exist.

        Example:
            >>> client.hset("devices:ada", {"laptop": "online"})
            1
            >>> client.hexpiretime("devices:ada", "laptop", "tablet")
            [-1, -2]
        """
        return self.command("HEXPIRETIME", key, "FIELDS", len(fields), *fields)

    def hgetdel(self, key: str, *fields: str) -> Any:
        """Read fields of a hash and delete them in one step.

        Returns:
            One value per field, not decoded, with ``None`` for a missing one.

        Example:
            Take a pending notification so it is sent once:

            >>> client.hset("pending:ada", {"welcome": "Hello Ada"})
            1
            >>> client.hgetdel("pending:ada", "welcome")
            [b'Hello Ada']
            >>> client.hlen("pending:ada")
            0
        """
        return self.command("HGETDEL", key, "FIELDS", len(fields), *fields)

    def hgetex(self, key: str, *args: Any) -> Any:
        """Read fields of a hash and change their expiry in one step.

        Args:
            key: The hash.
            *args: The rest in the server's order: optionally ``"EX", seconds``,
                ``"PX", ms``, ``"EXAT", unix_seconds``, ``"PXAT", unix_ms`` or
                ``"PERSIST"``, then ``"FIELDS"``, the number of fields and their names.

        Returns:
            One value per field, not decoded, with ``None`` for a missing one.

        Example:
            >>> client.hset("session:81f2", {"user": "42"})
            1
            >>> client.hgetex("session:81f2", "EX", 1800, "FIELDS", 1, "user")
            [b'42']
        """
        return self.command("HGETEX", key, *args)

    def hsetex(self, key: str, *args: Any) -> Any:
        """Set fields of a hash that expire on their own.

        Args:
            key: The hash.
            *args: The seconds to keep them, then field, value, field, value. They are
                sent as they are, without the client's codec.

        Returns:
            How many fields are new.

        Example:
            >>> client.hsetex("devices:ada", 60, "phone", "online", "watch", "online")
            2
        """
        return self.command("HSETEX", key, *args)

    def lpush(self, key: str, *values: Any, encode: bool = True) -> int:
        """Put items at the front of a list, creating the list when needed.

        Several items end up in reverse order, because each one goes to the front in
        turn. ``lpush`` with ``ltrim`` keeps the newest items.

        For work that must be finished use a queue of Flows instead: an item taken from a
        list is gone when the program that took it stops.

        Args:
            key: The list.
            *values: The items.
            encode: Run the client's codec on each item. Reads return the stored bytes.

        Returns:
            The new length of the list.

        Example:
            >>> client.lpush("recent:ada", "page-1", "page-2")
            2
            >>> client.lrange("recent:ada", 0, -1)
            [b'page-2', b'page-1']
        """
        return int(
            self.command("LPUSH", key, *[self.codec.encode(v) if encode else v for v in values])
        )

    def rpush(self, key: str, *values: Any, encode: bool = True) -> int:
        """Put items at the end of a list, creating the list when needed.

        Args:
            key: The list.
            *values: The items, kept in the order given.
            encode: Run the client's codec on each item. Reads return the stored bytes.

        Returns:
            The new length of the list.

        Example:
            >>> client.rpush("playlist:7", "intro", "verse")
            2
            >>> client.lrange("playlist:7", 0, -1)
            [b'intro', b'verse']
        """
        return int(
            self.command("RPUSH", key, *[self.codec.encode(v) if encode else v for v in values])
        )

    def lpop(self, key: str, count: int | None = None) -> Any:
        """Take items off the front of a list.

        Args:
            key: The list.
            count: How many to take. Leave it out for one.

        Returns:
            One item as ``bytes``, or a list when ``count`` was given; ``None`` when the
            list is empty. To wait for an item use ``blpop``.

        Example:
            >>> client.rpush("print-jobs", "a.pdf", "b.pdf", "c.pdf")
            3
            >>> client.lpop("print-jobs")
            b'a.pdf'
            >>> client.lpop("print-jobs", 10)
            [b'b.pdf', b'c.pdf']
        """
        return self.command("LPOP", key, *([] if count is None else [count]))

    def rpop(self, key: str, count: int | None = None) -> Any:
        """Take items off the end of a list.

        Args:
            key: The list.
            count: How many to take. Leave it out for one.

        Returns:
            One item as ``bytes``, or a list when ``count`` was given; ``None`` when the
            list is empty.

        Example:
            Undo the last change:

            >>> client.rpush("undo:doc-3", "type 'a'", "make bold")
            2
            >>> client.rpop("undo:doc-3")
            b'make bold'
        """
        return self.command("RPOP", key, *([] if count is None else [count]))

    def lrange(self, key: str, start: int, stop: int) -> Any:
        """Read part of a list without changing it.

        Args:
            key: The list.
            start: First item, counted from 0. Negative numbers count from the end.
            stop: Last item, included. ``-1`` is the last one.

        Returns:
            The items as ``bytes``; ``[]`` when there are none.

        Example:
            >>> client.rpush("comments:post-1", "first", "second", "third")
            3
            >>> client.lrange("comments:post-1", 0, 1)
            [b'first', b'second']
            >>> client.lrange("comments:post-1", -1, -1)
            [b'third']
        """
        return self.command("LRANGE", key, start, stop)

    def llen(self, key: str) -> int:
        """Count the items of a list.

        Returns:
            The count, or ``0`` when the list does not exist.

        Example:
            >>> client.rpush("print-jobs", "a.pdf", "b.pdf")
            2
            >>> client.llen("print-jobs")
            2
        """
        return int(self.command("LLEN", key))

    def lindex(self, key: str, index: int) -> Any:
        """Read one item of a list by its position.

        Args:
            key: The list.
            index: The position from 0. ``-1`` is the last item.

        Returns:
            The item as ``bytes``, or ``None`` when the position is outside the list.

        Example:
            >>> client.rpush("playlist:7", "intro", "verse", "outro")
            3
            >>> client.lindex("playlist:7", -1)
            b'outro'
        """
        return self.command("LINDEX", key, index)

    def lset(self, key: str, index: int, value: Any, *, encode: bool = True) -> Any:
        """Replace one item of a list by its position.

        Args:
            key: The list.
            index: The position from 0. Negative numbers count from the end.
            value: The new item.
            encode: Run the client's codec on it.

        Raises:
            FerricStoreError: The list does not exist, or the position is outside it.

        Example:
            >>> client.rpush("playlist:7", "intro", "verse")
            2
            >>> client.lset("playlist:7", 1, "chorus")
            b'OK'
            >>> client.lrange("playlist:7", 0, -1)
            [b'intro', b'chorus']
        """
        return self.command("LSET", key, index, self.codec.encode(value) if encode else value)

    def lrem(self, key: str, count: int, value: Any, *, encode: bool = True) -> int:
        """Remove items of a list that equal a value.

        Args:
            key: The list.
            count: How many: a positive number removes from the front, a negative one
                from the end, ``0`` removes all of them.
            value: The item to remove.
            encode: Run the client's codec on it. Use the same setting as when it was
                pushed, or nothing matches.

        Returns:
            How many were removed.

        Example:
            >>> client.rpush("watchlist:ada", "film-1", "film-2", "film-1")
            3
            >>> client.lrem("watchlist:ada", 0, "film-1")
            2
        """
        return int(self.command("LREM", key, count, self.codec.encode(value) if encode else value))

    def ltrim(self, key: str, start: int, stop: int) -> Any:
        """Keep only part of a list and drop the rest.

        Args:
            key: The list.
            start: First item to keep, counted from 0.
            stop: Last item to keep, included.

        Example:
            Keep the three newest log lines:

            >>> client.lpush("log:web-1", "l1", "l2", "l3", "l4")
            4
            >>> client.ltrim("log:web-1", 0, 2)
            b'OK'
            >>> client.lrange("log:web-1", 0, -1)
            [b'l4', b'l3', b'l2']
        """
        return self.command("LTRIM", key, start, stop)

    def lpos(self, key: str, value: Any, *args: Any, encode: bool = True) -> Any:
        """Find where a value is in a list.

        Args:
            key: The list.
            value: The item to look for.
            *args: ``"RANK", n`` to start from the n-th match (negative from the end),
                ``"COUNT", n`` to get up to n positions, ``"MAXLEN", n`` to look at only
                the first n items.
            encode: Run the client's codec on ``value``.

        Returns:
            The position from 0, or ``None``. With ``"COUNT"``, a list of positions.

        Example:
            Tell a customer their place in the queue:

            >>> client.rpush("support-queue", "ada", "bob", "eve")
            3
            >>> client.lpos("support-queue", "eve")
            2
        """
        return self.command("LPOS", key, self.codec.encode(value) if encode else value, *args)

    def linsert(self, key: str, where: str, pivot: Any, value: Any, *, encode: bool = True) -> int:
        """Put an item before or after a given item of a list.

        Args:
            key: The list.
            where: ``"BEFORE"`` or ``"AFTER"``.
            pivot: The item to look for, from the front.
            value: The item to insert.
            encode: Run the client's codec on ``pivot`` and ``value``.

        Returns:
            The new length, ``-1`` when ``pivot`` is not in the list, ``0`` when there is
            no such list.

        Example:
            >>> client.rpush("route:van-2", "depot", "airport")
            2
            >>> client.linsert("route:van-2", "BEFORE", "airport", "hotel")
            3
            >>> client.lrange("route:van-2", 0, -1)
            [b'depot', b'hotel', b'airport']
        """
        return int(
            self.command(
                "LINSERT",
                key,
                where,
                self.codec.encode(pivot) if encode else pivot,
                self.codec.encode(value) if encode else value,
            )
        )

    def lmove(self, source: str, destination: str, wherefrom: str, whereto: str) -> Any:
        """Move one item from one list to another in one atomic step.

        The item is never in neither list, so nothing is lost when the program stops
        between taking and storing. A queue of Flows does more: it also gives the work to
        someone else when the worker stops.

        Args:
            source: The list to take from.
            destination: The list to add to. It may be the same list, to rotate it.
            wherefrom: ``"LEFT"`` for the front of the source, ``"RIGHT"`` for its end.
            whereto: ``"LEFT"`` or ``"RIGHT"`` of the destination.

        Returns:
            The item as ``bytes``, or ``None`` when the source is empty.

        Example:
            >>> client.rpush("{jobs}:todo", "resize-1", "resize-2")
            2
            >>> client.lmove("{jobs}:todo", "{jobs}:doing", "LEFT", "RIGHT")
            b'resize-1'
            >>> client.lrange("{jobs}:doing", 0, -1)
            [b'resize-1']
        """
        return self.command("LMOVE", source, destination, wherefrom, whereto)

    def blpop(self, *keys: str, timeout: float | int = 0) -> Any:
        """Take an item off the front of the first list that has one, waiting for it if needed.

        Args:
            *keys: The lists, in order of preference.
            timeout: Seconds to wait. ``0``, the default, waits without end. Any other
                number must be lower than the client's own ``timeout``.

        Returns:
            ``[key, item]`` as ``bytes``, or ``None`` when the time ran out.

        Raises:
            RequestOutcomeUnknownError: The client's own ``timeout`` ended first. An item
                may have been taken and lost.

        Example:
            Serve urgent items first:

            >>> client.rpush("alerts:normal", "disk 80% full")
            1
            >>> client.blpop("alerts:urgent", "alerts:normal", timeout=1)
            [b'alerts:normal', b'disk 80% full']
        """
        return self.command("BLPOP", *keys, timeout)

    def brpop(self, *keys: str, timeout: float | int = 0) -> Any:
        """Take an item off the end of the first list that has one, waiting for it if needed.

        Args:
            *keys: The lists, in order of preference.
            timeout: Seconds to wait. ``0``, the default, waits without end. Any other
                number must be lower than the client's own ``timeout``.

        Returns:
            ``[key, item]`` as ``bytes``, or ``None`` when the time ran out.

        Raises:
            RequestOutcomeUnknownError: The client's own ``timeout`` ended first. An item
                may have been taken and lost.

        Example:
            >>> client.lpush("thumbnails", "photo-1")
            1
            >>> client.brpop("thumbnails", timeout=1)
            [b'thumbnails', b'photo-1']
        """
        return self.command("BRPOP", *keys, timeout)

    def blmove(
        self, source: str, destination: str, wherefrom: str, whereto: str, timeout: float | int = 0
    ) -> Any:
        """Move one item from one list to another, waiting for it if the source is empty.

        Args:
            source: The list to take from.
            destination: The list to add to.
            wherefrom: ``"LEFT"`` or ``"RIGHT"`` of the source.
            whereto: ``"LEFT"`` or ``"RIGHT"`` of the destination.
            timeout: Seconds to wait. ``0``, the default, waits without end. Any other
                number must be lower than the client's own ``timeout``.

        Returns:
            The item as ``bytes``, or ``None`` when the time ran out.

        Example:
            >>> client.rpush("{jobs}:todo", "resize-1")
            1
            >>> client.blmove("{jobs}:todo", "{jobs}:doing", "LEFT", "RIGHT", timeout=1)
            b'resize-1'
        """
        return self.command("BLMOVE", source, destination, wherefrom, whereto, timeout)

    def blmpop(
        self,
        timeout: float | int,
        keys: builtins.list[str],
        direction: str,
        *,
        count: int | None = None,
    ) -> Any:
        """Take several items from the first list that has any, waiting if all are empty.

        Args:
            timeout: Seconds to wait. ``0`` waits without end. Any other number must be
                lower than the client's own ``timeout``.
            keys: The lists, in order of preference.
            direction: ``"LEFT"`` to take from the front, ``"RIGHT"`` from the end.
            count: The most items to take. Left out, one.

        Returns:
            ``[key, items]``, or ``None`` when the time ran out.

        Example:
            >>> client.rpush("thumbnails", "photo-1", "photo-2", "photo-3")
            3
            >>> client.blmpop(1, ["thumbnails"], "LEFT", count=2)
            [b'thumbnails', [b'photo-1', b'photo-2']]
        """
        args: builtins.list[Any] = ["BLMPOP", timeout, len(keys), *keys, direction]
        if count is not None:
            args.extend(["COUNT", count])
        return self.command(*args)

    def lpushx(self, key: str, *values: Any, encode: bool = True) -> int:
        """Put items at the front of a list, only when the list exists.

        Args:
            key: The list.
            *values: The items.
            encode: Run the client's codec on each item.

        Returns:
            The new length, or ``0`` when there is no such list and nothing was added.

        Example:
            Update a cached feed, but do not start one for a user who never logs in:

            >>> client.lpushx("feed:ada", "post-9")
            0
        """
        return int(
            self.command("LPUSHX", key, *[self.codec.encode(v) if encode else v for v in values])
        )

    def rpushx(self, key: str, *values: Any, encode: bool = True) -> int:
        """Put items at the end of a list, only when the list exists.

        Args:
            key: The list.
            *values: The items.
            encode: Run the client's codec on each item.

        Returns:
            The new length, or ``0`` when there is no such list and nothing was added.

        Example:
            >>> client.rpush("chat:open-5", "hi")
            1
            >>> client.rpushx("chat:open-5", "how can I help?")
            2
            >>> client.rpushx("chat:closed-4", "anyone there?")
            0
        """
        return int(
            self.command("RPUSHX", key, *[self.codec.encode(v) if encode else v for v in values])
        )

    def rpoplpush(self, source: str, destination: str) -> Any:
        """Move the last item of one list to the front of another, in one atomic step.

        The older form of ``lmove(source, destination, "RIGHT", "LEFT")``.

        Returns:
            The item as ``bytes``, or ``None`` when the source is empty.

        Example:
            >>> client.rpush("{on-call}:next", "ada", "bob")
            2
            >>> client.rpoplpush("{on-call}:next", "{on-call}:done")
            b'bob'
        """
        return self.command("RPOPLPUSH", source, destination)

    def sadd(self, key: str, *members: Any, encode: bool = True) -> int:
        """Add members to a set: a collection that holds each value once, in no order.

        Args:
            key: The set. It is created when it does not exist.
            *members: The members.
            encode: Run the client's codec on each member. Reads return the stored bytes.

        Returns:
            How many were new.

        Example:
            Count people, not visits:

            >>> client.sadd("visitors:2026-12-24", "ada", "bob")
            2
            >>> client.sadd("visitors:2026-12-24", "ada")
            0
            >>> client.scard("visitors:2026-12-24")
            2
        """
        return int(
            self.command("SADD", key, *[self.codec.encode(m) if encode else m for m in members])
        )

    def srem(self, key: str, *members: Any, encode: bool = True) -> int:
        """Remove members from a set.

        Args:
            key: The set.
            *members: The members to remove.
            encode: Run the client's codec on each member. Use the same setting as when
                they were added, or nothing matches.

        Returns:
            How many were in the set.

        Example:
            >>> client.sadd("online", "ada", "bob")
            2
            >>> client.srem("online", "bob", "eve")
            1
        """
        return int(
            self.command("SREM", key, *[self.codec.encode(m) if encode else m for m in members])
        )

    def smembers(self, key: str) -> Any:
        """Read all members of a set.

        For a very large set use ``sscan``.

        Returns:
            A list of members as ``bytes``, in no fixed order; ``[]`` when the set does
            not exist.

        Example:
            >>> client.sadd("tags:article-3", "python", "queues")
            2
            >>> sorted(client.smembers("tags:article-3"))
            [b'python', b'queues']
        """
        return self.command("SMEMBERS", key)

    def sismember(self, key: str, member: Any, *, encode: bool = True) -> int:
        """Check whether a value is in a set.

        Args:
            key: The set.
            member: The value to look for.
            encode: Run the client's codec on it.

        Returns:
            ``1`` or ``0``.

        Example:
            >>> client.sadd("beta-testers", "user-42")
            1
            >>> client.sismember("beta-testers", "user-42")
            1
            >>> client.sismember("beta-testers", "user-7")
            0
        """
        return int(self.command("SISMEMBER", key, self.codec.encode(member) if encode else member))

    def smismember(self, key: str, *members: Any, encode: bool = True) -> Any:
        """Check for several values in one request whether they are in a set.

        Args:
            key: The set.
            *members: The values to look for.
            encode: Run the client's codec on each of them.

        Returns:
            ``1`` or ``0`` for each, in the order asked.

        Example:
            Skip addresses that already unsubscribed:

            >>> client.sadd("unsubscribed", "bob@example.com")
            1
            >>> client.smismember("unsubscribed", "ada@example.com", "bob@example.com")
            [0, 1]
        """
        return self.command(
            "SMISMEMBER", key, *[self.codec.encode(m) if encode else m for m in members]
        )

    def scard(self, key: str) -> int:
        """Count the members of a set.

        Returns:
            The count, or ``0`` when the set does not exist.

        Example:
            >>> client.sadd("online", "ada", "bob")
            2
            >>> client.scard("online")
            2
        """
        return int(self.command("SCARD", key))

    def sinter(self, *keys: str) -> Any:
        """Get the members that are in every one of the given sets.

        The server reads all the sets whole, so keep them moderate in size.

        Args:
            *keys: The sets. They must belong to one hash slot, so give them a common
                part in braces.

        Returns:
            The members as ``bytes``, in no fixed order.

        Example:
            Find people who know both languages:

            >>> client.sadd("{skills}:python", "ada", "bob")
            2
            >>> client.sadd("{skills}:elixir", "ada", "eve")
            2
            >>> client.sinter("{skills}:python", "{skills}:elixir")
            [b'ada']
        """
        return self.command("SINTER", *keys)

    def sunion(self, *keys: str) -> Any:
        """Get the members that are in at least one of the given sets, each once.

        Args:
            *keys: The sets. They must belong to one hash slot, so give them a common
                part in braces.

        Returns:
            The members as ``bytes``, in no fixed order.

        Example:
            >>> client.sadd("{perms}:editor", "read", "write")
            2
            >>> client.sadd("{perms}:billing", "read", "invoice")
            2
            >>> sorted(client.sunion("{perms}:editor", "{perms}:billing"))
            [b'invoice', b'read', b'write']
        """
        return self.command("SUNION", *keys)

    def sdiff(self, *keys: str) -> Any:
        """Get the members of the first set that are in none of the others.

        Args:
            *keys: The set to start from, then the sets to take away. They must belong
                to one hash slot, so give them a common part in braces.

        Returns:
            The members as ``bytes``, in no fixed order.

        Example:
            Find invited people who have not answered:

            >>> client.sadd("{party}:invited", "ada", "bob", "eve")
            3
            >>> client.sadd("{party}:answered", "ada", "eve")
            2
            >>> client.sdiff("{party}:invited", "{party}:answered")
            [b'bob']
        """
        return self.command("SDIFF", *keys)

    def sdiffstore(self, destination: str, *keys: str) -> int:
        """Store the result of ``sdiff`` as a new set.

        Args:
            destination: The set to write. What it held before is replaced.
            *keys: The set to start from, then the sets to take away. All keys, the
                destination too, must belong to one hash slot.

        Returns:
            How many members the new set has.

        Example:
            >>> client.sadd("{party}:invited", "ada", "bob")
            2
            >>> client.sadd("{party}:answered", "ada")
            1
            >>> client.sdiffstore("{party}:remind", "{party}:invited", "{party}:answered")
            1
        """
        return int(self.command("SDIFFSTORE", destination, *keys))

    def sinterstore(self, destination: str, *keys: str) -> int:
        """Store the result of ``sinter`` as a new set.

        Args:
            destination: The set to write. What it held before is replaced.
            *keys: The sets to compare. All keys, the destination too, must belong to
                one hash slot.

        Returns:
            How many members the new set has.

        Example:
            >>> client.sadd("{skills}:python", "ada", "bob")
            2
            >>> client.sadd("{skills}:elixir", "ada")
            1
            >>> client.sinterstore("{skills}:both", "{skills}:python", "{skills}:elixir")
            1
        """
        return int(self.command("SINTERSTORE", destination, *keys))

    def sunionstore(self, destination: str, *keys: str) -> int:
        """Store the result of ``sunion`` as a new set.

        Args:
            destination: The set to write. What it held before is replaced.
            *keys: The sets to join. All keys, the destination too, must belong to one
                hash slot.

        Returns:
            How many members the new set has.

        Example:
            Get a week's visitors from its days:

            >>> client.sadd("{visits}:mon", "ada", "bob")
            2
            >>> client.sadd("{visits}:tue", "ada", "eve")
            2
            >>> client.sunionstore("{visits}:week", "{visits}:mon", "{visits}:tue")
            3
        """
        return int(self.command("SUNIONSTORE", destination, *keys))

    def sintercard(self, *args: Any) -> int:
        """Count the members that several sets share, without returning them.

        Args:
            *args: The number of sets, then their keys, then optionally ``"LIMIT", n``
                to stop counting at n.

        Example:
            >>> client.sadd("{films}:ada", "f1", "f2", "f3")
            3
            >>> client.sadd("{films}:bob", "f2", "f3")
            2
            >>> client.sintercard(2, "{films}:ada", "{films}:bob")
            2
        """
        return int(self.command("SINTERCARD", *args))

    def srandmember(self, key: str, count: int | None = None) -> Any:
        """Read random members of a set and leave them in it.

        Args:
            key: The set.
            count: How many. Left out, one. A negative number may repeat a member.

        Returns:
            One member as ``bytes`` or ``None``, or a list when ``count`` was given.

        Example:
            >>> client.sadd("tips", "Use hash tags for related keys.")
            1
            >>> client.srandmember("tips")
            b'Use hash tags for related keys.'
        """
        return self.command("SRANDMEMBER", key, *([] if count is None else [count]))

    def spop(self, key: str, count: int | None = None) -> Any:
        """Take random members out of a set.

        Args:
            key: The set.
            count: How many. Left out, one.

        Returns:
            One member as ``bytes`` or ``None``, or a list when ``count`` was given.

        Example:
            Hand out each voucher code once:

            >>> client.sadd("vouchers", "XMAS-1")
            1
            >>> client.spop("vouchers")
            b'XMAS-1'
            >>> print(client.spop("vouchers"))
            None
        """
        return self.command("SPOP", key, *([] if count is None else [count]))

    def smove(self, source: str, destination: str, member: Any, *, encode: bool = True) -> int:
        """Move one member from a set to another in one atomic step.

        Args:
            source: The set it is in.
            destination: The set to put it in.
            member: The member.
            encode: Run the client's codec on it.

        Returns:
            ``1`` when it was moved, ``0`` when it was not in the source.

        Example:
            >>> client.sadd("{desk}:free", "desk-4")
            1
            >>> client.smove("{desk}:free", "{desk}:taken", "desk-4")
            1
        """
        return int(
            self.command(
                "SMOVE", source, destination, self.codec.encode(member) if encode else member
            )
        )

    def sscan(self, key: str, cursor: int = 0, *args: Any) -> Any:
        """Walk through a large set a page at a time, instead of ``smembers``.

        Args:
            key: The set.
            cursor: ``0`` to start; after that, the cursor of the answer before,
                unchanged. It is ``bytes``.
            *args: ``"MATCH", pattern`` to filter members, ``"COUNT", n`` for the page
                size, 10 when left out.

        Returns:
            ``[next_cursor, members]``. The walk is over when the cursor is ``b'0'``.

        Example:
            >>> client.sadd("emails", "ada@example.com", "bob@example.org")
            2
            >>> cursor, members = client.sscan("emails", 0, "MATCH", "*@example.org")
            >>> members
            [b'bob@example.org']
        """
        return self.command("SSCAN", key, cursor, *args)

    def zadd(
        self,
        key: str,
        mapping: dict[Any, float],
        *,
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
        ch: bool = False,
    ) -> int:
        """Add members with a score to a sorted set, or change their score.

        A sorted set keeps its members in the order of a number: points, prices, times.

        Args:
            key: The sorted set. It is created when it does not exist.
            mapping: Members and their scores. Members are sent as they are, without the
                client's codec.
            nx: Only add new members; leave the scores of the others.
            xx: Only change members that are there; add none.
            gt: Change a score only to a higher one. New members are added all the same.
            lt: Change a score only to a lower one. New members are added all the same.
            ch: Count the changed scores as well as the new members.

        Returns:
            How many members are new. With ``ch``, also those whose score changed.

        Raises:
            ValueError: Conditions that exclude each other were given together: ``nx`` with
                ``xx``, ``gt`` or ``lt``, or ``gt`` with ``lt``.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120, "bob": 95})
            2

            Keep each player's best score:

            >>> client.zadd("leaderboard", {"ada": 80, "bob": 140}, gt=True, ch=True)
            1
            >>> client.zrevrange("leaderboard", 0, 0)
            [b'bob']
        """
        args: builtins.list[Any] = [
            "ZADD",
            key,
            *_zadd_conditions(nx=nx, xx=xx, gt=gt, lt=lt, ch=ch),
        ]
        for member, score in mapping.items():
            args.extend([score, member])
        return int(self.command(*args))

    def zrem(self, key: str, *members: Any) -> int:
        """Remove members from a sorted set.

        Returns:
            How many were in it.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120, "bob": 95})
            2
            >>> client.zrem("leaderboard", "bob")
            1
        """
        return int(self.command("ZREM", key, *members))

    def zscore(self, key: str, member: Any) -> Any:
        """Read the score of one member.

        Returns:
            The score as text in ``bytes``, or ``None`` when the member is not there.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120})
            1
            >>> float(client.zscore("leaderboard", "ada"))
            120.0
        """
        return self.command("ZSCORE", key, member)

    def zrange(self, key: str, start: int, stop: int, *args: Any) -> Any:
        """Read members by position, lowest score first.

        Args:
            key: The sorted set.
            start: First position, counted from 0. Negative numbers count from the end.
            stop: Last position, included. ``-1`` is the last one.
            *args: ``"WITHSCORES"`` to get the scores too. For a range of scores use
                ``zrangebyscore``.

        Returns:
            The members as ``bytes``. With scores, a flat list: member, score, member,
            score.

        Example:
            Find the two cheapest offers:

            >>> client.zadd("offers:tv", {"shop-a": 499, "shop-b": 449, "shop-c": 520})
            3
            >>> client.zrange("offers:tv", 0, 1)
            [b'shop-b', b'shop-a']
        """
        return self.command("ZRANGE", key, start, stop, *args)

    def zrevrange(self, key: str, start: int, stop: int, *args: Any) -> Any:
        """Read members by position, highest score first.

        Args:
            key: The sorted set.
            start: First position, counted from 0 at the highest score.
            stop: Last position, included.
            *args: ``"WITHSCORES"`` to get the scores too.

        Returns:
            The members as ``bytes``. With scores, a flat list: member, score, member,
            score.

        Example:
            Show the top two players:

            >>> client.zadd("leaderboard", {"ada": 120, "bob": 95, "eve": 130})
            3
            >>> client.zrevrange("leaderboard", 0, 1)
            [b'eve', b'ada']
        """
        return self.command("ZREVRANGE", key, start, stop, *args)

    def zcard(self, key: str) -> int:
        """Count the members of a sorted set.

        Returns:
            The count, or ``0`` when it does not exist.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120, "bob": 95})
            2
            >>> client.zcard("leaderboard")
            2
        """
        return int(self.command("ZCARD", key))

    def zincrby(self, key: str, amount: float, member: Any) -> Any:
        """Add to a member's score in one atomic step.

        Args:
            key: The sorted set.
            amount: How much to add. A negative number subtracts.
            member: The member. It is added with this score when it is not there.

        Returns:
            The new score as text in ``bytes``.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120})
            1
            >>> float(client.zincrby("leaderboard", 10, "ada"))
            130.0
        """
        return self.command("ZINCRBY", key, amount, member)

    def zcount(self, key: str, min: Any, max: Any) -> int:
        """Count the members whose score lies in a range.

        Args:
            key: The sorted set.
            min: Lowest score, included. ``"-inf"`` for no limit, ``"(5"`` for more
                than 5.
            max: Highest score, included. ``"+inf"`` for no limit, ``"(9"`` for less
                than 9.

        Example:
            >>> client.zadd("exam", {"ada": 91, "bob": 48, "eve": 60})
            3
            >>> client.zcount("exam", 50, "+inf")
            2
        """
        return int(self.command("ZCOUNT", key, min, max))

    def zrank(self, key: str, member: Any) -> Any:
        """Get a member's position, lowest score first.

        Returns:
            The position from 0, or ``None`` when the member is not there.

        Example:
            >>> client.zadd("race:times", {"ada": 61.2, "bob": 59.8})
            2
            >>> client.zrank("race:times", "ada")
            1
        """
        return self.command("ZRANK", key, member)

    def zrevrank(self, key: str, member: Any) -> Any:
        """Get a member's position, highest score first: their place on a leaderboard.

        Returns:
            The position from 0, or ``None`` when the member is not there.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120, "bob": 95})
            2
            >>> client.zrevrank("leaderboard", "ada") + 1
            1
        """
        return self.command("ZREVRANK", key, member)

    def zmscore(self, key: str, *members: Any) -> Any:
        """Read the scores of several members in one request.

        Returns:
            One score per member as text in ``bytes``, with ``None`` for a member that is
            not there.

        Example:
            >>> client.zadd("leaderboard", {"ada": 120.5})
            1
            >>> client.zmscore("leaderboard", "ada", "nobody")
            [b'120.5', None]
        """
        return self.command("ZMSCORE", key, *members)

    def zpopmin(self, key: str, count: int | None = None) -> Any:
        """Take out the members with the lowest scores.

        Args:
            key: The sorted set.
            count: How many. Left out, one.

        Returns:
            A flat list: member, score, member, score. ``[]`` when it is empty.

        Example:
            Take the task that is due first, with the due time as the score:

            >>> client.zadd("due", {"call-ada": 1700.5, "call-bob": 1600.5})
            2
            >>> client.zpopmin("due")
            [b'call-bob', b'1600.5']
        """
        return self.command("ZPOPMIN", key, *([] if count is None else [count]))

    def zpopmax(self, key: str, count: int | None = None) -> Any:
        """Take out the members with the highest scores.

        Args:
            key: The sorted set.
            count: How many. Left out, one.

        Returns:
            A flat list: member, score, member, score. ``[]`` when it is empty.

        Example:
            >>> client.zadd("bids:lot-9", {"ada": 80.5, "bob": 95.5})
            2
            >>> client.zpopmax("bids:lot-9")
            [b'bob', b'95.5']
        """
        return self.command("ZPOPMAX", key, *([] if count is None else [count]))

    def zrandmember(self, key: str, *args: Any) -> Any:
        """Read random members of a sorted set and leave them in it.

        Args:
            key: The sorted set.
            *args: Nothing for one member, or a count, then ``"WITHSCORES"``. A negative
                count may repeat a member.

        Example:
            >>> client.zadd("photos", {"photo-1": 1})
            1
            >>> client.zrandmember("photos")
            b'photo-1'
        """
        return self.command("ZRANDMEMBER", key, *args)

    def zscan(self, key: str, cursor: int = 0, *args: Any) -> Any:
        """Walk through a large sorted set a page at a time.

        Args:
            key: The sorted set.
            cursor: ``0`` to start; after that, the cursor of the answer before,
                unchanged. It is ``bytes``.
            *args: ``"MATCH", pattern`` to filter members, ``"COUNT", n`` for the page
                size.

        Returns:
            ``[next_cursor, [member, score, ...]]``. The walk is over when the cursor is
            ``b'0'``.

        Example:
            >>> client.zadd("leaderboard", {"team-a:ada": 1.5, "team-b:bob": 2.5})
            2
            >>> cursor, items = client.zscan("leaderboard", 0, "MATCH", "team-a:*")
            >>> items
            [b'team-a:ada', b'1.5']
        """
        return self.command("ZSCAN", key, cursor, *args)

    def zrangebyscore(self, key: str, min: Any, max: Any, *args: Any) -> Any:
        """Read the members whose score lies in a range, lowest first.

        Args:
            key: The sorted set.
            min: Lowest score, included. ``"-inf"`` for no limit, ``"(5"`` for more
                than 5.
            max: Highest score, included. ``"+inf"`` for no limit, ``"(9"`` for less
                than 9.
            *args: ``"WITHSCORES"`` to get the scores too, and ``"LIMIT", offset, count``
                for a page.

        Returns:
            The members as ``bytes``.

        Example:
            List the readings between two times, with the time as the score:

            >>> client.zadd("sensor:7", {"a:20.1C": 1000, "b:20.4C": 1060, "c:21C": 1120})
            3
            >>> client.zrangebyscore("sensor:7", 1000, "(1120")
            [b'a:20.1C', b'b:20.4C']
        """
        return self.command("ZRANGEBYSCORE", key, min, max, *args)

    def zrevrangebyscore(self, key: str, max: Any, min: Any, *args: Any) -> Any:
        """Read the members whose score lies in a range, highest first.

        Mind the order: ``max`` comes before ``min``.

        Args:
            key: The sorted set.
            max: Highest score, included. ``"+inf"`` for no limit.
            min: Lowest score, included. ``"-inf"`` for no limit.
            *args: ``"WITHSCORES"`` to get the scores too, and ``"LIMIT", offset, count``
                for a page.

        Returns:
            The members as ``bytes``.

        Example:
            >>> client.zadd("exam", {"ada": 91, "bob": 48, "eve": 60})
            3
            >>> client.zrevrangebyscore("exam", "+inf", 50)
            [b'ada', b'eve']
        """
        return self.command("ZREVRANGEBYSCORE", key, max, min, *args)

    def setbit(self, key: str, offset: int, value: int) -> int:
        """Set one bit of a value, to keep a yes or no for each of many numbered things.

        A million users take 125 kB. The value grows to reach ``offset``, so do not use
        very large random numbers as offsets.

        Args:
            key: The key that holds the bits.
            offset: Which bit, counted from 0.
            value: ``1`` or ``0``.

        Returns:
            The bit's old value.

        Example:
            Note that user 42 was active today:

            >>> client.setbit("active:2026-12-24", 42, 1)
            0
            >>> client.setbit("active:2026-12-24", 42, 1)
            1
        """
        return int(self.command("SETBIT", key, offset, value))

    def getbit(self, key: str, offset: int) -> int:
        """Read one bit of a value.

        Returns:
            ``1`` or ``0``. A bit past the end, or of a missing key, is ``0``.

        Example:
            >>> client.setbit("active:2026-12-24", 42, 1)
            0
            >>> client.getbit("active:2026-12-24", 42)
            1
        """
        return int(self.command("GETBIT", key, offset))

    def bitcount(self, key: str, *args: Any) -> int:
        """Count the bits that are set.

        Args:
            key: The key that holds the bits.
            *args: Nothing for all of it, or a first and last byte, then ``"BIT"`` when
                the two numbers count bits.

        Example:
            Count today's active users:

            >>> client.setbit("active:2026-12-24", 7, 1)
            0
            >>> client.setbit("active:2026-12-24", 42, 1)
            0
            >>> client.bitcount("active:2026-12-24")
            2
        """
        return int(self.command("BITCOUNT", key, *args))

    def bitpos(self, key: str, bit: int, *args: Any) -> int:
        """Find the first bit that is set, or the first that is not.

        Args:
            key: The key that holds the bits.
            bit: ``1`` or ``0``, the value to look for.
            *args: Optionally a first and last byte to look in, then ``"BIT"`` when the
                two numbers count bits.

        Returns:
            The bit's position, or ``-1`` when there is none.

        Example:
            Find the first free seat in a row of seats, where 1 means taken:

            >>> client.setbit("row-1", 0, 1)
            0
            >>> client.setbit("row-1", 1, 1)
            0
            >>> client.bitpos("row-1", 0)
            2
        """
        return int(self.command("BITPOS", key, bit, *args))

    def bitop(self, operation: str, destkey: str, *keys: str) -> int:
        """Combine the bits of several keys and store the result.

        Args:
            operation: ``"AND"``, ``"OR"``, ``"XOR"``, or ``"NOT"`` with one key.
            destkey: Where to store the result.
            *keys: The keys to combine. All keys, the destination too, must belong to
                one hash slot.

        Returns:
            The length of the result in bytes.

        Example:
            Count users who were active on both days:

            >>> client.setbit("{active}:mon", 7, 1)
            0
            >>> client.setbit("{active}:tue", 7, 1)
            0
            >>> client.bitop("AND", "{active}:both", "{active}:mon", "{active}:tue")
            1
            >>> client.bitcount("{active}:both")
            1
        """
        return int(self.command("BITOP", operation, destkey, *keys))

    def pfadd(self, key: str, *elements: Any) -> int:
        """Add elements to a HyperLogLog: a counter of different things in 16 kB.

        It estimates how many different elements it saw, within about 1 %, and never needs
        more memory. It cannot list them; use ``sadd`` when you need that.

        Returns:
            ``1`` when the estimate may have changed, else ``0``.

        Example:
            >>> client.pfadd("unique-ips:2026-12-24", "203.0.113.5", "203.0.113.9")
            1
            >>> client.pfcount("unique-ips:2026-12-24")
            2
        """
        return int(self.command("PFADD", key, *elements))

    def pfcount(self, *keys: str) -> int:
        """Estimate how many different elements one or more HyperLogLogs saw.

        Args:
            *keys: The keys. For several, an element seen by two counts once.

        Returns:
            The estimate, or ``0`` when none of the keys exists.

        Example:
            >>> client.pfadd("{ips}:mon", "203.0.113.5")
            1
            >>> client.pfadd("{ips}:tue", "203.0.113.5", "203.0.113.9")
            1
            >>> client.pfcount("{ips}:mon", "{ips}:tue")
            2
        """
        return int(self.command("PFCOUNT", *keys))

    def pfmerge(self, destkey: str, *sourcekeys: str) -> Any:
        """Join several HyperLogLogs into one.

        Args:
            destkey: Where to store the result. What it held is part of the result.
            *sourcekeys: The keys to join. All keys must belong to one hash slot.

        Example:
            >>> client.pfadd("{ips}:mon", "203.0.113.5")
            1
            >>> client.pfadd("{ips}:tue", "203.0.113.9")
            1
            >>> client.pfmerge("{ips}:week", "{ips}:mon", "{ips}:tue")
            b'OK'
            >>> client.pfcount("{ips}:week")
            2
        """
        return self.command("PFMERGE", destkey, *sourcekeys)

    def geoadd(self, key: str, *longitude_latitude_member: Any) -> int:
        """Store places by longitude and latitude, to search them by distance.

        Args:
            key: The collection of places. It is a sorted set, so ``zrem`` removes a
                place.
            *longitude_latitude_member: Longitude, latitude, name, and again for more
                places. Longitude comes first.

        Returns:
            How many places are new.

        Example:
            >>> client.geoadd("shops", 2.3522, 48.8566, "paris", 4.8357, 45.7640, "lyon")
            2
        """
        return int(self.command("GEOADD", key, *longitude_latitude_member))

    def geopos(self, key: str, *members: Any) -> Any:
        """Read where places are.

        Returns:
            ``[longitude, latitude]`` as text in ``bytes`` for each, ``None`` for a place
            that is not stored. The numbers differ from the ones stored by less than a
            metre.

        Example:
            >>> client.geoadd("shops", 2.3522, 48.8566, "paris")
            1
            >>> [[lon, lat]] = client.geopos("shops", "paris")
            >>> round(float(lon), 3), round(float(lat), 3)
            (2.352, 48.857)
        """
        return self.command("GEOPOS", key, *members)

    def geodist(self, key: str, member1: Any, member2: Any, unit: str | None = None) -> Any:
        """Get the distance between two places in a straight line.

        Args:
            key: The collection of places.
            member1: One place.
            member2: The other place.
            unit: ``"m"``, ``"km"``, ``"ft"`` or ``"mi"``. Left out, metres.

        Returns:
            The distance as text in ``bytes``, or ``None`` when a place is not stored.

        Example:
            >>> client.geoadd("shops", 2.3522, 48.8566, "paris", 4.8357, 45.7640, "lyon")
            2
            >>> round(float(client.geodist("shops", "paris", "lyon", "km")))
            392
        """
        return self.command("GEODIST", key, member1, member2, *([] if unit is None else [unit]))

    def geohash(self, key: str, *members: Any) -> Any:
        """Get the standard geohash text of places, for use in other map tools.

        Places near each other mostly have hashes that start the same.

        Returns:
            11 characters as ``bytes`` for each, ``None`` for a place that is not stored.

        Example:
            >>> client.geoadd("shops", 2.3522, 48.8566, "paris")
            1
            >>> client.geohash("shops", "paris")
            [b'u09tvw0f64h']
        """
        return self.command("GEOHASH", key, *members)

    def geosearch(self, key: str, *args: Any) -> Any:
        """Find the places near a point.

        Args:
            key: The collection of places.
            *args: Where from: ``"FROMLONLAT", longitude, latitude`` or
                ``"FROMMEMBER", place``. How far: ``"BYRADIUS", number, unit`` or
                ``"BYBOX", width, height, unit``. Then optionally ``"ASC"`` or
                ``"DESC"`` by distance, ``"COUNT", n``, and ``"WITHDIST"`` or
                ``"WITHCOORD"`` for more detail.

        Returns:
            The names as ``bytes``. With ``WITHDIST`` or ``WITHCOORD``, a list for each
            place that starts with its name.

        Example:
            Find shops within 50 km of a customer in Versailles:

            >>> client.geoadd("shops", 2.3522, 48.8566, "paris", 4.8357, 45.7640, "lyon")
            2
            >>> client.geosearch(
            ...     "shops", "FROMLONLAT", 2.1301, 48.8014, "BYRADIUS", 50, "km", "ASC"
            ... )
            [b'paris']
        """
        return self.command("GEOSEARCH", key, *args)

    def geosearchstore(self, destination: str, source: str, *args: Any) -> Any:
        """Store the result of ``geosearch`` as a new collection.

        Args:
            destination: Where to store the places found. What it held is replaced.
            source: The collection to search. Both keys must belong to one hash slot.
            *args: The arguments of ``geosearch``, then optionally ``"STOREDIST"`` to use
                the distance as the score.

        Returns:
            How many places were stored.

        Example:
            >>> client.geoadd("{shops}:all", 2.3522, 48.8566, "paris", 4.8357, 45.7640, "lyon")
            2
            >>> client.geosearchstore(
            ...     "{shops}:near", "{shops}:all", "FROMMEMBER", "paris", "BYRADIUS", 50, "km"
            ... )
            1
        """
        return self.command("GEOSEARCHSTORE", destination, source, *args)

    def xadd(
        self,
        key: str,
        fields: dict[str, Any],
        *,
        id: str = "*",
        encode: bool = True,
        maxlen: Any | None = None,
        minid: Any | None = None,
        nomkstream: bool = False,
        approximate: bool = False,
    ) -> Any:
        """Add an entry to a stream: a log that many programs read, each at its own pace.

        Entries stay after they are read, until you trim the stream. For work that one
        worker must finish use a queue of Flows.

        Args:
            key: The stream. It is created when it does not exist.
            fields: The entry's fields and values.
            id: ``"*"`` lets the server make an id from the time. An id of your own must
                be greater than the last one.
            encode: Run the client's codec on the values. Reads return the stored bytes.
            maxlen: Keep only this many of the newest entries.
            minid: Drop entries with an id lower than this one. Give ``maxlen`` or
                ``minid``, not both.
            nomkstream: Do not create a missing stream.
            approximate: Allow the server to keep a few more entries than asked.

        Returns:
            The new entry's id as ``bytes``, or ``None`` when ``nomkstream`` stopped it.

        Raises:
            ValueError: ``maxlen`` and ``minid`` were given together, or
                ``approximate`` without either.

        Example:
            >>> first = client.xadd("audit", {"user": "ada", "action": "login"}, maxlen=1000)
            >>> client.xlen("audit")
            1
        """
        encode = validate_bool(encode, name="encode")
        nomkstream = validate_bool(nomkstream, name="nomkstream")
        approximate = validate_bool(approximate, name="approximate")
        if maxlen is not None and minid is not None:
            raise ValueError("xadd accepts exactly one of maxlen or minid")
        if approximate and maxlen is None and minid is None:
            raise ValueError("xadd approximate requires maxlen or minid")
        args: builtins.list[Any] = ["XADD", key]
        if nomkstream:
            args.append("NOMKSTREAM")
        if maxlen is not None:
            args.extend(["MAXLEN", *(["~"] if approximate else []), maxlen])
        if minid is not None:
            args.extend(["MINID", *(["~"] if approximate else []), minid])
        args.append(id)
        for field, value in fields.items():
            args.extend([field, self.codec.encode(value) if encode else value])
        return self.command(*args)

    def xlen(self, key: str) -> int:
        """Count the entries of a stream.

        Returns:
            The count, or ``0`` when the stream does not exist.

        Example:
            >>> client.xadd("audit", {"action": "login"}, id="1-1")
            b'1-1'
            >>> client.xlen("audit")
            1
        """
        return int(self.command("XLEN", key))

    def xrange(self, key: str, start: str = "-", end: str = "+", *args: Any) -> Any:
        """Read entries of a stream, oldest first.

        Args:
            key: The stream.
            start: First id, included. ``"-"`` is the oldest entry.
            end: Last id, included. ``"+"`` is the newest entry. An id may be only a time
                in milliseconds.
            *args: ``"COUNT", n`` for at most n entries.

        Returns:
            A list per entry: its id, then field, value, field, value, all as ``bytes``.

        Example:
            >>> client.xadd("audit", {"user": "ada", "action": "login"}, id="1-1")
            b'1-1'
            >>> client.xrange("audit")
            [[b'1-1', b'user', b'ada', b'action', b'login']]
        """
        return self.command("XRANGE", key, start, end, *args)

    def xrevrange(self, key: str, end: str = "+", start: str = "-", *args: Any) -> Any:
        """Read entries of a stream, newest first.

        Mind the order: ``end`` comes before ``start``.

        Args:
            key: The stream.
            end: Newest id, included. ``"+"`` is the newest entry.
            start: Oldest id, included. ``"-"`` is the oldest entry.
            *args: ``"COUNT", n`` for at most n entries.

        Example:
            Show the last event only:

            >>> client.xadd("audit", {"action": "login"}, id="1-1")
            b'1-1'
            >>> client.xadd("audit", {"action": "logout"}, id="2-1")
            b'2-1'
            >>> client.xrevrange("audit", "+", "-", "COUNT", 1)
            [[b'2-1', b'action', b'logout']]
        """
        return self.command("XREVRANGE", key, end, start, *args)

    def xread(
        self, streams: dict[str, str], *, count: int | None = None, block_ms: int | None = None
    ) -> Any:
        """Read the entries after a given one, from one or more streams, and wait for new ones.

        You keep the last id yourself. To share the reading between programs, with the
        position kept by the server, use ``xreadgroup``.

        Args:
            streams: Each stream and the last id you have seen; ``"0"`` reads from the
                start. To begin at the newest entry use the ``last-generated-id`` of
                ``xinfo``. ``"$"`` means the same, but FerricStore up to 0.12.26 does not wake a
                reader that waits with it.
            count: The most entries to return per stream.
            block_ms: How long to wait when there is nothing new; ``0`` waits without
                end. Left out, the call answers at once. Any other number must be lower
                than the client's own ``timeout``, which is in seconds.

        Returns:
            ``[stream, entries]`` for each stream that has some, or nothing (``[]`` or
            ``None``) when there are none.

        Example:
            >>> client.xadd("orders-log", {"order": "1001"}, id="1-1")
            b'1-1'
            >>> client.xread({"orders-log": "0"}, count=10)
            [[b'orders-log', [[b'1-1', b'order', b'1001']]]]
        """
        return self.command(*_xread_args("XREAD", streams, count=count, block_ms=block_ms))

    def xtrim(self, key: str, *args: Any) -> Any:
        """Drop old entries of a stream.

        Args:
            key: The stream.
            *args: ``"MAXLEN", n`` to keep the n newest entries, or ``"MINID", id`` to
                drop those before an id.

        Returns:
            How many entries were dropped.

        Example:
            >>> for n in range(1, 4):
            ...     entry = client.xadd("audit", {"n": str(n)}, id=f"{n}-1")
            >>> client.xtrim("audit", "MAXLEN", 1)
            2
        """
        return self.command("XTRIM", key, *args)

    def xdel(self, key: str, *ids: str) -> int:
        """Delete single entries of a stream, for example one that holds personal data.

        Returns:
            How many of the entries existed.

        Example:
            >>> client.xadd("audit", {"action": "login"}, id="1-1")
            b'1-1'
            >>> client.xdel("audit", "1-1")
            1
        """
        return int(self.command("XDEL", key, *ids))

    def xinfo(self, subcommand: str, key: str, *args: Any) -> Any:
        """Get facts about a stream, such as its length and its first and last entry.

        Args:
            subcommand: ``"STREAM"``, or ``"GROUPS"`` for its consumer groups.
            key: The stream.
            *args: More arguments, passed on to the server.

        Returns:
            A map of names and values.

        Example:
            >>> client.xadd("audit", {"action": "login"}, id="1-1")
            b'1-1'
            >>> client.xinfo("STREAM", "audit")[b"length"]
            1
        """
        return self.command("XINFO", subcommand, key, *args)

    def xgroup(self, subcommand: str, key: str, group: str, *args: Any) -> Any:
        """Create a consumer group, so several programs can share the reading of a stream.

        Args:
            subcommand: ``"CREATE"``. Others, such as ``"DESTROY"``, need a newer server
                whose cluster feature level was raised.
            key: The stream.
            group: The group's name.
            *args: Where it starts, ``"0"`` for the first entry or ``"$"`` for new ones
                only, then ``"MKSTREAM"`` to create a missing stream.

        Example:
            >>> client.xgroup("CREATE", "orders-log", "billing", "0", "MKSTREAM")
            b'OK'
        """
        return self.command("XGROUP", subcommand, key, group, *args)

    def xreadgroup(
        self,
        group: str,
        consumer: str,
        streams: dict[str, str],
        *,
        count: int | None = None,
        block_ms: int | None = None,
    ) -> Any:
        """Read a stream as one member of a group: each entry goes to one member only.

        The server remembers what each member received until it calls ``xack``. An entry
        is not given to another member by itself when one stops. If you need that, along
        with retries and states, use a queue of Flows.

        Args:
            group: The group, created with ``xgroup``.
            consumer: This member's name. Use a stable one per process.
            streams: Each stream and ``">"`` for entries nobody received yet, or ``"0"``
                for the ones this member received and has not acknowledged.
            count: The most entries to return.
            block_ms: How long to wait when there is nothing new; ``0`` waits without
                end. Left out, the call answers at once. Any other number must be lower
                than the client's own ``timeout``, which is in seconds.

        Returns:
            ``[stream, entries]`` for each stream that has some, or nothing (``[]`` or
            ``None``) when there are none.

        Example:
            >>> client.xgroup("CREATE", "orders-log", "billing", "0", "MKSTREAM")
            b'OK'
            >>> client.xadd("orders-log", {"order": "1001"}, id="1-1")
            b'1-1'
            >>> client.xreadgroup("billing", "worker-1", {"orders-log": ">"}, count=10)
            [[b'orders-log', [[b'1-1', b'order', b'1001']]]]
            >>> client.xack("orders-log", "billing", "1-1")
            1
        """
        return self.command(
            *_xread_args(
                "XREADGROUP",
                streams,
                count=count,
                block_ms=block_ms,
                group=group,
                consumer=consumer,
            )
        )

    def xack(self, key: str, group: str, *ids: str) -> int:
        """Tell a consumer group that entries were handled, so they are not pending any more.

        Args:
            key: The stream.
            group: The group.
            *ids: The entries' ids.

        Returns:
            How many of them were pending.

        Example:
            >>> client.xgroup("CREATE", "orders-log", "billing", "0", "MKSTREAM")
            b'OK'
            >>> client.xadd("orders-log", {"order": "1001"}, id="1-1")
            b'1-1'
            >>> received = client.xreadgroup("billing", "worker-1", {"orders-log": ">"})
            >>> client.xack("orders-log", "billing", "1-1")
            1
        """
        return int(self.command("XACK", key, group, *ids))

    def publish(self, channel: str, message: Any, *, encode: bool = True) -> int:
        """Send a message to everyone who listens to a channel at this moment.

        Nothing is stored: a program that is not connected never sees the message. For
        messages that must arrive use ``xadd`` or a queue of Flows.

        Args:
            channel: The channel's name. It needs no setup.
            message: The message.
            encode: Run the client's codec on it.

        Returns:
            How many subscribers it was sent to.

        Example:
            >>> client.publish("prices", "apple=3")
            0
        """
        return int(
            self.command("PUBLISH", channel, self.codec.encode(message) if encode else message)
        )

    def subscribe(self, *channels: str) -> Any:
        """Listen to channels on this client's connection.

        This is the raw command. Use ``client.pubsub_session()``: it takes a connection of
        its own and gives you the messages.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmation = session.subscribe("prices")
            >>> client.publish("prices", "apple=3")
            1
            >>> session.get_message(timeout=2).kind
            'message'
            >>> session.close()
        """
        return self.command("SUBSCRIBE", *channels)

    def unsubscribe(self, *channels: str) -> Any:
        """Stop listening to channels on this client's connection.

        This is the raw command; use the method of ``client.pubsub_session()``.

        Args:
            *channels: The channels to leave, or none for all of them.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmation = session.subscribe("prices")
            >>> confirmation = session.unsubscribe("prices")
            >>> client.publish("prices", "apple=3")
            0
            >>> session.close()
        """
        return self.command("UNSUBSCRIBE", *channels)

    def psubscribe(self, *patterns: str) -> Any:
        """Listen to every channel whose name matches a pattern, on this client's connection.

        This is the raw command; use the method of ``client.pubsub_session()``.

        Args:
            *patterns: Patterns such as ``prices:*``, where ``*`` stands for any text.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmation = session.psubscribe("prices:*")
            >>> client.publish("prices:fruit", "apple=3")
            1
            >>> session.get_message(timeout=2).channel
            'prices:fruit'
            >>> session.close()
        """
        return self.command("PSUBSCRIBE", *patterns)

    def punsubscribe(self, *patterns: str) -> Any:
        """Stop listening to patterns on this client's connection.

        This is the raw command; use the method of ``client.pubsub_session()``.

        Args:
            *patterns: The patterns to leave, or none for all of them.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmation = session.psubscribe("prices:*")
            >>> confirmation = session.punsubscribe("prices:*")
            >>> client.publish("prices:fruit", "apple=3")
            0
            >>> session.close()
        """
        return self.command("PUNSUBSCRIBE", *patterns)

    def spublish(self, channel: str, message: Any, *, encode: bool = True) -> int:
        """Send a message to a sharded channel, which only one part of a cluster handles.

        Use it in place of ``publish`` when a cluster carries very many messages. Only
        listeners that used ``ssubscribe`` receive it.

        Args:
            channel: The channel's name. Its hash slot decides which shard handles it.
            message: The message.
            encode: Run the client's codec on it.

        Returns:
            How many subscribers it was sent to.

        Example:
            >>> client.spublish("game:81:moves", "e2e4")
            0
        """
        return int(
            self.command("SPUBLISH", channel, self.codec.encode(message) if encode else message)
        )

    def ssubscribe(self, *channels: str) -> Any:
        """Listen to sharded channels on this client's connection.

        This is the raw command; use the method of ``client.pubsub_session()``.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmation = session.ssubscribe("game:81:moves")
            >>> client.spublish("game:81:moves", "e2e4")
            1
            >>> session.close()
        """
        return self.command("SSUBSCRIBE", *channels)

    def sunsubscribe(self, *channels: str) -> Any:
        """Stop listening to sharded channels on this client's connection.

        This is the raw command; use the method of ``client.pubsub_session()``.

        Args:
            *channels: The channels to leave, or none for all of them.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmation = session.ssubscribe("game:81:moves")
            >>> confirmation = session.sunsubscribe("game:81:moves")
            >>> client.spublish("game:81:moves", "e2e4")
            0
            >>> session.close()
        """
        return self.command("SUNSUBSCRIBE", *channels)

    def pubsub(self, subcommand: str, *args: Any) -> Any:
        """Ask which channels have listeners, to find out why a message reaches nobody.

        Args:
            subcommand: ``"CHANNELS"``, with a pattern if you like; ``"NUMSUB"`` with
                channel names; or ``"NUMPAT"`` for the number of patterns.
            *args: The subcommand's arguments.

        Example:
            >>> client.pubsub("NUMSUB", "prices")
            [b'prices', 0]
        """
        return self.command("PUBSUB", subcommand, *args)

    def multi(self) -> Any:
        """Start a transaction on this client's connection.

        This is the raw command. A client made with ``from_url`` refuses it, because its
        requests may use different connections. Use ``client.transaction()``, which keeps
        one connection for the whole transaction.

        Inside a transaction every method answers ``QUEUED``. The real answers come from
        ``session.execute()``, and are in ``session.results`` after the block.

        Example:
            >>> session = client.transaction("{acct}:ada")
            >>> with session as tx:
            ...     queued = tx.command("DECRBY", "{acct}:ada", 30)
            ...     queued = tx.command("INCRBY", "{acct}:bob", 30)
            ...     results = session.execute()
            >>> results
            [-30, 30]
        """
        return self.command("MULTI")

    def transaction_exec(self) -> Any:
        """Run the commands queued since ``multi``, all together.

        This is the raw command; ``client.transaction()`` sends it for you when its block
        ends.

        Returns:
            One result per command, or ``None`` when a watched key had changed and nothing
            was done. All keys must belong to one hash slot.

        Example:
            >>> session = client.transaction("{order:7}")
            >>> with session as tx:
            ...     queued = tx.command("SET", "{order:7}:status", "paid")
            ...     queued = tx.command("INCR", "{order:7}:version")
            ...     results = session.execute()
            >>> results
            [b'OK', 1]
        """
        return self.command("EXEC")

    def discard(self) -> Any:
        """Throw away the commands queued since ``multi`` and end the transaction.

        This is the raw command; ``client.transaction()`` sends it for you when its block
        raises an exception.

        Example:
            >>> try:
            ...     with client.transaction("{order:7}") as tx:
            ...         queued = tx.command("SET", "{order:7}:status", "paid")
            ...         raise RuntimeError("card refused")
            ... except RuntimeError:
            ...     print(client.kv_get("{order:7}:status"))
            None
        """
        return self.command("DISCARD")

    def watch(self, *keys: str) -> Any:
        """Make the next transaction fail when one of these keys changes before it runs.

        This is the raw command; pass ``watch=[...]`` to ``client.transaction()``. The
        watching starts when its block is entered, so a change made before that is not
        noticed.

        Example:
            >>> client.kv_set("{stock}:sku-1", "5")
            b'OK'
            >>> session = client.transaction(watch=["{stock}:sku-1"])
            >>> with session as tx:
            ...     queued = tx.command("DECR", "{stock}:sku-1")
            ...     changed_by_another = client.kv_set("{stock}:sku-1", "0")
            ...     print(session.execute())
            None
        """
        return self.command("WATCH", *keys)

    def unwatch(self) -> Any:
        """Forget the keys given to ``watch`` on this connection.

        This is the raw command; ``client.transaction()`` cleans up for you.

        Example:
            >>> with client.transaction(watch=["{stock}:sku-1"]) as tx:
            ...     queued = tx.command("SET", "{stock}:sku-1", "5")
        """
        return self.command("UNWATCH")

    def bf_reserve(self, key: str, error_rate: float, capacity: int, *args: Any) -> Any:
        """Create a Bloom filter: a small memory of what it has seen, that may err one way.

        It can say "seen" for something new, as often as ``error_rate`` allows, but it
        never forgets something it saw. A set never errs and takes far more memory. Items
        cannot be removed; ``cf_reserve`` makes a filter that can.

        Args:
            key: The filter.
            error_rate: The share of wrong "seen" answers you accept, such as ``0.01``.
            capacity: How many items you expect. Past it, wrong answers become more
                frequent, because the filter does not grow.
            *args: More arguments, passed on to the server.

        Raises:
            FerricStoreError: The key exists already.

        Example:
            >>> client.bf_reserve("seen-urls", 0.001, 1_000_000)
            b'OK'
        """
        return self.command("BF.RESERVE", key, error_rate, capacity, *args)

    def bf_add(self, key: str, item: Any) -> int:
        """Add an item to a Bloom filter.

        A missing filter is created with an error rate of 1 % for 100 items, which is too
        small for most uses. Create it with ``bf_reserve`` first.

        Returns:
            ``1`` when the item is new, ``0`` when it was probably there.

        Example:
            Crawl each page once:

            >>> client.bf_add("seen-urls", "https://example.com/a")
            1
            >>> client.bf_add("seen-urls", "https://example.com/a")
            0
        """
        return int(self.command("BF.ADD", key, item))

    def bf_madd(self, key: str, *items: Any) -> Any:
        """Add several items to a Bloom filter in one request.

        Returns:
            ``1`` for each new item, ``0`` for each that was probably there.

        Example:
            >>> client.bf_madd("seen-urls", "https://example.com/a", "https://example.com/b")
            [1, 1]
        """
        return self.command("BF.MADD", key, *items)

    def bf_exists(self, key: str, item: Any) -> int:
        """Ask a Bloom filter whether it has seen an item.

        Returns:
            ``0`` when it certainly has not, ``1`` when it probably has. ``0`` when the
            filter does not exist.

        Example:
            >>> client.bf_add("used-passwords:42", "hash-1")
            1
            >>> client.bf_exists("used-passwords:42", "hash-1")
            1
            >>> client.bf_exists("used-passwords:42", "hash-2")
            0
        """
        return int(self.command("BF.EXISTS", key, item))

    def bf_mexists(self, key: str, *items: Any) -> Any:
        """Ask a Bloom filter about several items in one request.

        Returns:
            ``0`` or ``1`` for each, in the order asked.

        Example:
            >>> client.bf_add("seen-urls", "https://example.com/a")
            1
            >>> client.bf_mexists("seen-urls", "https://example.com/a", "https://example.com/z")
            [1, 0]
        """
        return self.command("BF.MEXISTS", key, *items)

    def bf_card(self, key: str) -> int:
        """Count the items added to a Bloom filter, to see when it gets full.

        Returns:
            The count, or ``0`` when the filter does not exist.

        Example:
            >>> client.bf_madd("seen-urls", "https://example.com/a", "https://example.com/b")
            [1, 1]
            >>> client.bf_card("seen-urls")
            2
        """
        return int(self.command("BF.CARD", key))

    def bf_info(self, key: str) -> Any:
        """Get a Bloom filter's capacity, size and number of items.

        Returns:
            A flat list: name, value, name, value.

        Example:
            >>> client.bf_add("seen-urls", "https://example.com/a")
            1
            >>> info = client.bf_info("seen-urls")
            >>> dict(zip(info[::2], info[1::2]))[b"Number of items inserted"]
            1
        """
        return self.command("BF.INFO", key)

    def cf_reserve(self, key: str, capacity: int, *args: Any) -> Any:
        """Create a cuckoo filter: like a Bloom filter, but items can be removed.

        Args:
            key: The filter.
            capacity: How many items it should hold. It does not grow.
            *args: More arguments, passed on to the server.

        Raises:
            FerricStoreError: The key exists already.

        Example:
            >>> client.cf_reserve("active-sessions", 100_000)
            b'OK'
        """
        return self.command("CF.RESERVE", key, capacity, *args)

    def cf_add(self, key: str, item: Any) -> int:
        """Add an item to a cuckoo filter, even when it is there already.

        Adding an item twice stores it twice, and it then has to be removed twice. Use
        ``cf_addnx`` to avoid that. A missing filter is created for 1,024 items.

        Returns:
            ``1``.

        Raises:
            FerricStoreError: The filter is full.

        Example:
            >>> client.cf_add("active-sessions", "81f2")
            1
        """
        return int(self.command("CF.ADD", key, item))

    def cf_addnx(self, key: str, item: Any) -> int:
        """Add an item to a cuckoo filter, only when it does not seem to be there.

        Returns:
            ``1`` when it was added, ``0`` when it was probably there.

        Raises:
            FerricStoreError: The filter is full.

        Example:
            >>> client.cf_addnx("active-sessions", "81f2")
            1
            >>> client.cf_addnx("active-sessions", "81f2")
            0
        """
        return int(self.command("CF.ADDNX", key, item))

    def cf_del(self, key: str, item: Any) -> int:
        """Remove one copy of an item from a cuckoo filter.

        Remove only items you added. Removing another one can take out an item that looks
        the same to the filter.

        Returns:
            ``1`` when something was removed, else ``0``.

        Example:
            >>> client.cf_add("active-sessions", "81f2")
            1
            >>> client.cf_del("active-sessions", "81f2")
            1
            >>> client.cf_exists("active-sessions", "81f2")
            0
        """
        return int(self.command("CF.DEL", key, item))

    def cf_exists(self, key: str, item: Any) -> int:
        """Ask a cuckoo filter whether it holds an item.

        Returns:
            ``0`` when it certainly does not, ``1`` when it probably does.

        Example:
            >>> client.cf_add("active-sessions", "81f2")
            1
            >>> client.cf_exists("active-sessions", "81f2")
            1
        """
        return int(self.command("CF.EXISTS", key, item))

    def cf_mexists(self, key: str, *items: Any) -> Any:
        """Ask a cuckoo filter about several items in one request.

        Returns:
            ``0`` or ``1`` for each, in the order asked.

        Example:
            >>> client.cf_add("active-sessions", "81f2")
            1
            >>> client.cf_mexists("active-sessions", "81f2", "ffff")
            [1, 0]
        """
        return self.command("CF.MEXISTS", key, *items)

    def cf_count(self, key: str, item: Any) -> int:
        """Estimate how many copies of an item a cuckoo filter holds.

        Returns:
            The estimate. It is never too low.

        Example:
            >>> client.cf_add("active-sessions", "81f2")
            1
            >>> client.cf_add("active-sessions", "81f2")
            1
            >>> client.cf_count("active-sessions", "81f2")
            2
        """
        return int(self.command("CF.COUNT", key, item))

    def cf_info(self, key: str) -> Any:
        """Get a cuckoo filter's size and number of items.

        Returns:
            A flat list: name, value, name, value.

        Example:
            >>> client.cf_add("active-sessions", "81f2")
            1
            >>> info = client.cf_info("active-sessions")
            >>> dict(zip(info[::2], info[1::2]))[b"Number of items inserted"]
            1
        """
        return self.command("CF.INFO", key)

    def cms_initbydim(self, key: str, width: int, depth: int) -> Any:
        """Create a count-min sketch with a given size: many counters in little memory.

        It counts how often each of very many items was seen. A count may be too high,
        never too low. ``cms_initbyprob`` works the size out for you.

        Args:
            key: The sketch.
            width: Counters per row. More make the counts closer.
            depth: Rows. More make a wrong count rarer.

        Example:
            >>> client.cms_initbydim("searches", 2000, 5)
            b'OK'
        """
        return self.command("CMS.INITBYDIM", key, width, depth)

    def cms_initbyprob(self, key: str, error: float, probability: float) -> Any:
        """Create a count-min sketch from the error you accept.

        Args:
            key: The sketch.
            error: How far a count may be off, as a share of all counts together, such as
                ``0.001``.
            probability: How often it may be off by more than that, such as ``0.01``.

        Example:
            >>> client.cms_initbyprob("searches", 0.001, 0.01)
            b'OK'
        """
        return self.command("CMS.INITBYPROB", key, error, probability)

    def cms_incrby(self, key: str, *item_increment_pairs: Any) -> Any:
        """Add to the counts of items in a count-min sketch.

        Args:
            key: The sketch. Create it first.
            *item_increment_pairs: Item, amount, item, amount. Amounts are 1 or more.

        Returns:
            The new estimated count of each item.

        Example:
            >>> client.cms_initbyprob("searches", 0.001, 0.01)
            b'OK'
            >>> client.cms_incrby("searches", "red shoes", 1, "tent", 3)
            [1, 3]
        """
        return self.command("CMS.INCRBY", key, *item_increment_pairs)

    def cms_query(self, key: str, *items: Any) -> Any:
        """Read the estimated counts of items in a count-min sketch.

        Returns:
            One count per item, never too low.

        Example:
            >>> client.cms_initbyprob("searches", 0.001, 0.01)
            b'OK'
            >>> client.cms_incrby("searches", "tent", 3)
            [3]
            >>> client.cms_query("searches", "tent", "sofa")
            [3, 0]
        """
        return self.command("CMS.QUERY", key, *items)

    def cms_merge(self, dest: str, *args: Any) -> Any:
        """Add several count-min sketches together, such as one per hour into one per day.

        Args:
            dest: Where to store the result. It is created when it does not exist.
            *args: The number of sketches, their keys, then optionally ``"WEIGHTS"`` and
                one number per sketch to multiply its counts. All must have the same
                width and depth.

        Example:
            >>> client.cms_initbydim("{q}:10h", 2000, 5)
            b'OK'
            >>> client.cms_initbydim("{q}:11h", 2000, 5)
            b'OK'
            >>> client.cms_incrby("{q}:10h", "tent", 3)
            [3]
            >>> client.cms_incrby("{q}:11h", "tent", 4)
            [4]
            >>> client.cms_merge("{q}:day", 2, "{q}:10h", "{q}:11h")
            b'OK'
            >>> client.cms_query("{q}:day", "tent")
            [7]
        """
        return self.command("CMS.MERGE", dest, *args)

    def cms_info(self, key: str) -> Any:
        """Get a count-min sketch's width, depth and total count.

        Returns:
            A flat list: name, value, name, value.

        Example:
            >>> client.cms_initbydim("searches", 2000, 5)
            b'OK'
            >>> client.cms_info("searches")
            [b'width', 2000, b'depth', 5, b'count', 0]
        """
        return self.command("CMS.INFO", key)

    def topk_reserve(
        self,
        key: str,
        k: int,
        *,
        width: int | None = None,
        depth: int | None = None,
    ) -> Any:
        """Create a list that finds the k most frequent items on its own.

        It keeps only the leaders, in little memory, and its counts are estimates. For
        exact ranking of a moderate number of items use ``zincrby``.

        Args:
            key: The list.
            k: How many leaders to keep.
            width: Counters per row. The server's default is 8, which is small: give a
                few times ``k`` or more when many different items come in.
            depth: Rows, 7 by default. Give ``width`` and ``depth`` together or neither.

        Raises:
            ValueError: Only one of ``width`` and ``depth`` was given.

        Example:
            >>> client.topk_reserve("top-products", 10, width=2000, depth=7)
            b'OK'
        """
        k = validate_positive_int(k, name="k")
        if (width is None) != (depth is None):
            raise ValueError("TOPK.RESERVE width and depth must be provided together")
        if width is None:
            return self.command("TOPK.RESERVE", key, k)
        return self.command(
            "TOPK.RESERVE",
            key,
            k,
            validate_positive_int(width, name="width"),
            validate_positive_int(depth, name="depth"),
        )

    def topk_add(self, key: str, *items: Any) -> Any:
        """Count one occurrence of each item in a top-k list.

        Args:
            key: The list, created with ``topk_reserve``.
            *items: The items seen.

        Returns:
            For each item, the leader it pushed out, or ``None``.

        Example:
            >>> client.topk_reserve("top-products", 2, width=50, depth=5)
            b'OK'
            >>> client.topk_add("top-products", "tent", "sofa", "tent")
            [None, None, None]
            >>> client.topk_list("top-products")
            [b'tent', b'sofa']
        """
        return self.command("TOPK.ADD", key, *items)

    def topk_incrby(self, key: str, *item_increment_pairs: Any) -> Any:
        """Count many occurrences of items in a top-k list at once.

        Args:
            key: The list.
            *item_increment_pairs: Item, amount, item, amount.

        Returns:
            For each item, the leader it pushed out, or ``None``.

        Example:
            >>> client.topk_reserve("top-products", 2, width=50, depth=5)
            b'OK'
            >>> client.topk_incrby("top-products", "tent", 12, "sofa", 5)
            [None, None]
        """
        return self.command("TOPK.INCRBY", key, *item_increment_pairs)

    def topk_query(self, key: str, *items: Any) -> Any:
        """Check which items are among the leaders of a top-k list.

        Returns:
            ``1`` or ``0`` for each, in the order asked.

        Example:
            >>> client.topk_reserve("top-products", 2, width=50, depth=5)
            b'OK'
            >>> client.topk_add("top-products", "tent")
            [None]
            >>> client.topk_query("top-products", "tent", "sofa")
            [1, 0]
        """
        return self.command("TOPK.QUERY", key, *items)

    def topk_list(self, key: str, *args: Any) -> Any:
        """Read the leaders of a top-k list, most frequent first.

        Args:
            key: The list.
            *args: ``"WITHCOUNT"`` to get the estimated counts too, as a flat list.

        Example:
            >>> client.topk_reserve("top-products", 2, width=50, depth=5)
            b'OK'
            >>> client.topk_incrby("top-products", "tent", 12, "sofa", 5)
            [None, None]
            >>> client.topk_list("top-products", "WITHCOUNT")
            [b'tent', 12, b'sofa', 5]
        """
        return self.command("TOPK.LIST", key, *args)

    def topk_count(self, key: str, *items: Any) -> Any:
        """Read the estimated counts of items in a top-k list.

        Returns:
            One count per item.

        Example:
            >>> client.topk_reserve("top-products", 2, width=50, depth=5)
            b'OK'
            >>> client.topk_incrby("top-products", "tent", 12)
            [None]
            >>> client.topk_count("top-products", "tent")
            [12]
        """
        return self.command("TOPK.COUNT", key, *items)

    def topk_info(self, key: str) -> Any:
        """Get the size a top-k list was created with.

        Returns:
            A flat list: name, value, name, value.

        Example:
            >>> client.topk_reserve("top-products", 10, width=2000, depth=7)
            b'OK'
            >>> client.topk_info("top-products")
            [b'k', 10, b'width', 2000, b'depth', 7]
        """
        return self.command("TOPK.INFO", key)

    def tdigest_create(self, key: str, *args: Any) -> Any:
        """Create a t-digest: a small summary of many numbers that answers for percentiles.

        Use it for response times, prices or sizes, when keeping every number would take
        too much memory. Answers are estimates, best near the ends, such as the 99th
        percentile.

        Args:
            key: The digest.
            *args: ``"COMPRESSION", n`` for precision, 100 when left out. More is closer
                and takes more memory.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
        """
        return self.command("TDIGEST.CREATE", key, *args)

    def tdigest_add(self, key: str, *values: float) -> Any:
        """Add numbers to a t-digest.

        Args:
            key: The digest. Create it first.
            *values: The numbers.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_add("latency:checkout", 12, 15, 11, 240)
            b'OK'
        """
        return self.command("TDIGEST.ADD", key, *values)

    def tdigest_reset(self, key: str) -> Any:
        """Empty a t-digest and keep its settings, for example at the start of an hour.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_reset("latency:checkout")
            b'OK'
        """
        return self.command("TDIGEST.RESET", key)

    def tdigest_quantile(self, key: str, *quantiles: float) -> Any:
        """Get the value that a share of the numbers lies below: the percentile.

        Args:
            key: The digest.
            *quantiles: Shares from 0 to 1. ``0.5`` is the median, ``0.99`` the 99th
                percentile.

        Returns:
            One value per share, as text in ``bytes``; ``b'nan'`` when it is empty.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_add("latency:checkout", *range(1, 101))
            b'OK'
            >>> [p99] = client.tdigest_quantile("latency:checkout", 0.99)
            >>> 98 <= float(p99) <= 100
            True
        """
        return self.command("TDIGEST.QUANTILE", key, *quantiles)

    def tdigest_cdf(self, key: str, *values: float) -> Any:
        """Estimate the share of the numbers that lies below a value.

        Args:
            key: The digest.
            *values: The values to ask about.

        Returns:
            One share from 0 to 1 per value, as text in ``bytes``.

        Example:
            Ask which part of the requests met a target of 50 ms:

            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_add("latency:checkout", *range(1, 101))
            b'OK'
            >>> [share] = client.tdigest_cdf("latency:checkout", 50)
            >>> round(float(share), 1)
            0.5
        """
        return self.command("TDIGEST.CDF", key, *values)

    def tdigest_rank(self, key: str, *values: float) -> Any:
        """Estimate how many numbers are lower than a value.

        Args:
            key: The digest.
            *values: The values to ask about.

        Returns:
            One count per value, ``-1`` for a value lower than all of them.

        Example:
            >>> client.tdigest_create("scores")
            b'OK'
            >>> client.tdigest_add("scores", 10, 20, 30, 40)
            b'OK'
            >>> client.tdigest_rank("scores", 25, 50)
            [2, 4]
        """
        return self.command("TDIGEST.RANK", key, *values)

    def tdigest_revrank(self, key: str, *values: float) -> Any:
        """Estimate how many numbers are higher than a value.

        Args:
            key: The digest.
            *values: The values to ask about.

        Returns:
            One count per value, ``-1`` for a value higher than all of them.

        Example:
            >>> client.tdigest_create("scores")
            b'OK'
            >>> client.tdigest_add("scores", 10, 20, 30, 40)
            b'OK'
            >>> client.tdigest_revrank("scores", 10, 5)
            [3, 4]
        """
        return self.command("TDIGEST.REVRANK", key, *values)

    def tdigest_byrank(self, key: str, *ranks: int) -> Any:
        """Estimate the number at a position, lowest first.

        Args:
            key: The digest.
            *ranks: Positions from 0.

        Returns:
            One number per position as text in ``bytes``; ``b'inf'`` past the end.

        Example:
            >>> client.tdigest_create("scores")
            b'OK'
            >>> client.tdigest_add("scores", 10, 20, 30, 40)
            b'OK'
            >>> [float(value) for value in client.tdigest_byrank("scores", 0, 99)]
            [10.0, inf]
        """
        return self.command("TDIGEST.BYRANK", key, *ranks)

    def tdigest_byrevrank(self, key: str, *ranks: int) -> Any:
        """Estimate the number at a position, highest first.

        Args:
            key: The digest.
            *ranks: Positions from 0 at the highest number.

        Returns:
            One number per position as text in ``bytes``; ``b'-inf'`` past the end.

        Example:
            >>> client.tdigest_create("scores")
            b'OK'
            >>> client.tdigest_add("scores", 10, 20, 30, 40)
            b'OK'
            >>> [float(value) for value in client.tdigest_byrevrank("scores", 0)]
            [40.0]
        """
        return self.command("TDIGEST.BYREVRANK", key, *ranks)

    def tdigest_trimmed_mean(self, key: str, low: float, high: float) -> Any:
        """Get the average without the lowest and highest numbers, so outliers do not count.

        Args:
            key: The digest.
            low: Leave out numbers below this share, such as ``0.1``.
            high: Leave out numbers above this share, such as ``0.9``.

        Returns:
            The average as text in ``bytes``.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_add("latency:checkout", *range(1, 101))
            b'OK'
            >>> round(float(client.tdigest_trimmed_mean("latency:checkout", 0.1, 0.9)))
            50
        """
        return self.command("TDIGEST.TRIMMED_MEAN", key, low, high)

    def tdigest_min(self, key: str) -> Any:
        """Get the lowest number a t-digest has seen. This one is exact.

        Returns:
            The number as text in ``bytes``; ``b'nan'`` when the digest is empty.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_add("latency:checkout", 12, 240)
            b'OK'
            >>> float(client.tdigest_min("latency:checkout"))
            12.0
        """
        return self.command("TDIGEST.MIN", key)

    def tdigest_max(self, key: str) -> Any:
        """Get the highest number a t-digest has seen. This one is exact.

        Returns:
            The number as text in ``bytes``; ``b'nan'`` when the digest is empty.

        Example:
            >>> client.tdigest_create("latency:checkout")
            b'OK'
            >>> client.tdigest_add("latency:checkout", 12, 240)
            b'OK'
            >>> float(client.tdigest_max("latency:checkout"))
            240.0
        """
        return self.command("TDIGEST.MAX", key)

    def tdigest_info(self, key: str) -> Any:
        """Get a t-digest's precision and size.

        Returns:
            A flat list: name, value, name, value.

        Example:
            >>> client.tdigest_create("latency:checkout", "COMPRESSION", 200)
            b'OK'
            >>> client.tdigest_info("latency:checkout")[:2]
            [b'Compression', 200]
        """
        return self.command("TDIGEST.INFO", key)

    def tdigest_merge(self, destination: str, numkeys: int, *args: Any) -> Any:
        """Join several t-digests, such as one per server into one for the service.

        Args:
            destination: Where to store the result. Its own numbers are kept, unless you
                pass ``"OVERRIDE"``.
            numkeys: How many digests to join.
            *args: Their keys, then optionally ``"COMPRESSION", n`` and ``"OVERRIDE"``.

        Example:
            >>> client.tdigest_create("{lat}:web-1")
            b'OK'
            >>> client.tdigest_add("{lat}:web-1", 10, 20)
            b'OK'
            >>> client.tdigest_create("{lat}:web-2")
            b'OK'
            >>> client.tdigest_add("{lat}:web-2", 90)
            b'OK'
            >>> client.tdigest_merge("{lat}:all", 2, "{lat}:web-1", "{lat}:web-2")
            b'OK'
            >>> float(client.tdigest_max("{lat}:all"))
            90.0
        """
        return self.command("TDIGEST.MERGE", destination, numkeys, *args)

    def dbsize(self) -> int:
        """Count the keys in the store.

        Example:
            >>> client.kv_set("greeting", "hello")
            b'OK'
            >>> client.dbsize()
            1
        """
        return int(self.command("DBSIZE"))

    def keys(self, pattern: str = "*") -> Any:
        """List every key that matches a pattern, in one answer.

        Meant for small stores and for a console. On a large store the answer is huge and
        the server is busy with it; use ``scan``.

        Args:
            pattern: ``*`` stands for any text, ``?`` for one character. The default
                lists everything.

        Example:
            >>> client.kv_set("cache:home", "x")
            b'OK'
            >>> client.keys("cache:*")
            [b'cache:home']
        """
        return self.command("KEYS", pattern)

    def flushdb(self) -> Any:
        """Delete every key in the store. There is no way back.

        FerricStore has one database, so this is all of the data. Use it in tests.

        Example:
            >>> client.kv_set("greeting", "hello")
            b'OK'
            >>> client.flushdb()
            b'OK'
            >>> client.dbsize()
            0
        """
        return self.command("FLUSHDB")

    def flushall(self) -> Any:
        """Delete every key in the store. The same as ``flushdb``. There is no way back.

        Example:
            >>> client.flushall()
            b'OK'
        """
        return self.command("FLUSHALL")

    def server_info(self, section: str | None = None) -> Any:
        """Read the server's own report: version, memory, clients, shards.

        Args:
            section: One part, such as ``"server"``, ``"memory"``, ``"clients"``,
                ``"raft"`` or ``"bitcask"``. Left out, several of them.

        Returns:
            Text as ``bytes`` with ``name:value`` lines.

        Example:
            >>> report = client.server_info("server")
            >>> b"ferricstore_version" in report
            True
        """
        return self.command("INFO", *([] if section is None else [section]))

    def command_info(self, *names: str) -> Any:
        """Ask the server what it knows about commands, for example whether one exists.

        Args:
            *names: The commands' names.

        Returns:
            One description per name, with ``None`` for a command the server does not
            know.

        Example:
            >>> known, unknown = client.command_info("GET", "NO-SUCH-COMMAND")
            >>> known[0], unknown
            (b'get', None)
        """
        return self.command("COMMAND", "INFO", *names)

    def slowlog(self, subcommand: str, *args: Any) -> Any:
        """Read or empty the server's list of slow commands.

        Args:
            subcommand: ``"GET"``, with a count if you like, ``"LEN"`` or ``"RESET"``.
            *args: The subcommand's arguments.

        Returns:
            For ``"GET"``, a list per command: id, time and duration in microseconds, and
            the command.

        Example:
            >>> client.slowlog("RESET")
            b'OK'
            >>> client.slowlog("LEN")
            0
        """
        return self.command("SLOWLOG", subcommand, *args)

    def memory(self, subcommand: str, *args: Any) -> Any:
        """Estimate how many bytes a key takes.

        Args:
            subcommand: ``"USAGE"``.
            *args: The key.

        Example:
            >>> client.kv_set("report", "x" * 1000)
            b'OK'
            >>> client.memory("USAGE", "report") >= 1000
            True
        """
        return self.command("MEMORY", subcommand, *args)

    def config(self, subcommand: str, *args: Any) -> Any:
        """Read or change a server setting while it runs.

        Args:
            subcommand: ``"GET"`` with a name or pattern, ``"SET"`` with a name and a
                value, ``"RESETSTAT"``, or ``"REWRITE"`` to keep the changes after a
                restart.
            *args: The subcommand's arguments.

        Example:
            >>> settings = client.config("GET", "slowlog*")
            >>> b"slowlog-log-slower-than" in settings
            True
        """
        return self.command("CONFIG", subcommand, *args)

    def select(self, db: int) -> Any:
        """Not supported: FerricStore has one database, and the server answers with an error.

        It is here for programs written for Redis. Keep programs apart with a prefix in
        the key's name instead.

        Raises:
            FerricStoreError: Always.

        Example:
            Two programs share one store, each under its own prefix:

            >>> client.kv_set("shop-a:greeting", "hello")
            b'OK'
            >>> client.kv_set("shop-b:greeting", "bonjour")
            b'OK'
        """
        return self.command("SELECT", db)


def __getattr__(name: str) -> Any:
    if name == "AsyncDataCommandsMixin":
        from ferricstore.async_commands import AsyncDataCommandsMixin

        return AsyncDataCommandsMixin
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = ["AsyncDataCommandsMixin", "DataCommandsMixin"]
