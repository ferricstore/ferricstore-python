"""How payloads, results and values become bytes, and back."""

from __future__ import annotations

import json
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Codec(Protocol):
    """What the client needs to turn your objects into bytes and back.

    Write a class with these two methods to use a format of your own, such as MessagePack,
    or to encrypt payloads. Every program that reads the Flows needs the same codec.

    Example:
        Store long texts compressed:

        >>> import zlib
        >>> class CompressedText:
        ...     def encode(self, value):
        ...         return zlib.compress(value.encode())
        ...
        ...     def decode(self, value):
        ...         return None if value is None else zlib.decompress(value).decode()
        >>> stored = CompressedText().encode("chapter one " * 1000)
        >>> len(stored) < 100
        True
        >>> CompressedText().decode(stored)[:11]
        'chapter one'

        Give it to the client: ``FlowClient.from_url(url, codec=CompressedText())``.
    """

    def encode(self, value: Any) -> bytes:
        """Turn a payload, result or value into bytes.

        Args:
            value: What the caller gave, ``None`` included.

        Returns:
            The bytes that are kept on the server.

        Example:
            What the client calls when you create a Flow::

                import msgpack

                def encode(self, value):
                    return msgpack.packb(value)
        """

    def decode(self, value: bytes | None) -> Any:
        """Turn bytes from the server back into an object.

        Args:
            value: The bytes, or ``None`` when there is nothing.

        Returns:
            What a handler gets as ``payload``, ``result`` or a named value.

        Example:
            What the client calls when a worker claims a Flow::

                import msgpack

                def decode(self, value):
                    return None if value is None else msgpack.unpackb(value)
        """


class RawCodec:
    """Sends bytes and text as they are. The client uses it unless you say otherwise.

    It takes ``bytes``, ``bytearray``, ``str`` and ``None``, and always gives ``bytes``
    back: text comes back as ``b"..."``. For dicts and lists use :class:`JsonCodec`.

    Example:
        >>> from ferricstore import RawCodec
        >>> codec = RawCodec()
        >>> codec.decode(codec.encode("3 books"))
        b'3 books'
    """

    def encode(self, value: Any) -> bytes:
        r"""Return the value as bytes. Text is encoded as UTF-8, ``None`` becomes ``b""``.

        Args:
            value: The bytes or text.

        Returns:
            The bytes.

        Raises:
            TypeError: The value is something else, such as a dict.

        Example:
            >>> from ferricstore import RawCodec
            >>> RawCodec().encode("café")
            b'caf\xc3\xa9'
        """
        if value is None:
            return b""
        if isinstance(value, bytes):
            return value
        if isinstance(value, bytearray):
            return bytes(value)
        if isinstance(value, str):
            return value.encode()
        raise TypeError("RawCodec accepts bytes, bytearray, str, or None")

    def decode(self, value: bytes | None) -> bytes | None:
        """Return the bytes as they came.

        Args:
            value: The bytes.

        Returns:
            The same object.

        Example:
            >>> from ferricstore import RawCodec
            >>> RawCodec().decode(b"3 books").decode()
            '3 books'
        """
        return value


class JsonCodec:
    """Sends dicts, lists, numbers and text as JSON, which every language can read.

    Give it to every client that reads or writes the same Flows. JSON has no tuples, sets,
    dates or bytes: a tuple comes back as a list, the others raise ``TypeError``.

    Example:
        >>> from ferricstore import FlowClient, JsonCodec
        >>> shop = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
        >>> shop.create("order-1", type="order", payload={"items": 3})
        b'OK'
        >>> [job] = shop.claim_due("order", worker="w1")
        >>> job.payload["items"]
        3
    """

    def encode(self, value: Any) -> bytes:
        """Turn the value into JSON text with sorted keys, as bytes.

        Args:
            value: Anything ``json.dumps`` takes.

        Returns:
            The JSON.

        Raises:
            TypeError: JSON has no form for the value.

        Example:
            >>> from ferricstore import JsonCodec
            >>> JsonCodec().encode({"sku": "book-7", "items": 3})
            b'{"items":3,"sku":"book-7"}'
        """
        return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()

    def decode(self, value: bytes | None) -> Any:
        """Turn JSON back into an object.

        Args:
            value: The JSON, or ``None``, which stays ``None``.

        Returns:
            The object.

        Raises:
            json.JSONDecodeError: The bytes are not JSON: another codec wrote them.

        Example:
            >>> from ferricstore import JsonCodec
            >>> JsonCodec().decode(b'{"items":3}')
            {'items': 3}
        """
        if value is None:
            return None
        return json.loads(value.decode())
