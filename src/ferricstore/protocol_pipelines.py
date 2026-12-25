"""The batches that ``pipeline`` of an adapter returns."""

from __future__ import annotations

from typing import Any, cast

from ferricstore.batch_core import ordered_batch_executor
from ferricstore.errors import InvalidCommandError


class ProtocolPipeline:
    """Commands that are collected and then sent in one go.

    ``adapter.pipeline()`` makes one. The commands are not one transaction: when one fails,
    the others are carried out all the same.

    Attributes:
        adapter: Where the commands go.
        commands: The commands so far, each a tuple. ``execute`` leaves them there: make a new
            pipeline for the next batch.

    Example:
        >>> from ferricstore import ProtocolAdapter
        >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
        >>> adapter.pipeline().execute_command("PING").execute_command("PING").execute()
        [b'PONG', b'PONG']
        >>> adapter.close()
    """

    def __init__(self, adapter: Any) -> None:
        """Start an empty batch. ``adapter.pipeline()`` does this for you.

        Args:
            adapter: Where to send the commands.
        """
        self.adapter = adapter
        self.commands: list[tuple[Any, ...]] = []

    def execute_command(self, *args: Any) -> ProtocolPipeline:
        """Add a command to the batch. Nothing is sent yet.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            The pipeline, so that you can add the next command at once.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> pipeline = adapter.pipeline().execute_command("PING")
            >>> pipeline.commands
            [('PING',)]
            >>> adapter.close()
        """
        self.commands.append(args)
        return self

    def execute(self) -> list[Any]:
        """Send the commands and wait for all the answers.

        Returns:
            The answers, in the same order. ``[]`` when there are no commands.

        Raises:
            FerricStoreError: The first command that failed, after all were carried out.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.pipeline().execute_command("PING").execute()
            [b'PONG']
            >>> adapter.close()
        """
        return cast(list[Any], self.adapter.execute_batch(self.commands))


class AsyncProtocolPipeline:
    """Commands that are collected and then sent in one go.

    ``adapter.pipeline()`` makes one. The commands are not one transaction: when one fails,
    the others are carried out all the same.

    Attributes:
        adapter: Where the commands go.
        commands: The commands so far, each a tuple. ``execute`` leaves them there: make a new
            pipeline for the next batch.

    Example:
        >>> from ferricstore import AsyncProtocolAdapter
        >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
        >>> await adapter.pipeline().execute_command("PING").execute_command("PING").execute()
        [b'PONG', b'PONG']
        >>> await adapter.close()
    """

    def __init__(self, adapter: Any) -> None:
        """Start an empty batch. ``adapter.pipeline()`` does this for you.

        Args:
            adapter: Where to send the commands.
        """
        self.adapter = adapter
        self.commands: list[tuple[Any, ...]] = []

    def execute_command(self, *args: Any) -> AsyncProtocolPipeline:
        """Add a command to the batch. Nothing is sent yet.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            The pipeline, so that you can add the next command at once.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> pipeline = adapter.pipeline().execute_command("PING")
            >>> pipeline.commands
            [('PING',)]
            >>> await adapter.close()
        """
        self.commands.append(args)
        return self

    async def execute(self) -> list[Any]:
        """Send the commands and wait for all the answers.

        Returns:
            The answers, in the same order. ``[]`` when there are no commands.

        Raises:
            FerricStoreError: The first command that failed, after all were carried out.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.pipeline().execute_command("PING").execute()
            [b'PONG']
            >>> await adapter.close()
        """
        execute_batch = ordered_batch_executor(self.adapter)
        if execute_batch is None:
            raise InvalidCommandError("protocol adapter does not support batch execution")
        return cast(list[Any], await execute_batch(self.commands))


__all__ = ["AsyncProtocolPipeline", "ProtocolPipeline"]
