"""Run a LangGraph graph inside a workflow state.

The workflow keeps the lease, the retries and the waiting; the graph does the thinking.
"""

from __future__ import annotations

import hashlib
import inspect
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, cast

from langchain_core.runnables import RunnableConfig
from langgraph.types import Command

from ferricstore.workflow_types import complete, fail, transition


class _SyncGraph(Protocol):
    def invoke(
        self,
        input: Any,
        config: RunnableConfig | None = None,
        *,
        context: Any | None = None,
        **kwargs: Any,
    ) -> Any: ...


class _AsyncGraph(Protocol):
    async def ainvoke(
        self,
        input: Any,
        config: RunnableConfig | None = None,
        *,
        context: Any | None = None,
        **kwargs: Any,
    ) -> Any: ...


_MISSING = object()
_INTERRUPT_KEY = "__interrupt__"
_Factory = Callable[[Any], Any]


@dataclass(frozen=True, slots=True)
class LangGraphFlowContext:
    """What a node sees of the Flow that runs the graph: ``runtime.context``.

    Use it to do Flow work inside a node, such as an effect that must happen once or a child
    Flow. Name it as the graph's ``context_schema``. It is never written to a checkpoint.

    Attributes:
        flow: The handler's context: a ``WorkflowContext``, or an ``AsyncWorkflowContext`` in an
            ``async`` workflow.
        thread_id: LangGraph's thread id of this run.
        checkpoint_ns: LangGraph's checkpoint namespace of this run.

    Example:
        >>> from langgraph.checkpoint.memory import InMemorySaver
        >>> from langgraph.func import entrypoint
        >>> from langgraph.runtime import Runtime
        >>> from ferricstore.langgraph import LangGraphFlow, LangGraphFlowContext
        >>> @entrypoint(checkpointer=InMemorySaver(), context_schema=LangGraphFlowContext)
        ... def ship(goods, runtime: Runtime[LangGraphFlowContext]):
        ...     return f"{goods.decode()} for {runtime.context.id}"
        >>> LangGraphFlow(ship)(ctx).result
        '3 books for order-1'
    """

    flow: Any
    thread_id: str
    checkpoint_ns: str

    @property
    def id(self) -> str:
        """The Flow's id."""
        return cast(str, self.flow.id)

    @property
    def type(self) -> str:
        """The Flow's type."""
        return cast(str, self.flow.type)

    @property
    def state(self) -> str:
        """The Flow's state. It is ``"running"`` while a worker has it; ``flow.run_state``
        names the step.
        """
        return cast(str, self.flow.state)

    @property
    def partition_key(self) -> str | bytes | None:
        """The partition the Flow is in. ``None`` when it was created without one."""
        return cast(str | bytes | None, self.flow.partition_key)

    @property
    def payload(self) -> Any:
        """The Flow's payload, read with the client's codec."""
        return self.flow.payload

    @property
    def values(self) -> dict[str, Any]:
        """The Flow's named values that were loaded with the claim, by name."""
        return cast(dict[str, Any], self.flow.values)


@dataclass(frozen=True, slots=True)
class LangGraphFlowRun:
    """What one run of the graph gave. ``on_complete`` and ``on_interrupt`` receive it.

    Attributes:
        value: The graph's value.
        thread_id: LangGraph's thread id of this run.
        checkpoint_ns: LangGraph's checkpoint namespace of this run.
        interrupts: The questions the graph stopped with, as LangGraph's ``Interrupt`` objects.

    Example:
        >>> from ferricstore import complete
        >>> from ferricstore.langgraph import LangGraphFlowRun
        >>> def keep_the_answer(run, ctx):
        ...     return complete(result=run.value["answer"])
        >>> run = LangGraphFlowRun({"answer": "42"}, thread_id="chat-42", checkpoint_ns="")
        >>> keep_the_answer(run, None).result
        '42'
    """

    value: Any
    thread_id: str
    checkpoint_ns: str
    interrupts: tuple[Any, ...] = ()

    @property
    def interrupted(self) -> bool:
        """Whether the graph stopped with a question instead of finishing."""
        return bool(self.interrupts)

    @property
    def interrupt_values(self) -> tuple[Any, ...]:
        """The questions themselves: what the nodes passed to ``interrupt(...)``."""
        return tuple(getattr(item, "value", item) for item in self.interrupts)


_OutcomeMapper = Callable[[LangGraphFlowRun, Any], Any]


def _require_text(value: Any, *, name: str, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must return text")
    if not allow_empty and not value:
        raise ValueError(f"{name} must return non-empty text")
    if "\x00" in value:
        raise ValueError(f"{name} must not contain NUL bytes")
    return value


def _identity_component(value: str | bytes | None) -> bytes:
    if value is None:
        payload = b""
        marker = b"n"
    elif isinstance(value, bytes):
        payload = value
        marker = b"b"
    else:
        payload = value.encode("utf-8")
        marker = b"s"
    return marker + len(payload).to_bytes(8, "big") + payload


def _default_thread_id(flow_context: Any) -> str:
    flow_id = _require_text(getattr(flow_context, "id", None), name="Flow id")
    flow_type = _require_text(getattr(flow_context, "type", None), name="Flow type")
    partition_key = cast(
        str | bytes | None,
        getattr(flow_context, "partition_key", None),
    )
    identity = (
        _identity_component(flow_type)
        + _identity_component(partition_key)
        + _identity_component(flow_id)
    )
    return f"ferricflow:{hashlib.sha256(identity).hexdigest()}"


def _interrupts(value: Any) -> tuple[Any, ...]:
    if not isinstance(value, Mapping):
        return ()
    raw = value.get(_INTERRUPT_KEY)
    if raw is None:
        return ()
    if isinstance(raw, (list, tuple)):
        return tuple(raw)
    return (raw,)


def _reject_awaitable(value: Any, *, name: str) -> Any:
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise TypeError(f"{name} returned an awaitable; use AsyncLangGraphFlow")
    return value


async def _resolve_awaitable(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


class _LangGraphFlowBase:
    def __init__(
        self,
        graph: Any,
        *,
        input_factory: _Factory | None,
        thread_id: Callable[[Any], str] | None,
        checkpoint_ns: str | Callable[[Any], str],
        config_factory: _Factory | None,
        context_factory: _Factory | None,
        on_complete: _OutcomeMapper | None,
        on_interrupt: _OutcomeMapper | None,
        interrupt_state: str | None,
        recover_existing: bool,
        invoke_kwargs: Mapping[str, Any] | None,
    ) -> None:
        if on_interrupt is not None and interrupt_state is not None:
            raise ValueError("on_interrupt and interrupt_state are mutually exclusive")
        if interrupt_state is not None:
            _require_text(interrupt_state, name="interrupt_state")
        if not isinstance(recover_existing, bool):
            raise TypeError("recover_existing must be a boolean")
        options = dict(invoke_kwargs or {})
        reserved = {"config", "context", "input"}.intersection(options)
        if reserved:
            names = ", ".join(sorted(reserved))
            raise ValueError(f"invoke_kwargs cannot contain reserved options: {names}")
        self.graph = graph
        self.input_factory = input_factory
        self.thread_id_factory = thread_id or _default_thread_id
        self.checkpoint_ns_factory = checkpoint_ns
        self.config_factory = config_factory
        self.context_factory = context_factory
        self.on_complete = on_complete
        self.on_interrupt = on_interrupt
        self.interrupt_state = interrupt_state
        self.recover_existing = recover_existing
        self.invoke_kwargs = options

    def thread_id(self, flow_context: Any) -> str:
        """Get the LangGraph thread id that belongs to a Flow.

        It is the same for every attempt of the Flow, so a retry finds the checkpoint of the attempt
        before it.

        Args:
            flow_context: The handler's context.

        Returns:
            What the ``thread_id`` function gave, else ``ferricflow:`` and a hash of the
            Flow's type, partition and id.

        Raises:
            TypeError: The function gave no text, or is an ``async`` one.
            ValueError: The function gave an empty text.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> flow = LangGraphFlow(answer, thread_id=lambda ctx: f"order-agent:{ctx.id}")
            >>> flow.thread_id(ctx)
            'order-agent:order-1'
        """
        value = _reject_awaitable(
            self.thread_id_factory(flow_context),
            name="thread_id",
        )
        return _require_text(value, name="thread_id")

    def checkpoint_ns(self, flow_context: Any) -> str:
        """Get the LangGraph checkpoint namespace that belongs to a Flow.

        Args:
            flow_context: The handler's context.

        Returns:
            The namespace given when the object was made. ``""`` when none was.

        Raises:
            TypeError: The function gave no text, or is an ``async`` one.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> LangGraphFlow(answer, checkpoint_ns=lambda ctx: ctx.type).checkpoint_ns(ctx)
            'order'
        """
        factory = self.checkpoint_ns_factory
        value = factory(flow_context) if callable(factory) else factory
        value = _reject_awaitable(value, name="checkpoint_ns")
        return _require_text(value, name="checkpoint_ns", allow_empty=True)

    def _build_config(
        self,
        flow_context: Any,
        additional: Mapping[str, Any] | None,
    ) -> RunnableConfig:
        thread_id = self.thread_id(flow_context)
        checkpoint_ns = self.checkpoint_ns(flow_context)
        raw_config = dict(additional or {})
        raw_configurable = raw_config.get("configurable", {})
        if not isinstance(raw_configurable, Mapping):
            raise TypeError("config_factory configurable must be a mapping")
        configurable = dict(raw_configurable)
        configurable["thread_id"] = thread_id
        configurable["checkpoint_ns"] = checkpoint_ns
        raw_config["configurable"] = configurable

        raw_metadata = raw_config.get("metadata", {})
        if not isinstance(raw_metadata, Mapping):
            raise TypeError("config_factory metadata must be a mapping")
        metadata = dict(raw_metadata)
        metadata.update(
            {
                "ferricflow_id": _require_text(
                    getattr(flow_context, "id", None),
                    name="Flow id",
                ),
                "ferricflow_type": _require_text(
                    getattr(flow_context, "type", None),
                    name="Flow type",
                ),
                "ferricflow_state": str(
                    getattr(
                        flow_context,
                        "logical_state",
                        getattr(flow_context, "run_state", getattr(flow_context, "state", "")),
                    )
                ),
            }
        )
        raw_config["metadata"] = metadata
        return cast(RunnableConfig, raw_config)

    def _default_graph_input(self, flow_context: Any) -> Any:
        if self.input_factory is None:
            return getattr(flow_context, "payload", None)
        return self.input_factory(flow_context)

    def _default_graph_context(
        self,
        flow_context: Any,
        *,
        thread_id: str,
        checkpoint_ns: str,
    ) -> Any:
        if self.context_factory is not None:
            return self.context_factory(flow_context)
        return LangGraphFlowContext(
            flow=flow_context,
            thread_id=thread_id,
            checkpoint_ns=checkpoint_ns,
        )

    @staticmethod
    def _run(value: Any, config: RunnableConfig) -> LangGraphFlowRun:
        configurable = config["configurable"]
        return LangGraphFlowRun(
            value=value,
            thread_id=cast(str, configurable["thread_id"]),
            checkpoint_ns=cast(str, configurable["checkpoint_ns"]),
            interrupts=_interrupts(value),
        )

    @staticmethod
    def _state_meta(run: LangGraphFlowRun) -> dict[str, Any]:
        return {
            "langgraph_thread_id": run.thread_id,
            "langgraph_checkpoint_ns": run.checkpoint_ns,
            "langgraph_interrupted": run.interrupted,
            "langgraph_interrupt_count": len(run.interrupts),
        }

    def _default_outcome(self, run: LangGraphFlowRun) -> Any:
        state_meta = self._state_meta(run)
        if not run.interrupted:
            return complete(result=run.value, state_meta=state_meta)
        if self.interrupt_state is not None:
            return transition(self.interrupt_state, state_meta=state_meta)
        return fail(
            error={
                "type": "unhandled_langgraph_interrupt",
                "thread_id": run.thread_id,
                "checkpoint_ns": run.checkpoint_ns,
                "interrupt_count": len(run.interrupts),
            },
            state_meta=state_meta,
        )

    def _mapper(self, run: LangGraphFlowRun) -> _OutcomeMapper | None:
        return self.on_interrupt if run.interrupted else self.on_complete

    def _options(self, overrides: Mapping[str, Any]) -> dict[str, Any]:
        reserved = {"config", "context", "input"}.intersection(overrides)
        if reserved:
            names = ", ".join(sorted(reserved))
            raise ValueError(f"invocation options cannot contain reserved options: {names}")
        options = dict(self.invoke_kwargs)
        options.update(overrides)
        return options

    @staticmethod
    def _snapshot_has_checkpoint(snapshot: Any) -> bool:
        if snapshot is None:
            return False
        config = getattr(snapshot, "config", None)
        if isinstance(config, Mapping):
            configurable = config.get("configurable")
            if isinstance(configurable, Mapping) and configurable.get("checkpoint_id"):
                return True
        return (
            getattr(snapshot, "created_at", None) is not None
            or getattr(snapshot, "metadata", None) is not None
        )


class LangGraphFlow(_LangGraphFlowBase):
    """Turn a compiled LangGraph graph into the handler of a workflow state.

    Use it when an agent's run must survive a crash of the worker, be retried by the server, or
    wait hours for a person. The graph should have a checkpointer that keeps its data outside
    the process, such as ``FerricStoreSaver``: then the next attempt goes on where the last one
    stopped.

    By default the Flow's payload is the graph's input, and the graph's last value becomes the
    Flow's result. A graph that runs in ``async`` handlers needs ``AsyncLangGraphFlow``.

    Attributes:
        graph: The graph that is run.

    Example:
        A state that waits for a person when the graph asks a question::

            from ferricstore import WorkflowClient
            from ferricstore.langgraph import LangGraphFlow

            workflows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
            reply = workflows.workflow(type="reply", initial_state="draft")
            agent = LangGraphFlow(graph, interrupt_state="waiting_review")

            @reply.state("draft")
            def draft(ctx):
                return agent(ctx)

            @reply.state("approved", claim_values=["decision"])
            def approved(ctx):
                return agent.resume(ctx, ctx.value("decision"))
    """

    graph: _SyncGraph

    def __init__(
        self,
        graph: _SyncGraph,
        *,
        input_factory: _Factory | None = None,
        thread_id: Callable[[Any], str] | None = None,
        checkpoint_ns: str | Callable[[Any], str] = "",
        config_factory: _Factory | None = None,
        context_factory: _Factory | None = None,
        on_complete: _OutcomeMapper | None = None,
        on_interrupt: _OutcomeMapper | None = None,
        interrupt_state: str | None = None,
        recover_existing: bool = True,
        invoke_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Choose the graph, and how a Flow becomes its input and its answer an outcome.

        Args:
            graph: A compiled graph with a checkpointer.
            input_factory: Called with the handler's context; gives the graph's input. When left
                out, the Flow's payload is the input.
            thread_id: Called with the context; gives LangGraph's thread id. When left out, it is
                made from the Flow's type, partition and id, so every attempt finds the same thread.
            checkpoint_ns: LangGraph's checkpoint namespace, or a function that gives it. Use it to
                keep two graphs of one Flow apart.
            config_factory: Called with the context; gives further LangGraph settings, such as
                ``{"recursion_limit": 50}``.
            context_factory: Called with the context; gives the object nodes see as
                ``runtime.context``. When left out, it is a ``LangGraphFlowContext``.
            on_complete: Called with the ``LangGraphFlowRun`` and the context when the graph is
                done; gives the outcome. When left out, the Flow completes with the graph's value.
            on_interrupt: The same for a graph that stopped with a question.
            interrupt_state: The state a Flow moves to when the graph stops with a question. Give
                this or ``on_interrupt``. With neither, the Flow fails.
            recover_existing: Go on from the thread's checkpoint when there is one. With ``False``
                every attempt starts the graph afresh.
            invoke_kwargs: Further arguments for every ``graph.invoke``.

        Raises:
            ValueError: ``on_interrupt`` and ``interrupt_state`` were both given, or
                ``invoke_kwargs`` holds ``input``, ``config`` or ``context``.
        """
        super().__init__(
            graph,
            input_factory=input_factory,
            thread_id=thread_id,
            checkpoint_ns=checkpoint_ns,
            config_factory=config_factory,
            context_factory=context_factory,
            on_complete=on_complete,
            on_interrupt=on_interrupt,
            interrupt_state=interrupt_state,
            recover_existing=recover_existing,
            invoke_kwargs=invoke_kwargs,
        )

    def config(self, flow_context: Any) -> RunnableConfig:
        """Get the LangGraph settings a Flow's run would use, for example to look at its checkpoint.

        Args:
            flow_context: The handler's context.

        Returns:
            The settings: the thread id, the namespace, and the Flow's id, type and state as
            metadata for traces.

        Raises:
            TypeError: ``config_factory`` did not give a mapping.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> config = LangGraphFlow(answer).config(ctx)
            >>> config["metadata"]["ferricflow_id"]
            'order-1'
        """
        additional = None
        if self.config_factory is not None:
            value = _reject_awaitable(
                self.config_factory(flow_context),
                name="config_factory",
            )
            if value is not None and not isinstance(value, Mapping):
                raise TypeError("config_factory must return a mapping or None")
            additional = cast(Mapping[str, Any] | None, value)
        return self._build_config(flow_context, additional)

    def invoke(
        self,
        flow_context: Any,
        graph_input: Any = _MISSING,
        *,
        graph_context: Any = _MISSING,
        **invoke_options: Any,
    ) -> LangGraphFlowRun:
        """Run the graph and get what it gave, without turning it into an outcome.

        Use it when the handler wants to look at the value first; otherwise use ``handle``.

        Args:
            flow_context: The handler's context.
            graph_input: The input. When left out, the graph goes on from its checkpoint, or starts
                with the Flow's payload if there is none. Giving an input starts a new run.
            graph_context: The object nodes see as ``runtime.context``. When left out, the one from
                ``context_factory`` or a ``LangGraphFlowContext``.
            **invoke_options: Further arguments for ``graph.invoke``.

        Returns:
            The graph's value and its questions, if it stopped with some.

        Raises:
            ValueError: ``invoke_options`` holds ``input``, ``config`` or ``context``.
            Exception: Whatever a node of the graph raised.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> run = LangGraphFlow(answer).invoke(ctx)
            >>> run.value
            'answer to 3 books'
        """
        config = self.config(flow_context)
        configurable = config["configurable"]
        if graph_input is _MISSING:
            has_checkpoint = False
            get_state = getattr(self.graph, "get_state", None)
            if self.recover_existing and callable(get_state):
                snapshot = _reject_awaitable(
                    get_state(config),
                    name="graph.get_state",
                )
                has_checkpoint = self._snapshot_has_checkpoint(snapshot)
            graph_input = (
                None
                if has_checkpoint
                else _reject_awaitable(
                    self._default_graph_input(flow_context),
                    name="input_factory",
                )
            )
        if graph_context is _MISSING:
            graph_context = _reject_awaitable(
                self._default_graph_context(
                    flow_context,
                    thread_id=cast(str, configurable["thread_id"]),
                    checkpoint_ns=cast(str, configurable["checkpoint_ns"]),
                ),
                name="context_factory",
            )
        value = self.graph.invoke(
            graph_input,
            config,
            context=graph_context,
            **self._options(invoke_options),
        )
        value = _reject_awaitable(value, name="graph.invoke")
        return self._run(value, config)

    def outcome(self, run: LangGraphFlowRun, flow_context: Any) -> Any:
        """Turn a run of the graph into the outcome a handler returns.

        Args:
            run: What ``invoke`` gave.
            flow_context: The handler's context. It is passed to ``on_complete`` and
                ``on_interrupt``.

        Returns:
            What ``on_complete`` or ``on_interrupt`` gave. Without them: ``complete`` with the
            graph's value, a ``transition`` to ``interrupt_state``, or ``fail`` for a question that
            nobody handles.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> flow = LangGraphFlow(answer)
            >>> run = flow.invoke(ctx)
            >>> outcome = flow.outcome(run, ctx)
            >>> outcome.result
            'answer to 3 books'
        """
        mapper = self._mapper(run)
        if mapper is None:
            return self._default_outcome(run)
        return _reject_awaitable(
            mapper(run, flow_context),
            name="Flow outcome mapper",
        )

    def handle(
        self,
        flow_context: Any,
        graph_input: Any = _MISSING,
        *,
        graph_context: Any = _MISSING,
        **invoke_options: Any,
    ) -> Any:
        """Run the graph for a claimed Flow and return the outcome for its handler.

        Calling the object, ``flow(ctx)``, does the same without the further arguments.

        Args:
            flow_context: The handler's context.
            graph_input: The input. When left out, the graph goes on from its checkpoint, or starts
                with the Flow's payload if there is none. Giving an input starts a new run.
            graph_context: The object nodes see as ``runtime.context``.
            **invoke_options: Further arguments for ``graph.invoke``.

        Returns:
            The outcome to return from the handler; see ``outcome``.

        Raises:
            Exception: Whatever a node raised. Let it through: the state's retry policy decides what
                happens, and the next attempt goes on from the checkpoint.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> outcome = LangGraphFlow(answer).handle(ctx)
            >>> outcome.result
            'answer to 3 books'
        """
        run = self.invoke(
            flow_context,
            graph_input,
            graph_context=graph_context,
            **invoke_options,
        )
        return self.outcome(run, flow_context)

    def resume(
        self,
        flow_context: Any,
        value: Any,
        *,
        graph_context: Any = _MISSING,
        **invoke_options: Any,
    ) -> Any:
        """Answer the question the graph stopped with, let it go on, and return the outcome.

        Args:
            flow_context: The context of the state's handler that has the answer.
            value: The answer. It becomes the value of ``interrupt(...)`` in the node.
            graph_context: The object nodes see as ``runtime.context``.
            **invoke_options: Further arguments for ``graph.invoke``.

        Returns:
            The outcome to return from the handler. It is again a question when the graph asks one
            more.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> from langgraph.types import interrupt
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... def review(text):
            ...     return "sent" if interrupt("Send it?") else "dropped"
            >>> from ferricstore.langgraph import LangGraphFlow
            >>> flow = LangGraphFlow(review, interrupt_state="waiting_review")
            >>> asked = flow(ctx)
            >>> asked.to_state
            'waiting_review'
            >>> answered = flow.resume(ctx, True)
            >>> answered.result
            'sent'
        """
        return self.handle(
            flow_context,
            Command(resume=value),
            graph_context=graph_context,
            **invoke_options,
        )

    def __call__(self, flow_context: Any) -> Any:
        """Do what ``handle(flow_context)`` does."""
        return self.handle(flow_context)


class AsyncLangGraphFlow(_LangGraphFlowBase):
    """Turn a compiled LangGraph graph into the handler of a workflow state.

    Use it when an agent's run must survive a crash of the worker, be retried by the server, or
    wait hours for a person. The graph should have a checkpointer that keeps its data outside
    the process, such as ``AsyncFerricStoreSaver``: then the next attempt goes on where the last one
    stopped.

    By default the Flow's payload is the graph's input, and the graph's last value becomes the
    Flow's result. The callables given to it may be plain functions or ``async`` ones.

    Attributes:
        graph: The graph that is run.

    Example:
        A state that waits for a person when the graph asks a question::

            from ferricstore import AsyncWorkflowClient
            from ferricstore.langgraph import AsyncLangGraphFlow

            workflows = AsyncWorkflowClient.from_url("ferric://127.0.0.1:6388")
            reply = workflows.workflow(type="reply", initial_state="draft")
            agent = AsyncLangGraphFlow(graph, interrupt_state="waiting_review")

            @reply.state("draft")
            async def draft(ctx):
                return await agent(ctx)

            @reply.state("approved", claim_values=["decision"])
            async def approved(ctx):
                return await agent.resume(ctx, ctx.value("decision"))
    """

    graph: _AsyncGraph

    def __init__(
        self,
        graph: _AsyncGraph,
        *,
        input_factory: _Factory | None = None,
        thread_id: Callable[[Any], str] | None = None,
        checkpoint_ns: str | Callable[[Any], str] = "",
        config_factory: _Factory | None = None,
        context_factory: _Factory | None = None,
        on_complete: _OutcomeMapper | None = None,
        on_interrupt: _OutcomeMapper | None = None,
        interrupt_state: str | None = None,
        recover_existing: bool = True,
        invoke_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Choose the graph, and how a Flow becomes its input and its answer an outcome.

        Args:
            graph: A compiled graph with a checkpointer.
            input_factory: Called with the handler's context; gives the graph's input. When left
                out, the Flow's payload is the input.
            thread_id: Called with the context; gives LangGraph's thread id. When left out, it is
                made from the Flow's type, partition and id, so every attempt finds the same thread.
            checkpoint_ns: LangGraph's checkpoint namespace, or a function that gives it. Use it to
                keep two graphs of one Flow apart.
            config_factory: Called with the context; gives further LangGraph settings, such as
                ``{"recursion_limit": 50}``.
            context_factory: Called with the context; gives the object nodes see as
                ``runtime.context``. When left out, it is a ``LangGraphFlowContext``.
            on_complete: Called with the ``LangGraphFlowRun`` and the context when the graph is
                done; gives the outcome. When left out, the Flow completes with the graph's value.
            on_interrupt: The same for a graph that stopped with a question.
            interrupt_state: The state a Flow moves to when the graph stops with a question. Give
                this or ``on_interrupt``. With neither, the Flow fails.
            recover_existing: Go on from the thread's checkpoint when there is one. With ``False``
                every attempt starts the graph afresh.
            invoke_kwargs: Further arguments for every ``graph.ainvoke``.

        Raises:
            ValueError: ``on_interrupt`` and ``interrupt_state`` were both given, or
                ``invoke_kwargs`` holds ``input``, ``config`` or ``context``.
        """
        super().__init__(
            graph,
            input_factory=input_factory,
            thread_id=thread_id,
            checkpoint_ns=checkpoint_ns,
            config_factory=config_factory,
            context_factory=context_factory,
            on_complete=on_complete,
            on_interrupt=on_interrupt,
            interrupt_state=interrupt_state,
            recover_existing=recover_existing,
            invoke_kwargs=invoke_kwargs,
        )

    async def config(self, flow_context: Any) -> RunnableConfig:
        """Get the LangGraph settings a Flow's run would use, for example to look at its checkpoint.

        Args:
            flow_context: The handler's context.

        Returns:
            The settings: the thread id, the namespace, and the Flow's id, type and state as
            metadata for traces.

        Raises:
            TypeError: ``config_factory`` did not give a mapping.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... async def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import AsyncLangGraphFlow
            >>> config = await AsyncLangGraphFlow(answer).config(ctx)
            >>> config["metadata"]["ferricflow_id"]
            'order-1'
        """
        additional = None
        if self.config_factory is not None:
            value = await _resolve_awaitable(self.config_factory(flow_context))
            if value is not None and not isinstance(value, Mapping):
                raise TypeError("config_factory must return a mapping or None")
            additional = cast(Mapping[str, Any] | None, value)
        return self._build_config(flow_context, additional)

    async def invoke(
        self,
        flow_context: Any,
        graph_input: Any = _MISSING,
        *,
        graph_context: Any = _MISSING,
        **invoke_options: Any,
    ) -> LangGraphFlowRun:
        """Run the graph and get what it gave, without turning it into an outcome.

        Use it when the handler wants to look at the value first; otherwise use ``handle``.

        Args:
            flow_context: The handler's context.
            graph_input: The input. When left out, the graph goes on from its checkpoint, or starts
                with the Flow's payload if there is none. Giving an input starts a new run.
            graph_context: The object nodes see as ``runtime.context``. When left out, the one from
                ``context_factory`` or a ``LangGraphFlowContext``.
            **invoke_options: Further arguments for ``graph.ainvoke``.

        Returns:
            The graph's value and its questions, if it stopped with some.

        Raises:
            ValueError: ``invoke_options`` holds ``input``, ``config`` or ``context``.
            Exception: Whatever a node of the graph raised.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... async def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import AsyncLangGraphFlow
            >>> run = await AsyncLangGraphFlow(answer).invoke(ctx)
            >>> run.value
            'answer to 3 books'
        """
        config = await self.config(flow_context)
        configurable = config["configurable"]
        if graph_input is _MISSING:
            has_checkpoint = False
            get_state = getattr(self.graph, "aget_state", None)
            if self.recover_existing and callable(get_state):
                snapshot = await _resolve_awaitable(get_state(config))
                has_checkpoint = self._snapshot_has_checkpoint(snapshot)
            graph_input = (
                None
                if has_checkpoint
                else await _resolve_awaitable(self._default_graph_input(flow_context))
            )
        if graph_context is _MISSING:
            graph_context = await _resolve_awaitable(
                self._default_graph_context(
                    flow_context,
                    thread_id=cast(str, configurable["thread_id"]),
                    checkpoint_ns=cast(str, configurable["checkpoint_ns"]),
                )
            )
        value = await self.graph.ainvoke(
            graph_input,
            config,
            context=graph_context,
            **self._options(invoke_options),
        )
        return self._run(value, config)

    async def outcome(self, run: LangGraphFlowRun, flow_context: Any) -> Any:
        """Turn a run of the graph into the outcome a handler returns.

        Args:
            run: What ``invoke`` gave.
            flow_context: The handler's context. It is passed to ``on_complete`` and
                ``on_interrupt``.

        Returns:
            What ``on_complete`` or ``on_interrupt`` gave. Without them: ``complete`` with the
            graph's value, a ``transition`` to ``interrupt_state``, or ``fail`` for a question that
            nobody handles.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... async def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import AsyncLangGraphFlow
            >>> flow = AsyncLangGraphFlow(answer)
            >>> run = await flow.invoke(ctx)
            >>> outcome = await flow.outcome(run, ctx)
            >>> outcome.result
            'answer to 3 books'
        """
        mapper = self._mapper(run)
        if mapper is None:
            return self._default_outcome(run)
        return await _resolve_awaitable(mapper(run, flow_context))

    async def handle(
        self,
        flow_context: Any,
        graph_input: Any = _MISSING,
        *,
        graph_context: Any = _MISSING,
        **invoke_options: Any,
    ) -> Any:
        """Run the graph for a claimed Flow and return the outcome for its handler.

        Calling the object, ``flow(ctx)``, does the same without the further arguments.

        Args:
            flow_context: The handler's context.
            graph_input: The input. When left out, the graph goes on from its checkpoint, or starts
                with the Flow's payload if there is none. Giving an input starts a new run.
            graph_context: The object nodes see as ``runtime.context``.
            **invoke_options: Further arguments for ``graph.ainvoke``.

        Returns:
            The outcome to return from the handler; see ``outcome``.

        Raises:
            Exception: Whatever a node raised. Let it through: the state's retry policy decides what
                happens, and the next attempt goes on from the checkpoint.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... async def answer(question):
            ...     return f"answer to {question.decode()}"
            >>> from ferricstore.langgraph import AsyncLangGraphFlow
            >>> outcome = await AsyncLangGraphFlow(answer).handle(ctx)
            >>> outcome.result
            'answer to 3 books'
        """
        run = await self.invoke(
            flow_context,
            graph_input,
            graph_context=graph_context,
            **invoke_options,
        )
        return await self.outcome(run, flow_context)

    async def resume(
        self,
        flow_context: Any,
        value: Any,
        *,
        graph_context: Any = _MISSING,
        **invoke_options: Any,
    ) -> Any:
        """Answer the question the graph stopped with, let it go on, and return the outcome.

        Args:
            flow_context: The context of the state's handler that has the answer.
            value: The answer. It becomes the value of ``interrupt(...)`` in the node.
            graph_context: The object nodes see as ``runtime.context``.
            **invoke_options: Further arguments for ``graph.ainvoke``.

        Returns:
            The outcome to return from the handler. It is again a question when the graph asks one
            more.

        Example:
            >>> from langgraph.checkpoint.memory import InMemorySaver
            >>> from langgraph.func import entrypoint
            >>> from langgraph.types import interrupt
            >>> @entrypoint(checkpointer=InMemorySaver())
            ... async def review(text):
            ...     return "sent" if interrupt("Send it?") else "dropped"
            >>> from ferricstore.langgraph import AsyncLangGraphFlow
            >>> flow = AsyncLangGraphFlow(review, interrupt_state="waiting_review")
            >>> asked = await flow(ctx)
            >>> asked.to_state
            'waiting_review'
            >>> answered = await flow.resume(ctx, True)
            >>> answered.result
            'sent'
        """
        return await self.handle(
            flow_context,
            Command(resume=value),
            graph_context=graph_context,
            **invoke_options,
        )

    async def __call__(self, flow_context: Any) -> Any:
        """Do what ``handle(flow_context)`` does."""
        return await self.handle(flow_context)


__all__ = [
    "AsyncLangGraphFlow",
    "LangGraphFlow",
    "LangGraphFlowContext",
    "LangGraphFlowRun",
]
