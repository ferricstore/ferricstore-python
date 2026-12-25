"""Several different endings for claimed Flows, sent as one batch."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Any


class MutationKind(Enum):
    """How one claimed Flow of a batch ends.

    Attributes:
        COMPLETE: The work is done.
        TRANSITION: It goes to another state.
        RETRY: It failed and may be tried again.
        RELEASE: It is handed back without counting as a failure.
        FAIL: It failed for good.

    Example:
        Choose by the mail server's answer::

            from ferricstore import JobMutation, MutationKind

            kind = MutationKind.RETRY if status == 451 else MutationKind.COMPLETE
            client.apply_job_mutations([JobMutation(kind, job, {})])
    """

    COMPLETE = "complete"
    TRANSITION = "transition"
    RETRY = "retry"
    RELEASE = "release"
    FAIL = "fail"


@dataclass(frozen=True, slots=True)
class JobMutation:
    """One entry of ``apply_job_mutations``: a claimed Flow and how it ends.

    Attributes:
        kind: How it ends.
        job: The Flow as the claim returned it.
        options: What else to say, under the names that ``complete``, ``transition``,
            ``retry``, ``release`` or ``fail`` use, such as ``{"result": b"sent"}``.

    Example:
        >>> from ferricstore import JobMutation, MutationKind
        >>> for name in ("ann", "bob"):
        ...     made = client.create(f"mail-{name}", type="mail", payload=name)
        >>> sent, bounced = client.claim_flows("mail", worker="w1", limit=2)
        >>> answers = client.apply_job_mutations(
        ...     [
        ...         JobMutation(MutationKind.COMPLETE, sent, {"result": "250 OK"}),
        ...         JobMutation(MutationKind.FAIL, bounced, {"error": "no such mailbox"}),
        ...     ]
        ... )
        >>> len(answers)
        2
    """

    kind: MutationKind
    job: Any
    options: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class MutationBatchPlan:
    """Several :class:`JobMutation` in the order they were given."""

    mutations: tuple[JobMutation, ...]

    @classmethod
    def build(cls, mutations: Iterable[JobMutation]) -> MutationBatchPlan:
        """Take the entries as they are."""
        return cls(tuple(mutations))

    @classmethod
    def failures(
        cls,
        failures: Iterable[tuple[Any, BaseException]],
        *,
        kind: MutationKind,
    ) -> MutationBatchPlan:
        """Retry or fail each of these jobs with the text of its error."""
        if kind not in {MutationKind.RETRY, MutationKind.FAIL}:
            raise ValueError("failure plans only support retry or fail mutations")
        return cls.build(JobMutation(kind, job, {"error": str(error)}) for job, error in failures)

    def __bool__(self) -> bool:
        """Whether there is anything to do."""
        return bool(self.mutations)

    def __len__(self) -> int:
        """How many entries there are."""
        return len(self.mutations)
