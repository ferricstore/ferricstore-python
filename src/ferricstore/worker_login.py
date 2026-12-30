"""Automatic zero-config temporary-login self-renewal for workers.

Follows the architecture of :mod:`ferricstore.worker_lease` while remaining
resilient to arbitrary local wall-clock skew via a 4-tier clock hierarchy
anchored to ``time.monotonic``.
"""

from __future__ import annotations

import contextlib
import importlib
import inspect
import logging
import math
import random
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final

from ferricstore.errors import (
    FerricStoreError,
    HttpError,
    OverloadedError,
    RequestOutcomeUnknownError,
)
from ferricstore.temporary_login import (
    MAX_TEMPORARY_LOGIN_TTL_SECONDS,
    LoginExpiringCallback,
    LoginExpiringEvent,
    TemporaryLoginRenewal,
)

if TYPE_CHECKING:
    import asyncio


def _asyncio() -> Any:
    """Load ``asyncio`` lazily so sync client imports never pull it into ``sys.modules``."""
    return importlib.import_module("asyncio")


logger = logging.getLogger(__name__)

_PROBE_TTL_SECONDS: Final = MAX_TEMPORARY_LOGIN_TTL_SECONDS
_MAX_VALID_WALL_REMAINING_MS: Final = MAX_TEMPORARY_LOGIN_TTL_SECONDS * 1_000
_MIN_DELAY_MS: Final = 100
_FALLBACK_MIN_MS: Final = 1_000
_FALLBACK_MAX_MS: Final = 10_000
_DEFAULT_RETRY_BASE_MS: Final = 1_000
_DEFAULT_RETRY_MAX_MS: Final = 30_000
_CLOSE_JOIN_TIMEOUT_S: Final = 0.25
_EXACT_SAMPLE_FRESH_MS: Final = 60_000

_PROBE_PERMANENT_TOKENS: Final = (
    "noperm",
    "no temporary login",
    "unknown subcommand",
    "format level",
    "cluster.upgrade finalize",
    "wrongpass",
    "noauth",
    "unknown command",
    "unsupported opcode",
)

_ACTIVE_PERMANENT_TOKENS: Final = (
    "wrongpass",
    "noauth",
    "no temporary login",
    "noperm",
)

_TRANSIENT_TOKENS: Final = (
    "busy",
    "reroute",
    "flow store unavailable",
    "loading",
    "tryagain",
    "clusterdown",
    "moved",
    "ask",
    "unavailable",
    "timeout",
    "timed out",
    "connection",
    "closed",
)


def _default_monotonic_ms() -> int:
    return int(time.monotonic() * 1000)


def _default_wall_ms() -> int:
    return int(time.time() * 1000)


def should_probe_login(username: str | None) -> bool:
    """Return whether ``username`` should run the temporary-login self-renewal probe."""
    return isinstance(username, str) and bool(username) and username != "default"


def client_username(client: Any) -> str | None:
    """Discover the configured username on a client, pool, or transport adapter."""
    seen: set[int] = set()
    queue: list[Any] = [client]
    while queue:
        current = queue.pop(0)
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        username = getattr(current, "username", None)
        if isinstance(username, str) and username:
            return username
        for attr in ("executor", "flow", "client", "_sync", "_transport"):
            nested = getattr(current, attr, None)
            if nested is not None and id(nested) not in seen:
                queue.append(nested)
    return None


def transport_server_clock_sample(client: Any) -> tuple[int, int, int] | None:
    """Return the freshest ``(server_now_ms, mono_ms, margin_ms)`` from a client's transport."""
    seen: set[int] = set()
    queue: list[Any] = [client]
    newest: tuple[int, int, int] | None = None
    while queue:
        current = queue.pop(0)
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        sample = getattr(current, "_server_clock_sample", None)
        if (
            isinstance(sample, tuple)
            and len(sample) == 3
            and type(sample[0]) is int
            and type(sample[1]) is int
            and type(sample[2]) is int
            and (newest is None or sample[1] > newest[1])
        ):
            newest = sample
        for attr in ("executor", "flow", "client", "_sync", "_transport"):
            nested = getattr(current, attr, None)
            if nested is not None and id(nested) not in seen:
                queue.append(nested)
    return newest


def extract_claimed_server_now_ms(jobs: Sequence[Any], lease_ms: int) -> int | None:
    """Derive a millisecond-accurate server timestamp from claimed job lease deadlines."""
    if lease_ms <= 0 or not jobs:
        return None
    freshest: int | None = None
    for job in jobs:
        deadline_ms = _job_lease_deadline_ms(job)
        if deadline_ms is not None and deadline_ms > lease_ms:
            candidate = deadline_ms - lease_ms
            if freshest is None or candidate > freshest:
                freshest = candidate
    return freshest


def _job_lease_deadline_ms(job: Any) -> int | None:
    for attr in ("lease_expires_at_ms", "lease_deadline_ms"):
        value = getattr(job, attr, None)
        if type(value) is int:
            return value
    raw = getattr(job, "raw", None)
    if isinstance(raw, Mapping):
        for key in (
            b"lease_expires_at_ms",
            "lease_expires_at_ms",
            b"lease_deadline_ms",
            "lease_deadline_ms",
        ):
            value = raw.get(key)
            if type(value) is int:
                return value
    return None


class LoginClock:
    """4-tier clock-skew-safe remaining-lifetime estimator anchored to ``time.monotonic``.

    Tier 1 uses explicit server timing fields in ``ACL RENEW`` (``remaining_ms``,
    ``server_now_ms``, or ``ttl_ms``). Tier 2 calibrates against transport metadata
    (HTTP ``Date`` header with a 1000 ms conservative margin or ``HELLO``/``STARTUP``
    ``server_now_ms``) and millisecond-accurate Flow claim lease deadlines. Tier 3 projects
    anchored server time purely via ``time.monotonic``. Tier 4 falls back to local wall
    time only when within ``(0, 604_800_000]`` ms, otherwise using a safe bounded interval.
    """

    def __init__(
        self,
        *,
        monotonic_ms: Callable[[], int] | None = None,
        wall_ms: Callable[[], int] | None = None,
    ) -> None:
        """Create a clock estimator with optional injectable monotonic and wall clocks."""
        self._monotonic_ms = monotonic_ms or _default_monotonic_ms
        self._wall_ms = wall_ms or _default_wall_ms
        self._lock = threading.Lock()
        self._offset_ms: int | None = None
        self._margin_ms: int = 0
        self._sample_mono_ms: int | None = None

    def observe_server_clock(
        self,
        server_now_ms: int,
        *,
        mono_ms: int | None = None,
        margin_ms: int = 0,
    ) -> bool:
        """Anchor server time to the monotonic clock with an optional conservative margin."""
        sample_mono = self._monotonic_ms() if mono_ms is None else mono_ms
        safe_margin = max(0, int(margin_ms))
        with self._lock:
            if (
                self._offset_ms is not None
                and self._margin_ms == 0
                and safe_margin > 0
                and self._sample_mono_ms is not None
                and (sample_mono - self._sample_mono_ms) < _EXACT_SAMPLE_FRESH_MS
            ):
                return False
            self._offset_ms = int(server_now_ms) - int(sample_mono)
            self._margin_ms = safe_margin
            self._sample_mono_ms = int(sample_mono)
            return True

    def remaining_ms(
        self,
        renewal: TemporaryLoginRenewal,
        *,
        transport_sample: tuple[int, int, int] | None = None,
    ) -> int:
        """Estimate milliseconds remaining until ``renewal.expires_at_ms``."""
        mono_now = self._monotonic_ms()

        # Tier 1: Server-supplied remaining_ms / server_now_ms / ttl_ms in ACL RENEW.
        if renewal.remaining_ms is not None:
            self.observe_server_clock(
                renewal.expires_at_ms - renewal.remaining_ms,
                mono_ms=mono_now,
                margin_ms=0,
            )
            return renewal.remaining_ms
        if renewal.server_now_ms is not None:
            self.observe_server_clock(
                renewal.server_now_ms,
                mono_ms=mono_now,
                margin_ms=0,
            )
            return renewal.expires_at_ms - renewal.server_now_ms
        if renewal.ttl_ms is not None:
            self.observe_server_clock(
                renewal.expires_at_ms - renewal.ttl_ms,
                mono_ms=mono_now,
                margin_ms=0,
            )
            return renewal.ttl_ms

        # Tier 2: Transport-observed server clock (HTTP Date header or STARTUP server_now_ms).
        if transport_sample is not None:
            sample_server_ms, sample_mono_ms, sample_margin_ms = transport_sample
            self.observe_server_clock(
                sample_server_ms,
                mono_ms=sample_mono_ms,
                margin_ms=sample_margin_ms,
            )

        # Tier 3: Monotonic projection from any anchored offset (Tier 1, HTTP Date, Flow claim).
        with self._lock:
            offset_ms = self._offset_ms
            margin_ms = self._margin_ms
        if offset_ms is not None:
            estimated_server_now = mono_now + offset_ms
            return (renewal.expires_at_ms - estimated_server_now) - margin_ms

        # Tier 4: Uncalibrated idle native TCP fallback.
        wall_rem = renewal.expires_at_ms - self._wall_ms()
        if 0 < wall_rem <= _MAX_VALID_WALL_REMAINING_MS:
            return wall_rem
        headroom = (
            renewal.max_expires_at_ms - renewal.expires_at_ms
            if renewal.max_expires_at_ms is not None
            else _FALLBACK_MAX_MS
        )
        return min(_FALLBACK_MAX_MS, max(_FALLBACK_MIN_MS, headroom))


def compute_renewal_delay_ms(
    remaining_ms: int,
    *,
    headroom_ms: int | None = None,
    rng: Callable[[], float] | None = None,
) -> int:
    """Compute jittered wait time centered at half of ``remaining_ms`` (±20% of half-time)."""
    draw = random.random() if rng is None else rng()  # nosec B311
    factor = 0.40 + draw * 0.20
    delay_ms = int(remaining_ms * factor)
    if headroom_ms is not None and headroom_ms > 0:
        delay_ms = min(delay_ms, headroom_ms)
    return max(_MIN_DELAY_MS, delay_ms)


def compute_retry_backoff_ms(
    attempt: int,
    *,
    remaining_ms: int | None = None,
    base_ms: int = _DEFAULT_RETRY_BASE_MS,
    max_ms: int = _DEFAULT_RETRY_MAX_MS,
) -> int:
    """Compute capped exponential retry backoff (1s -> 2s -> 4s -> 8s -> 16s -> 30s)."""
    step = max(1, attempt)
    delay = min(max_ms, base_ms * (1 << min(step - 1, 30)))
    if remaining_ms is not None:
        delay = max(_MIN_DELAY_MS, min(delay, remaining_ms // 2))
    return int(delay)


def _is_probe_permanent_refusal(exc: Exception) -> bool:
    if isinstance(exc, HttpError) and (
        exc.status_code in {401, 403} or exc.error_code == "forbidden"
    ):
        return True
    if isinstance(exc, FerricStoreError):
        lower = str(exc).lower()
        return any(token in lower for token in _PROBE_PERMANENT_TOKENS)
    return False


def _is_active_permanent_auth_error(exc: Exception) -> bool:
    if isinstance(exc, HttpError) and (
        exc.status_code in {401, 403} or exc.error_code == "forbidden"
    ):
        return True
    if isinstance(exc, FerricStoreError):
        lower = str(exc).lower()
        return any(token in lower for token in _ACTIVE_PERMANENT_TOKENS)
    return False


def _is_transient_error(exc: Exception) -> bool:
    if isinstance(
        exc,
        (ConnectionError, TimeoutError, OSError, OverloadedError, RequestOutcomeUnknownError),
    ):
        return True
    if isinstance(exc, HttpError):
        return bool(exc.retryable) or exc.status_code in {None, 408, 429, 500, 502, 503, 504}
    if isinstance(exc, FerricStoreError):
        if exc.retryable:
            return True
        lower = str(exc).lower()
        return any(token in lower for token in _TRANSIENT_TOKENS)
    return False


def _headroom_ms(renewal: TemporaryLoginRenewal) -> int | None:
    if renewal.max_expires_at_ms is None:
        return None
    return renewal.max_expires_at_ms - renewal.expires_at_ms


def _renew_sync(client: Any, username: str) -> TemporaryLoginRenewal:
    renew = getattr(client, "renew_temporary_login", None)
    if callable(renew):
        return renew(username, ttl_seconds=_PROBE_TTL_SECONDS)  # type: ignore[no-any-return]
    raw = client.execute_command("ACL", "RENEW", username, "TTL", str(_PROBE_TTL_SECONDS))
    return TemporaryLoginRenewal.from_resp(raw)


async def _renew_async(client: Any, username: str) -> TemporaryLoginRenewal:
    renew = getattr(client, "renew_temporary_login", None)
    if callable(renew):
        result = renew(username, ttl_seconds=_PROBE_TTL_SECONDS)
        if inspect.isawaitable(result):
            result = await result
        return result  # type: ignore[no-any-return]
    raw = client.execute_command("ACL", "RENEW", username, "TTL", str(_PROBE_TTL_SECONDS))
    if inspect.isawaitable(raw):
        raw = await raw
    return TemporaryLoginRenewal.from_resp(raw)


class LoginKeeper:
    """Background daemon thread that keeps a sync worker's temporary login alive."""

    def __init__(
        self,
        client: Any,
        *,
        on_drain: Callable[[LoginExpiringEvent], Any],
        on_login_expiring: LoginExpiringCallback | None = None,
        clock: LoginClock | None = None,
        rng: Callable[[], float] | None = None,
        retry_base_ms: int = _DEFAULT_RETRY_BASE_MS,
        retry_max_ms: int = _DEFAULT_RETRY_MAX_MS,
        username: str | None = None,
    ) -> None:
        """Create a login keeper for ``client`` without starting any thread yet."""
        self._client = client
        self._username = client_username(client) if username is None else username
        self._on_drain = on_drain
        self._on_login_expiring = on_login_expiring
        self._clock = clock or LoginClock()
        self._rng = rng
        self._retry_base_ms = retry_base_ms
        self._retry_max_ms = retry_max_ms
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._stopped = False
        self._closed = False
        self._active = False
        self._triggered = False
        self._last_renewal: TemporaryLoginRenewal | None = None
        self._next_wake_mono: float | None = None

    @property
    def username(self) -> str | None:
        """Username probed by this keeper, if any."""
        return self._username

    def start(self) -> None:
        """Start the renewal thread if the client uses a non-default username."""
        if not should_probe_login(self._username):
            return
        with self._lock:
            if self._closed:
                return
            if self._thread is not None and self._thread.is_alive():
                return
            self._stopped = False
            self._triggered = False
            self._wake.clear()
            thread = threading.Thread(
                target=self._run,
                name="ferricstore-worker-login",
                daemon=True,
            )
            self._thread = thread
            try:
                thread.start()
            except RuntimeError:
                self._thread = None

    def observe_claimed_jobs(self, jobs: Sequence[Any], *, lease_ms: int) -> None:
        """Calibrate server clock from claimed jobs and wake early if renewal is needed sooner."""
        if not jobs or lease_ms <= 0:
            return
        with self._lock:
            if self._closed or self._stopped or not self._active:
                return
            renewal = self._last_renewal
            current_deadline = self._next_wake_mono
        server_now_ms = extract_claimed_server_now_ms(jobs, lease_ms)
        if server_now_ms is None:
            return
        self._clock.observe_server_clock(server_now_ms, margin_ms=0)
        if renewal is None:
            return
        rem_ms = self._clock.remaining_ms(renewal)
        delay_ms = compute_renewal_delay_ms(
            rem_ms,
            headroom_ms=_headroom_ms(renewal),
            rng=self._rng,
        )
        candidate_deadline = time.monotonic() + delay_ms / 1000.0
        with self._lock:
            if self._closed or self._stopped or not self._active:
                return
            if current_deadline is None or candidate_deadline < current_deadline - 0.05:
                self._next_wake_mono = candidate_deadline
                self._wake.set()

    def stop(self) -> None:
        """Signal the renewal loop to stop without blocking."""
        with self._lock:
            self._stopped = True
            self._wake.set()

    def close(self, timeout: float = _CLOSE_JOIN_TIMEOUT_S) -> None:
        """Stop the renewal thread permanently and wait briefly for it to exit."""
        with self._lock:
            self._closed = True
            self._stopped = True
            thread = self._thread
            self._wake.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=min(max(timeout, 0.0), _CLOSE_JOIN_TIMEOUT_S))

    def _run(self) -> None:
        current = threading.current_thread()
        username = self._username
        if not should_probe_login(username):
            return
        assert_username = str(username)
        try:
            renewal = self._probe_loop(assert_username)
            if renewal is None:
                return
            self._active_loop(assert_username, renewal)
        finally:
            with self._lock:
                self._active = False
                self._next_wake_mono = None
                if self._thread is current:
                    self._thread = None

    def _probe_loop(self, username: str) -> TemporaryLoginRenewal | None:
        attempt = 0
        while not self._is_halted():
            try:
                renewal = _renew_sync(self._client, username)
            except Exception as exc:
                if self._is_halted():
                    return None
                if _is_probe_permanent_refusal(exc) or not _is_transient_error(exc):
                    return None
                attempt += 1
                delay_ms = compute_retry_backoff_ms(
                    attempt,
                    base_ms=self._retry_base_ms,
                    max_ms=self._retry_max_ms,
                )
                self._wait_ms(delay_ms)
                continue

            if renewal.max_expires_at_ms is None:
                return None
            with self._lock:
                self._active = True
                self._last_renewal = renewal
            if renewal.expires_at_ms >= renewal.max_expires_at_ms:
                self._trigger_drain(renewal, reason="max_lifetime_reached")
                return None
            return renewal
        return None

    def _active_loop(self, username: str, renewal: TemporaryLoginRenewal) -> None:
        attempt = 0
        while not self._is_halted():
            if attempt == 0:
                rem_ms = self._clock.remaining_ms(
                    renewal,
                    transport_sample=transport_server_clock_sample(self._client),
                )
                delay_ms = compute_renewal_delay_ms(
                    rem_ms,
                    headroom_ms=_headroom_ms(renewal),
                    rng=self._rng,
                )
                self._wait_until_scheduled(time.monotonic() + delay_ms / 1000.0)
            else:
                rem_ms = self._clock.remaining_ms(
                    renewal,
                    transport_sample=transport_server_clock_sample(self._client),
                )
                delay_ms = compute_retry_backoff_ms(
                    attempt,
                    remaining_ms=rem_ms,
                    base_ms=self._retry_base_ms,
                    max_ms=self._retry_max_ms,
                )
                self._wait_ms(delay_ms)

            if self._is_halted():
                return
            try:
                renewal = _renew_sync(self._client, username)
            except Exception as exc:
                if self._is_halted():
                    return
                if _is_active_permanent_auth_error(exc):
                    self._trigger_drain(renewal, reason="revoked_or_expired")
                    return
                attempt += 1
                continue

            attempt = 0
            with self._lock:
                self._last_renewal = renewal
            if (
                renewal.max_expires_at_ms is not None
                and renewal.expires_at_ms >= renewal.max_expires_at_ms
            ):
                self._trigger_drain(renewal, reason="max_lifetime_reached")
                return

    def _wait_until_scheduled(self, target_mono: float) -> None:
        with self._lock:
            self._next_wake_mono = target_mono
        while not self._is_halted():
            with self._lock:
                deadline = self._next_wake_mono
                self._wake.clear()
            if deadline is None:
                return
            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                return
            wait_s = min(remaining_s, threading.TIMEOUT_MAX) if math.isfinite(remaining_s) else None
            self._wake.wait(wait_s)

    def _wait_ms(self, delay_ms: int) -> None:
        deadline = time.monotonic() + max(delay_ms, 0) / 1000.0
        while not self._is_halted():
            with self._lock:
                self._wake.clear()
            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                return
            self._wake.wait(min(remaining_s, threading.TIMEOUT_MAX))

    def _is_halted(self) -> bool:
        with self._lock:
            return self._closed or self._stopped

    def _trigger_drain(self, renewal: TemporaryLoginRenewal, *, reason: str) -> None:
        with self._lock:
            if self._triggered:
                return
            self._triggered = True
        event = LoginExpiringEvent(
            username=renewal.username,
            expires_at_ms=renewal.expires_at_ms,
            max_expires_at_ms=renewal.max_expires_at_ms,
            reason=reason,
        )
        try:
            self._on_drain(event)
        except Exception:
            logger.warning(
                "Error triggering worker drain for expiring login %s (%s)",
                event.username,
                event.reason,
                exc_info=True,
            )
        callback = self._on_login_expiring
        if callback is not None:
            try:
                callback(event)
            except Exception:
                logger.warning(
                    "on_login_expiring callback failed for login %s (%s)",
                    event.username,
                    event.reason,
                    exc_info=True,
                )


class AsyncLoginKeeper:
    """Background asyncio task that keeps an async worker's temporary login alive."""

    def __init__(
        self,
        client: Any,
        *,
        on_drain: Callable[[LoginExpiringEvent], Any],
        on_login_expiring: LoginExpiringCallback | None = None,
        clock: LoginClock | None = None,
        rng: Callable[[], float] | None = None,
        retry_base_ms: int = _DEFAULT_RETRY_BASE_MS,
        retry_max_ms: int = _DEFAULT_RETRY_MAX_MS,
        username: str | None = None,
    ) -> None:
        """Create an async login keeper for ``client`` without scheduling any task yet."""
        self._client = client
        self._username = client_username(client) if username is None else username
        self._on_drain = on_drain
        self._on_login_expiring = on_login_expiring
        self._clock = clock or LoginClock()
        self._rng = rng
        self._retry_base_ms = retry_base_ms
        self._retry_max_ms = retry_max_ms
        self._task: asyncio.Task[None] | None = None
        self._wake: asyncio.Event | None = None
        self._stopped = False
        self._closed = False
        self._active = False
        self._triggered = False
        self._last_renewal: TemporaryLoginRenewal | None = None
        self._next_wake_mono: float | None = None

    @property
    def username(self) -> str | None:
        """Username probed by this keeper, if any."""
        return self._username

    def start(self) -> None:
        """Schedule the renewal task on the running loop if using a non-default username."""
        if not should_probe_login(self._username) or self._closed:
            return
        if self._task is not None and not self._task.done():
            return

        aio = _asyncio()
        try:
            loop = aio.get_running_loop()
        except RuntimeError:
            return
        self._stopped = False
        self._triggered = False
        self._wake = aio.Event()
        self._task = loop.create_task(self._run(), name="ferricstore-worker-login")

    def observe_claimed_jobs(self, jobs: Sequence[Any], *, lease_ms: int) -> None:
        """Calibrate server clock from claimed jobs and wake early if renewal is needed sooner."""
        if self._closed or self._stopped or not self._active or not jobs or lease_ms <= 0:
            return
        renewal = self._last_renewal
        if renewal is None:
            return
        server_now_ms = extract_claimed_server_now_ms(jobs, lease_ms)
        if server_now_ms is None:
            return
        self._clock.observe_server_clock(server_now_ms, margin_ms=0)
        rem_ms = self._clock.remaining_ms(renewal)
        delay_ms = compute_renewal_delay_ms(
            rem_ms,
            headroom_ms=_headroom_ms(renewal),
            rng=self._rng,
        )
        candidate_deadline = time.monotonic() + delay_ms / 1000.0
        if self._next_wake_mono is None or candidate_deadline < self._next_wake_mono - 0.05:
            self._next_wake_mono = candidate_deadline
            if self._wake is not None:
                self._wake.set()

    def stop(self) -> None:
        """Cancel the renewal task without awaiting it."""
        self._stopped = True
        if self._wake is not None:
            self._wake.set()
        task = self._task
        if task is not None and not task.done():
            try:
                current = _asyncio().current_task()
            except RuntimeError:
                current = None
            if task is not current:
                task.cancel()

    async def stop_and_wait(self) -> None:
        """Stop the renewal task and await its exit without permanently closing the keeper."""
        self._stopped = True
        if self._wake is not None:
            self._wake.set()
        task = self._task
        self._task = None
        if task is None:
            return

        aio = _asyncio()
        current = aio.current_task()
        if task is current:
            return
        if not task.done():
            task.cancel()
        await aio.gather(task, return_exceptions=True)

    async def close(self) -> None:
        """Stop the renewal task permanently and await its cleanup."""
        self._closed = True
        await self.stop_and_wait()

    async def _run(self) -> None:
        aio = _asyncio()
        username = self._username
        if not should_probe_login(username):
            return
        assert_username = str(username)
        try:
            renewal = await self._probe_loop(assert_username)
            if renewal is None:
                return
            await self._active_loop(assert_username, renewal)
        except aio.CancelledError:
            return
        finally:
            self._active = False
            self._next_wake_mono = None
            current = aio.current_task()
            if self._task is current:
                self._task = None

    async def _probe_loop(self, username: str) -> TemporaryLoginRenewal | None:
        attempt = 0
        while not (self._closed or self._stopped):
            try:
                renewal = await _renew_async(self._client, username)
            except Exception as exc:
                if self._closed or self._stopped:
                    return None
                if _is_probe_permanent_refusal(exc) or not _is_transient_error(exc):
                    return None
                attempt += 1
                delay_ms = compute_retry_backoff_ms(
                    attempt,
                    base_ms=self._retry_base_ms,
                    max_ms=self._retry_max_ms,
                )
                await self._wait_ms(delay_ms)
                continue

            if renewal.max_expires_at_ms is None:
                return None
            self._active = True
            self._last_renewal = renewal
            if renewal.expires_at_ms >= renewal.max_expires_at_ms:
                await self._trigger_drain(renewal, reason="max_lifetime_reached")
                return None
            return renewal
        return None

    async def _active_loop(self, username: str, renewal: TemporaryLoginRenewal) -> None:
        attempt = 0
        while not (self._closed or self._stopped):
            if attempt == 0:
                rem_ms = self._clock.remaining_ms(
                    renewal,
                    transport_sample=transport_server_clock_sample(self._client),
                )
                delay_ms = compute_renewal_delay_ms(
                    rem_ms,
                    headroom_ms=_headroom_ms(renewal),
                    rng=self._rng,
                )
                await self._wait_until_scheduled(time.monotonic() + delay_ms / 1000.0)
            else:
                rem_ms = self._clock.remaining_ms(
                    renewal,
                    transport_sample=transport_server_clock_sample(self._client),
                )
                delay_ms = compute_retry_backoff_ms(
                    attempt,
                    remaining_ms=rem_ms,
                    base_ms=self._retry_base_ms,
                    max_ms=self._retry_max_ms,
                )
                await self._wait_ms(delay_ms)

            if self._closed or self._stopped:
                return
            try:
                renewal = await _renew_async(self._client, username)
            except Exception as exc:
                if self._closed or self._stopped:
                    return
                if _is_active_permanent_auth_error(exc):
                    await self._trigger_drain(renewal, reason="revoked_or_expired")
                    return
                attempt += 1
                continue

            attempt = 0
            self._last_renewal = renewal
            if (
                renewal.max_expires_at_ms is not None
                and renewal.expires_at_ms >= renewal.max_expires_at_ms
            ):
                await self._trigger_drain(renewal, reason="max_lifetime_reached")
                return

    async def _wait_until_scheduled(self, target_mono: float) -> None:
        aio = _asyncio()
        self._next_wake_mono = target_mono
        wake = self._wake
        while not (self._closed or self._stopped):
            deadline = self._next_wake_mono
            if deadline is None:
                return
            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                return
            if wake is None:
                await aio.sleep(remaining_s)
                return
            wake.clear()
            with contextlib.suppress(aio.TimeoutError):
                await aio.wait_for(wake.wait(), timeout=remaining_s)

    async def _wait_ms(self, delay_ms: int) -> None:
        aio = _asyncio()
        deadline = time.monotonic() + max(delay_ms, 0) / 1000.0
        wake = self._wake
        while not (self._closed or self._stopped):
            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                return
            if wake is None:
                await aio.sleep(remaining_s)
                return
            wake.clear()
            with contextlib.suppress(aio.TimeoutError):
                await aio.wait_for(wake.wait(), timeout=remaining_s)

    async def _trigger_drain(self, renewal: TemporaryLoginRenewal, *, reason: str) -> None:
        if self._triggered:
            return
        self._triggered = True
        event = LoginExpiringEvent(
            username=renewal.username,
            expires_at_ms=renewal.expires_at_ms,
            max_expires_at_ms=renewal.max_expires_at_ms,
            reason=reason,
        )
        try:
            outcome = self._on_drain(event)
            if inspect.isawaitable(outcome):
                await outcome
        except Exception:
            logger.warning(
                "Error triggering async worker drain for expiring login %s (%s)",
                event.username,
                event.reason,
                exc_info=True,
            )
        callback = self._on_login_expiring
        if callback is not None:
            try:
                outcome = callback(event)
                if inspect.isawaitable(outcome):
                    await outcome
            except Exception:
                logger.warning(
                    "on_login_expiring callback failed for login %s (%s)",
                    event.username,
                    event.reason,
                    exc_info=True,
                )


__all__ = [
    "AsyncLoginKeeper",
    "LoginClock",
    "LoginKeeper",
    "client_username",
    "compute_renewal_delay_ms",
    "compute_retry_backoff_ms",
    "extract_claimed_server_now_ms",
    "should_probe_login",
    "transport_server_clock_sample",
]
