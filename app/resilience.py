"""Per-cell bulkhead, circuit breaker, and naive/resilient isolation coordinator."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, TypeVar

T = TypeVar("T")
logger = logging.getLogger(__name__)


class CellState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class ProbeTicket:
    """Token returned by before_call() binding an outcome to its state-machine epoch."""

    is_probe: bool
    epoch: int

    def __bool__(self) -> bool:
        return self.is_probe


class CellIsolationError(RuntimeError):
    """Base error raised when a cell rejects a request fail-fast."""

    def __init__(self, cell_id: str, reason: str, message: str) -> None:
        super().__init__(message)
        self.cell_id = cell_id
        self.reason = reason


class CircuitBreakerOpenError(CellIsolationError):
    """Raised immediately (<5 ms) when a cell's circuit breaker is OPEN."""

    def __init__(self, cell_id: str, retry_after_s: float) -> None:
        self.retry_after_s = max(0.0, retry_after_s)
        super().__init__(
            cell_id=cell_id,
            reason="CIRCUIT_OPEN",
            message=f"Cell {cell_id} circuit breaker is OPEN (retry after {self.retry_after_s:.1f}s)",
        )


class BulkheadRejectedError(CellIsolationError):
    """Raised when a cell's concurrency bulkhead (or naive shared pool) is saturated."""

    def __init__(self, cell_id: str, max_concurrency: int, scope: str = "cell") -> None:
        self.max_concurrency = max_concurrency
        self.scope = scope
        super().__init__(
            cell_id=cell_id,
            reason="BULKHEAD_FULL",
            message=f"{scope} bulkhead saturated for {cell_id} (limit={max_concurrency})",
        )


@dataclass(frozen=True)
class CellStateTransition:
    cell_id: str
    old_state: CellState
    new_state: CellState
    event_type: str
    reason: str
    timestamp: float


StateChangeCallback = Callable[[CellStateTransition], None]


class CellCircuitBreaker:
    """Thread-safe Closed / Open / Half-Open circuit breaker with epoch-guarded probes."""

    def __init__(
        self,
        cell_id: str,
        *,
        failure_threshold: int = 5,
        open_duration_s: float = 10.0,
        half_open_max_probes: int = 1,
        time_fn: Callable[[], float] = time.monotonic,
        on_transition: StateChangeCallback | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if open_duration_s <= 0:
            raise ValueError("open_duration_s must be > 0")
        if half_open_max_probes < 1:
            raise ValueError("half_open_max_probes must be >= 1")

        self.cell_id = cell_id
        self.failure_threshold = failure_threshold
        self.open_duration_s = open_duration_s
        self.half_open_max_probes = half_open_max_probes
        self._time = time_fn
        self._on_transition = on_transition

        self._lock = threading.Lock()
        self._state = CellState.CLOSED
        self._epoch = 0
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_inflight = 0
        self._degraded_trips = 0

    @property
    def state(self) -> CellState:
        with self._lock:
            return self._effective_state_locked(self._time())

    def _effective_state_locked(self, now: float) -> CellState:
        if (
            self._state == CellState.OPEN
            and self._opened_at is not None
            and (now - self._opened_at) >= self.open_duration_s
        ):
            return CellState.HALF_OPEN
        return self._state

    @staticmethod
    def _unpack_ticket(
        ticket: bool | ProbeTicket,
        was_probe: bool | None,
        epoch: int | None,
    ) -> tuple[bool, int | None]:
        if isinstance(ticket, ProbeTicket):
            is_probe = ticket.is_probe if was_probe is None else was_probe
            call_epoch = ticket.epoch if epoch is None else epoch
            return is_probe, call_epoch
        is_probe = bool(ticket) if was_probe is None else was_probe
        return is_probe, epoch

    def _emit_transition(self, transition: CellStateTransition | None) -> None:
        if transition is None or self._on_transition is None:
            return
        try:
            self._on_transition(transition)
        except Exception:
            logger.exception(
                "on_transition callback failed for %s (%s)",
                transition.cell_id,
                transition.event_type,
            )

    def before_call(self) -> ProbeTicket:
        """Authorize a request or raise CircuitBreakerOpenError.

        Returns a ProbeTicket (truthy when admitted as a HALF_OPEN probe).
        """
        with self._lock:
            now = self._time()
            if self._state == CellState.OPEN:
                elapsed = now - (self._opened_at or now)
                if elapsed < self.open_duration_s:
                    raise CircuitBreakerOpenError(
                        self.cell_id, self.open_duration_s - elapsed
                    )
                self._state = CellState.HALF_OPEN
                self._epoch += 1
                self._half_open_inflight = 0

            if self._state == CellState.HALF_OPEN:
                if self._half_open_inflight >= self.half_open_max_probes:
                    raise CircuitBreakerOpenError(self.cell_id, 0.5)
                self._half_open_inflight += 1
                return ProbeTicket(is_probe=True, epoch=self._epoch)

            return ProbeTicket(is_probe=False, epoch=self._epoch)

    def record_success(
        self,
        ticket: bool | ProbeTicket = False,
        *,
        was_probe: bool | None = None,
        epoch: int | None = None,
    ) -> None:
        is_probe, call_epoch = self._unpack_ticket(ticket, was_probe, epoch)
        transition: CellStateTransition | None = None

        with self._lock:
            old_state = self._state
            if old_state == CellState.HALF_OPEN:
                if not is_probe:
                    # Stale request started in CLOSED must not close a HALF_OPEN probe epoch
                    return
                if call_epoch is not None and call_epoch != self._epoch:
                    # Stale probe from an older HALF_OPEN epoch must be ignored
                    return
                if self._half_open_inflight > 0:
                    self._half_open_inflight -= 1
                self._state = CellState.CLOSED
                self._epoch += 1
                self._consecutive_failures = 0
                self._opened_at = None
                self._half_open_inflight = 0
                transition = CellStateTransition(
                    cell_id=self.cell_id,
                    old_state=old_state,
                    new_state=CellState.CLOSED,
                    event_type="CELL_RECOVERED",
                    reason="Half-open probe succeeded",
                    timestamp=self._time(),
                )
            elif old_state == CellState.CLOSED:
                if is_probe or (call_epoch is not None and call_epoch != self._epoch):
                    return
                self._consecutive_failures = 0

        self._emit_transition(transition)

    def record_failure(
        self,
        reason: str,
        ticket: bool | ProbeTicket = False,
        *,
        was_probe: bool | None = None,
        epoch: int | None = None,
    ) -> None:
        is_probe, call_epoch = self._unpack_ticket(ticket, was_probe, epoch)
        transition: CellStateTransition | None = None

        with self._lock:
            now = self._time()
            old_state = self._state

            if old_state == CellState.HALF_OPEN:
                if not is_probe:
                    # Stale request started in CLOSED must not abort a HALF_OPEN probe epoch
                    return
                if call_epoch is not None and call_epoch != self._epoch:
                    # Stale probe from an older HALF_OPEN epoch must be ignored
                    return
                if self._half_open_inflight > 0:
                    self._half_open_inflight -= 1
                self._state = CellState.OPEN
                self._epoch += 1
                self._opened_at = now
                self._half_open_inflight = 0
                self._consecutive_failures += 1
                transition = CellStateTransition(
                    cell_id=self.cell_id,
                    old_state=old_state,
                    new_state=CellState.OPEN,
                    event_type="CELL_PROBE_FAILED",
                    reason=reason,
                    timestamp=now,
                )
            elif old_state == CellState.CLOSED:
                if is_probe or (call_epoch is not None and call_epoch != self._epoch):
                    # Second concurrent probe failing after first probe already closed the breaker
                    return
                self._consecutive_failures += 1
                if self._consecutive_failures >= self.failure_threshold:
                    self._state = CellState.OPEN
                    self._epoch += 1
                    self._opened_at = now
                    self._degraded_trips += 1
                    transition = CellStateTransition(
                        cell_id=self.cell_id,
                        old_state=old_state,
                        new_state=CellState.OPEN,
                        event_type="CELL_DEGRADED",
                        reason=reason,
                        timestamp=now,
                    )

        self._emit_transition(transition)

    def release_probe_on_abort(self, ticket: ProbeTicket) -> None:
        """Release a HALF_OPEN probe slot if the caller was aborted by BaseException."""
        if not ticket.is_probe:
            return
        with self._lock:
            if (
                self._state == CellState.HALF_OPEN
                and ticket.epoch == self._epoch
                and self._half_open_inflight > 0
            ):
                self._half_open_inflight -= 1

    def reset(self) -> None:
        with self._lock:
            self._state = CellState.CLOSED
            self._epoch += 1
            self._consecutive_failures = 0
            self._opened_at = None
            self._half_open_inflight = 0

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            now = self._time()
            effective = self._effective_state_locked(now)
            retry_after = 0.0
            if effective == CellState.OPEN and self._opened_at is not None:
                retry_after = max(0.0, self.open_duration_s - (now - self._opened_at))
            return {
                "state": effective.value,
                "epoch": self._epoch,
                "consecutive_failures": self._consecutive_failures,
                "degraded_trips": self._degraded_trips,
                "half_open_inflight": self._half_open_inflight,
                "retry_after_s": round(retry_after, 2),
            }


class CellBulkhead:
    """Bounded concurrency gate preventing one degraded shard from exhausting worker slots."""

    def __init__(self, name: str, max_concurrency: int, wait_s: float = 0.05) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self.name = name
        self.max_concurrency = max_concurrency
        self.wait_s = max(0.0, wait_s)
        self._sem = threading.BoundedSemaphore(max_concurrency)
        self._lock = threading.Lock()
        self._inflight = 0
        self._rejected = 0

    def acquire(self, cell_id: str, scope: str = "cell") -> None:
        acquired = (
            self._sem.acquire(timeout=self.wait_s)
            if self.wait_s > 0
            else self._sem.acquire(blocking=False)
        )
        if not acquired:
            with self._lock:
                self._rejected += 1
            raise BulkheadRejectedError(cell_id, self.max_concurrency, scope=scope)
        with self._lock:
            self._inflight += 1

    def release(self) -> None:
        with self._lock:
            if self._inflight > 0:
                self._inflight -= 1
        self._sem.release()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "max_concurrency": self.max_concurrency,
                "inflight": self._inflight,
                "rejected": self._rejected,
            }


class CellIsolationManager:
    """Coordinates either NAIVE shared pooling or RESILIENT per-cell bulkhead + circuit breaker."""

    def __init__(
        self,
        cells: Sequence[str],
        *,
        naive_mode: bool = False,
        naive_pool_max_size: int = 12,
        cell_max_concurrency: int = 8,
        bulkhead_wait_s: float = 0.05,
        cb_failure_threshold: int = 5,
        cb_open_duration_s: float = 10.0,
        cb_half_open_max_probes: int = 1,
        retry_attempts: int = 2,
        retry_backoff_s: float = 0.15,
        time_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        on_transition: StateChangeCallback | None = None,
    ) -> None:
        self.cells = tuple(cells)
        self.naive_mode = naive_mode
        self.retry_attempts = max(1, retry_attempts)
        self.retry_backoff_s = max(0.0, retry_backoff_s)
        self._sleep = sleep_fn
        self._shared_pool = CellBulkhead(
            "naive-shared-pool",
            max_concurrency=naive_pool_max_size,
            wait_s=bulkhead_wait_s,
        )
        self._bulkheads = {
            cell: CellBulkhead(
                cell,
                max_concurrency=cell_max_concurrency,
                wait_s=bulkhead_wait_s,
            )
            for cell in self.cells
        }
        self._breakers = {
            cell: CellCircuitBreaker(
                cell,
                failure_threshold=cb_failure_threshold,
                open_duration_s=cb_open_duration_s,
                half_open_max_probes=cb_half_open_max_probes,
                time_fn=time_fn,
                on_transition=on_transition,
            )
            for cell in self.cells
        }
        self._stats_lock = threading.Lock()
        self._stats = {
            cell: {"ok": 0, "errors": 0, "fast_rejected": 0} for cell in self.cells
        }

    def set_naive_mode(self, enabled: bool) -> None:
        self.naive_mode = enabled

    def reset_all(self) -> None:
        for cb in self._breakers.values():
            cb.reset()

    def execute(
        self,
        cell_id: str,
        fn: Callable[[], T],
        *,
        idempotent: bool = True,
        is_retryable: Callable[[Exception], bool] | None = None,
    ) -> T:
        if cell_id not in self._breakers:
            raise ValueError(f"Unknown cell_id: {cell_id}")

        if self.naive_mode:
            return self._execute_naive(cell_id, fn)
        return self._execute_resilient(
            cell_id, fn, idempotent=idempotent, is_retryable=is_retryable
        )

    def _execute_naive(self, cell_id: str, fn: Callable[[], T]) -> T:
        try:
            self._shared_pool.acquire(cell_id, scope="naive-shared-pool")
        except BulkheadRejectedError:
            self._inc_stat(cell_id, "fast_rejected")
            raise
        try:
            result = fn()
            self._inc_stat(cell_id, "ok")
            return result
        except Exception:
            self._inc_stat(cell_id, "errors")
            raise
        finally:
            self._shared_pool.release()

    def _execute_resilient(
        self,
        cell_id: str,
        fn: Callable[[], T],
        *,
        idempotent: bool,
        is_retryable: Callable[[Exception], bool] | None,
    ) -> T:
        cb = self._breakers[cell_id]
        bh = self._bulkheads[cell_id]

        try:
            ticket = cb.before_call()
        except CircuitBreakerOpenError:
            self._inc_stat(cell_id, "fast_rejected")
            raise

        try:
            bh.acquire(cell_id, scope="cell")
        except BulkheadRejectedError:
            if ticket.is_probe:
                cb.record_failure("bulkhead saturated during probe", ticket)
            self._inc_stat(cell_id, "fast_rejected")
            raise
        except BaseException:
            cb.release_probe_on_abort(ticket)
            raise

        attempts = self.retry_attempts if (idempotent and not ticket.is_probe) else 1
        outcome_recorded = False
        succeeded = False
        result: Any = None
        last_exc: Exception | None = None

        try:
            for attempt in range(1, attempts + 1):
                try:
                    result = fn()
                    succeeded = True
                    break
                except Exception as exc:
                    last_exc = exc
                    retry_ok = (
                        attempt < attempts
                        and (is_retryable(exc) if is_retryable else True)
                    )
                    if retry_ok:
                        if self.retry_backoff_s > 0:
                            self._sleep(self.retry_backoff_s * attempt)
                        continue
                    outcome_recorded = True
                    cb.record_failure(f"{type(exc).__name__}: {exc}", ticket)
                    self._inc_stat(cell_id, "errors")
                    raise

            if succeeded:
                outcome_recorded = True
                cb.record_success(ticket)
                self._inc_stat(cell_id, "ok")
                return result
        finally:
            if not outcome_recorded:
                cb.release_probe_on_abort(ticket)
            bh.release()

        assert last_exc is not None
        raise last_exc

    def _inc_stat(self, cell_id: str, key: str) -> None:
        with self._stats_lock:
            self._stats[cell_id][key] += 1

    def snapshot(self) -> dict[str, Any]:
        with self._stats_lock:
            stats_copy = {k: dict(v) for k, v in self._stats.items()}
        return {
            "naive_mode": self.naive_mode,
            "naive_shared_pool": self._shared_pool.snapshot(),
            "cells": {
                cell: {
                    "circuit_breaker": self._breakers[cell].snapshot(),
                    "bulkhead": self._bulkheads[cell].snapshot(),
                    "counters": stats_copy[cell],
                }
                for cell in self.cells
            },
        }
