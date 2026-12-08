from __future__ import annotations

import threading
import time

import pytest

from app.resilience import (
    BulkheadRejectedError,
    CellCircuitBreaker,
    CellIsolationManager,
    CellState,
    CellStateTransition,
    CircuitBreakerOpenError,
)


class FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_circuit_breaker_full_lifecycle_and_events() -> None:
    clock = FakeClock()
    events: list[CellStateTransition] = []
    cb = CellCircuitBreaker(
        "cell-1",
        failure_threshold=3,
        open_duration_s=10.0,
        half_open_max_probes=1,
        time_fn=clock,
        on_transition=events.append,
    )

    assert cb.state == CellState.CLOSED

    for i in range(2):
        ticket = cb.before_call()
        assert bool(ticket) is False
        cb.record_failure(f"timeout-{i}", ticket)
    assert cb.state == CellState.CLOSED
    assert events == []

    # 3rd failure trips circuit to OPEN and emits CELL_DEGRADED
    ticket = cb.before_call()
    assert bool(ticket) is False
    cb.record_failure("tcp blackhole", ticket)
    assert cb.state == CellState.OPEN
    assert [e.event_type for e in events] == ["CELL_DEGRADED"]

    # Requests fail fast while OPEN
    with pytest.raises(CircuitBreakerOpenError) as exc_info:
        cb.before_call()
    assert exc_info.value.cell_id == "cell-1"
    assert exc_info.value.retry_after_s == pytest.approx(10.0)

    # After cooldown, transitions to HALF_OPEN and limits concurrent probes
    clock.advance(10.5)
    assert cb.state == CellState.HALF_OPEN
    probe1 = cb.before_call()
    assert bool(probe1) is True
    with pytest.raises(CircuitBreakerOpenError):
        cb.before_call()

    # Failed probe re-opens the breaker
    cb.record_failure("still blackholed", probe1)
    assert cb.state == CellState.OPEN
    assert events[-1].event_type == "CELL_PROBE_FAILED"

    # Next cooldown + successful probe closes the breaker and emits CELL_RECOVERED
    clock.advance(10.0)
    probe2 = cb.before_call()
    assert bool(probe2) is True
    cb.record_success(probe2)
    assert cb.state == CellState.CLOSED
    assert events[-1].event_type == "CELL_RECOVERED"


def test_half_open_stale_closed_failure_does_not_reopen_or_close_probe_epoch() -> None:
    clock = FakeClock()
    events: list[CellStateTransition] = []
    cb = CellCircuitBreaker(
        "cell-1",
        failure_threshold=2,
        open_duration_s=10.0,
        half_open_max_probes=1,
        time_fn=clock,
        on_transition=events.append,
    )

    # Stale request started in CLOSED before the outage
    stale_closed_ticket = cb.before_call()
    assert stale_closed_ticket.is_probe is False

    # Other requests trip the breaker to OPEN
    t1 = cb.before_call()
    cb.record_failure("err1", t1)
    t2 = cb.before_call()
    cb.record_failure("err2", t2)
    assert cb.state == CellState.OPEN

    # Cooldown elapses and a real HALF_OPEN probe starts
    clock.advance(10.5)
    probe = cb.before_call()
    assert probe.is_probe is True
    assert cb.state == CellState.HALF_OPEN

    # Stale CLOSED request finishes with failure or success — MUST NOT alter HALF_OPEN!
    cb.record_failure("late stale failure", stale_closed_ticket)
    assert cb.state == CellState.HALF_OPEN
    assert [e.event_type for e in events] == ["CELL_DEGRADED"]

    cb.record_success(stale_closed_ticket)
    assert cb.state == CellState.HALF_OPEN
    assert [e.event_type for e in events] == ["CELL_DEGRADED"]

    # The genuine probe closes the breaker
    cb.record_success(probe)
    assert cb.state == CellState.CLOSED
    assert [e.event_type for e in events] == ["CELL_DEGRADED", "CELL_RECOVERED"]


def test_half_open_concurrent_probes_epoch_isolation() -> None:
    clock = FakeClock()
    events: list[CellStateTransition] = []
    cb = CellCircuitBreaker(
        "cell-1",
        failure_threshold=1,
        open_duration_s=10.0,
        half_open_max_probes=2,
        time_fn=clock,
        on_transition=events.append,
    )

    # Trip to OPEN
    cb.record_failure("initial", cb.before_call())
    assert cb.state == CellState.OPEN

    # Epoch 1 HALF_OPEN: admit two concurrent probes
    clock.advance(10.0)
    probe_e1_slow = cb.before_call()
    probe_e1_fast = cb.before_call()
    assert probe_e1_slow.epoch == probe_e1_fast.epoch

    # Fast probe fails -> re-opens breaker
    cb.record_failure("e1 fast fail", probe_e1_fast)
    assert cb.state == CellState.OPEN

    # Epoch 2 HALF_OPEN: admit one probe
    clock.advance(10.0)
    probe_e2_a = cb.before_call()
    assert probe_e2_a.epoch > probe_e1_slow.epoch

    # Slow probe from Epoch 1 completes -> MUST NOT decrement Epoch 2 inflight or close/reopen Epoch 2!
    cb.record_success(probe_e1_slow)
    assert cb.state == CellState.HALF_OPEN
    assert cb.snapshot()["half_open_inflight"] == 1

    # Admit 2nd probe in Epoch 2; 1st succeeds (closes), 2nd fails right after -> must NOT trigger CELL_DEGRADED
    probe_e2_b = cb.before_call()
    cb.record_success(probe_e2_a)
    assert cb.state == CellState.CLOSED

    cb.record_failure("late 2nd probe fail", probe_e2_b)
    assert cb.state == CellState.CLOSED
    assert [e.event_type for e in events] == [
        "CELL_DEGRADED",
        "CELL_PROBE_FAILED",
        "CELL_RECOVERED",
    ]


def test_half_open_probe_base_exception_releases_probe_slot() -> None:
    clock = FakeClock()
    mgr = CellIsolationManager(
        ["cell-1"],
        cb_failure_threshold=1,
        cb_open_duration_s=10.0,
        cb_half_open_max_probes=1,
        retry_attempts=1,
        time_fn=clock,
        sleep_fn=lambda _s: None,
    )

    with pytest.raises(RuntimeError):
        mgr.execute("cell-1", lambda: (_ for _ in ()).throw(RuntimeError("down")))
    assert mgr.snapshot()["cells"]["cell-1"]["circuit_breaker"]["state"] == "OPEN"

    clock.advance(10.5)

    def _abort() -> None:
        raise KeyboardInterrupt("aborted probe")

    with pytest.raises(KeyboardInterrupt):
        mgr.execute("cell-1", _abort)

    # Probe slot must have been released so a subsequent probe can recover the cell
    assert mgr.snapshot()["cells"]["cell-1"]["circuit_breaker"]["half_open_inflight"] == 0
    assert mgr.execute("cell-1", lambda: "recovered") == "recovered"
    assert mgr.snapshot()["cells"]["cell-1"]["circuit_breaker"]["state"] == "CLOSED"


def test_on_transition_callback_error_does_not_retry_or_fail_succeeded_call() -> None:
    clock = FakeClock()
    calls = {"fn": 0, "cb": 0}

    def broken_callback(transition: CellStateTransition) -> None:
        calls["cb"] += 1
        if transition.event_type == "CELL_RECOVERED":
            raise RuntimeError("CNS callback boom")

    mgr = CellIsolationManager(
        ["cell-1"],
        cb_failure_threshold=1,
        cb_open_duration_s=10.0,
        cb_half_open_max_probes=1,
        retry_attempts=2,
        time_fn=clock,
        sleep_fn=lambda _s: None,
        on_transition=broken_callback,
    )

    with pytest.raises(RuntimeError):
        mgr.execute("cell-1", lambda: (_ for _ in ()).throw(RuntimeError("trip")))

    clock.advance(10.5)

    def ok_probe() -> str:
        calls["fn"] += 1
        return "ok"

    assert mgr.execute("cell-1", ok_probe) == "ok"
    assert calls["fn"] == 1
    assert calls["cb"] == 2
    assert mgr.snapshot()["cells"]["cell-1"]["circuit_breaker"]["state"] == "CLOSED"


def test_interleaved_success_resets_consecutive_failure_counter() -> None:
    cb = CellCircuitBreaker("cell-1", failure_threshold=3, open_duration_s=10.0)
    for _ in range(2):
        cb.record_failure("err", cb.before_call())
    assert cb.state == CellState.CLOSED

    cb.record_success(cb.before_call())
    assert cb.snapshot()["consecutive_failures"] == 0

    for _ in range(2):
        cb.record_failure("err", cb.before_call())
    assert cb.state == CellState.CLOSED
    assert cb.snapshot()["consecutive_failures"] == 2


def test_bulkhead_rejection_during_half_open_probe_reopens_breaker() -> None:
    clock = FakeClock()
    events: list[CellStateTransition] = []
    mgr = CellIsolationManager(
        ["cell-1"],
        cell_max_concurrency=1,
        bulkhead_wait_s=0.0,
        cb_failure_threshold=1,
        cb_open_duration_s=10.0,
        cb_half_open_max_probes=1,
        retry_attempts=1,
        time_fn=clock,
        sleep_fn=lambda _s: None,
        on_transition=events.append,
    )

    # Occupy the single bulkhead slot manually to simulate a lingering in-flight request
    mgr._bulkheads["cell-1"].acquire("cell-1")
    try:
        # Trip breaker directly
        cb = mgr._breakers["cell-1"]
        cb.record_failure("trip", cb.before_call())
        assert cb.state == CellState.OPEN

        # Advance to HALF_OPEN; probe gets rejected by saturated bulkhead -> re-opens breaker
        clock.advance(10.5)
        with pytest.raises(BulkheadRejectedError):
            mgr.execute("cell-1", lambda: "never")
        assert cb.state == CellState.OPEN
        assert events[-1].event_type == "CELL_PROBE_FAILED"
    finally:
        mgr._bulkheads["cell-1"].release()


def test_non_idempotent_and_non_retryable_skip_retry() -> None:
    mgr = CellIsolationManager(
        ["cell-1"],
        retry_attempts=3,
        retry_backoff_s=0.0,
        cb_failure_threshold=10,
        sleep_fn=lambda _s: None,
    )

    non_idem_calls = {"n": 0}

    def fail_non_idem() -> None:
        non_idem_calls["n"] += 1
        raise ConnectionError("boom")

    with pytest.raises(ConnectionError):
        mgr.execute("cell-1", fail_non_idem, idempotent=False)
    assert non_idem_calls["n"] == 1

    non_retryable_calls = {"n": 0}

    def fail_non_retryable() -> None:
        non_retryable_calls["n"] += 1
        raise TimeoutError("blackhole")

    with pytest.raises(TimeoutError):
        mgr.execute(
            "cell-1",
            fail_non_retryable,
            idempotent=True,
            is_retryable=lambda _exc: False,
        )
    assert non_retryable_calls["n"] == 1


def test_resilient_mode_isolates_blackholed_cell_from_healthy_cells() -> None:
    clock = FakeClock()
    events: list[CellStateTransition] = []
    mgr = CellIsolationManager(
        ["cell-1", "cell-2", "cell-3"],
        naive_mode=False,
        cell_max_concurrency=2,
        bulkhead_wait_s=0.01,
        cb_failure_threshold=3,
        cb_open_duration_s=10.0,
        retry_attempts=1,
        time_fn=clock,
        sleep_fn=lambda _s: None,
        on_transition=events.append,
    )

    gate = threading.Event()
    entered = threading.Barrier(3)

    def hung_cell1() -> None:
        entered.wait(timeout=2.0)
        gate.wait(timeout=2.0)
        raise TimeoutError("shard1 tcp blackhole")

    threads = [
        threading.Thread(
            target=lambda: pytest.raises(TimeoutError, mgr.execute, "cell-1", hung_cell1)
        )
        for _ in range(2)
    ]
    for t in threads:
        t.start()
    entered.wait(timeout=2.0)

    # 3rd request to cell-1 is rejected fail-fast by cell-1 bulkhead
    with pytest.raises(BulkheadRejectedError) as exc_info:
        mgr.execute("cell-1", lambda: "never")
    assert exc_info.value.cell_id == "cell-1"

    # Healthy cells cell-2 and cell-3 keep 100% availability while cell-1 is blocked
    for cell in ("cell-2", "cell-3"):
        for idx in range(10):
            assert mgr.execute(cell, lambda c=cell, i=idx: f"{c}:{i}") == f"{cell}:{idx}"

    gate.set()
    for t in threads:
        t.join(timeout=2.0)

    # One more failure trips cell-1 circuit breaker to OPEN
    with pytest.raises(TimeoutError):
        mgr.execute("cell-1", lambda: (_ for _ in ()).throw(TimeoutError("shard1 down")))

    snap = mgr.snapshot()
    assert snap["cells"]["cell-1"]["circuit_breaker"]["state"] == "OPEN"
    assert snap["cells"]["cell-2"]["circuit_breaker"]["state"] == "CLOSED"
    assert snap["cells"]["cell-3"]["circuit_breaker"]["state"] == "CLOSED"
    assert snap["cells"]["cell-2"]["counters"]["ok"] == 10
    assert snap["cells"]["cell-3"]["counters"]["ok"] == 10
    assert any(e.event_type == "CELL_DEGRADED" and e.cell_id == "cell-1" for e in events)

    # Fast-fail latency while circuit is OPEN is sub-millisecond (<5 ms)
    t0 = time.perf_counter()
    with pytest.raises(CircuitBreakerOpenError):
        mgr.execute("cell-1", lambda: "skip")
    assert (time.perf_counter() - t0) * 1000 < 5.0


def test_naive_mode_cascades_cell1_hang_into_cell2_and_cell3() -> None:
    mgr = CellIsolationManager(
        ["cell-1", "cell-2", "cell-3"],
        naive_mode=True,
        naive_pool_max_size=2,
        bulkhead_wait_s=0.01,
    )
    gate = threading.Event()
    entered = threading.Barrier(3)

    def hung_cell1() -> str:
        entered.wait(timeout=2.0)
        gate.wait(timeout=2.0)
        return "late"

    threads = [
        threading.Thread(target=mgr.execute, args=("cell-1", hung_cell1))
        for _ in range(2)
    ]
    for t in threads:
        t.start()
    entered.wait(timeout=2.0)

    # In NAIVE mode, hung cell-1 requests exhaust the shared pool and break healthy cell-2 & cell-3
    with pytest.raises(BulkheadRejectedError) as exc2:
        mgr.execute("cell-2", lambda: "ok")
    assert exc2.value.scope == "naive-shared-pool"

    with pytest.raises(BulkheadRejectedError) as exc3:
        mgr.execute("cell-3", lambda: "ok")
    assert exc3.value.scope == "naive-shared-pool"

    gate.set()
    for t in threads:
        t.join(timeout=2.0)


def test_idempotent_retry_survives_transient_intra_shard_failover() -> None:
    mgr = CellIsolationManager(
        ["cell-1", "cell-2", "cell-3"],
        naive_mode=False,
        retry_attempts=2,
        retry_backoff_s=0.0,
        cb_failure_threshold=3,
        sleep_fn=lambda _s: None,
    )
    attempts = {"count": 0}

    def flaky_once() -> str:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise ConnectionError("server closed connection during PG master failover")
        return "committed"

    result = mgr.execute("cell-1", flaky_once, idempotent=True)
    assert result == "committed"
    assert attempts["count"] == 2
    assert mgr.snapshot()["cells"]["cell-1"]["circuit_breaker"]["state"] == "CLOSED"
    assert mgr.snapshot()["cells"]["cell-1"]["counters"]["ok"] == 1
