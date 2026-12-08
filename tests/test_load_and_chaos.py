from __future__ import annotations

from collections import Counter

from scripts.load_and_chaos import (
    RequestSample,
    format_markdown_summary,
    parse_cns_ymq_body,
    percentile,
    summarize_samples,
    tenant_pool_for_cells,
)


def test_tenant_pool_is_interleaved_across_cells_every_tick() -> None:
    pool = tenant_pool_for_cells(shard_count=3, per_cell=100)
    assert len(pool) == 300

    rps = 60
    for sec in range(1, 11):
        window = [pool[((sec - 1) * rps + idx) % len(pool)][0] for idx in range(rps)]
        counts = Counter(window)
        assert counts == {"cell-1": 20, "cell-2": 20, "cell-3": 20}, (
            f"Second {sec} was unbalanced: {counts}"
        )

    pool_2 = tenant_pool_for_cells(shard_count=2, per_cell=100)
    assert len(pool_2) == 200
    window_2 = [pool_2[idx][0] for idx in range(60)]
    assert Counter(window_2) == {"cell-1": 30, "cell-2": 30}


def test_summarize_samples_handles_empty_cell_and_599_client_timeouts() -> None:
    assert percentile([], 95.0) == 0.0
    assert percentile([10.0, 20.0, 30.0, 40.0, 50.0], 95.0) == 50.0

    samples = [
        RequestSample(1, "cell-1", 503, 1.8, "CIRCUIT_OPEN"),
        RequestSample(1, "cell-1", 599, 5000.0, "CLIENT_TIMEOUT"),
        RequestSample(1, "cell-1", 500, 12.0, "ERROR"),
        RequestSample(1, "cell-2", 200, 12.0, "OK"),
        RequestSample(1, "cell-2", 200, 18.0, "OK"),
    ]
    summary = summarize_samples(samples, ["cell-1", "cell-2", "cell-3"])

    assert summary["cell-1"]["total"] == 3
    assert summary["cell-1"]["ok"] == 0
    assert summary["cell-1"]["http_503"] == 1
    assert summary["cell-1"]["timeouts_599"] == 1
    assert summary["cell-1"]["other_errors"] == 1
    assert summary["cell-1"]["by_state"] == {
        "CIRCUIT_OPEN": 1,
        "CLIENT_TIMEOUT": 1,
        "ERROR": 1,
    }
    assert summary["cell-1"]["success_pct"] == 0.0

    assert summary["cell-2"]["success_pct"] == 100.0
    assert summary["cell-2"]["by_state"] == {"OK": 2}

    # Empty cell handled gracefully without ZeroDivisionError
    assert summary["cell-3"]["total"] == 0
    assert summary["cell-3"]["success_pct"] == 0.0
    assert summary["cell-3"]["p95_ms"] == 0.0

    md = format_markdown_summary(summary)
    assert "`cell-1`" in md
    assert "Таймауты (599)" in md
    assert "100.00%" in md


def test_parse_cns_ymq_body_supports_raw_json_sns_envelope_and_invalid_json() -> None:
    raw = '{"event":"CELL_DEGRADED","cell_id":"cell-1"}'
    assert parse_cns_ymq_body(raw) == {"event": "CELL_DEGRADED", "cell_id": "cell-1"}

    wrapped = '{"Type":"Notification","Message":"{\\"event\\":\\"CELL_RECOVERED\\",\\"cell_id\\":\\"cell-1\\"}"}'
    assert parse_cns_ymq_body(wrapped) == {"event": "CELL_RECOVERED", "cell_id": "cell-1"}

    assert parse_cns_ymq_body("malformed") == {"raw": "malformed"}
