#!/usr/bin/env python3
"""Multi-tenant load generator and chaos verification utility for the SPQR cell lab.

Generates configurable paced open-loop traffic (default 60 RPS across 300 tenants evenly
interleaved across cell-1, cell-2, cell-3) and prints per-second Markdown metrics tables
(success %, HTTP 503, client timeouts, p50/p95 latency) per cell.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RequestSample:
    sec: int
    cell_id: str
    status_code: int
    latency_ms: float
    cell_state_header: str


def tenant_pool_for_cells(shard_count: int = 3, per_cell: int = 100) -> list[tuple[str, int]]:
    """Return (cell_id, tenant_id) pairs interleaved round-robin across active cells.

    Interleaving guarantees that any window of `shard_count * k` consecutive requests
    hits every cell with equal rate on every single second.
    """
    ranges = [
        ("cell-1", 1),
        ("cell-2", 1001),
        ("cell-3", 2001),
    ][:shard_count]
    pool: list[tuple[str, int]] = []
    for offset in range(per_cell):
        for cell_id, start in ranges:
            pool.append((cell_id, start + offset))
    return pool


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return ordered[rank]


def summarize_samples(samples: list[RequestSample], cells: list[str]) -> dict[str, dict[str, Any]]:
    by_cell: dict[str, list[RequestSample]] = defaultdict(list)
    for sample in samples:
        by_cell[sample.cell_id].append(sample)

    summary: dict[str, dict[str, Any]] = {}
    for cell_id in cells:
        items = by_cell.get(cell_id, [])
        total = len(items)
        ok = sum(1 for item in items if 200 <= item.status_code < 300)
        http_503 = sum(1 for item in items if item.status_code == 503)
        timeouts_599 = sum(1 for item in items if item.status_code == 599)
        other_errors = total - ok - http_503 - timeouts_599
        latencies = [item.latency_ms for item in items]
        state_counts = dict(Counter(item.cell_state_header for item in items))
        summary[cell_id] = {
            "total": total,
            "ok": ok,
            "http_503": http_503,
            "timeouts_599": timeouts_599,
            "other_errors": other_errors,
            "by_state": state_counts,
            "success_pct": round((ok / total * 100.0), 2) if total else 0.0,
            "p50_ms": round(percentile(latencies, 50.0), 1),
            "p95_ms": round(percentile(latencies, 95.0), 1),
        }
    return summary


def format_markdown_summary(summary: dict[str, dict[str, Any]]) -> str:
    lines = [
        "| Ячейка | Запросов | HTTP 200 | HTTP 503 | Таймауты (599) | Доступность, % | p50, мс | p95, мс |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for cell_id, stats in summary.items():
        lines.append(
            f"| `{cell_id}` | {stats['total']} | {stats['ok']} | {stats['http_503']} | "
            f"{stats.get('timeouts_599', 0)} | {stats['success_pct']:.2f}% | "
            f"{stats['p50_ms']:.1f} | {stats['p95_ms']:.1f} |"
        )
    return "\n".join(lines)


def _send_order_request(
    base_url: str,
    cell_id: str,
    tenant_id: int,
    sec: int,
    timeout_s: float,
) -> RequestSample:
    url = f"{base_url.rstrip('/')}/orders"
    body = json.dumps(
        {
            "tenant_id": tenant_id,
            "amount_cents": random.randint(100, 50000),
            "payload": f"load-sec-{sec}",
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            status = resp.status
            state_hdr = resp.headers.get("X-Cell-State", "OK")
    except urllib.error.HTTPError as err:
        status = err.code
        state_hdr = err.headers.get("X-Cell-State", "ERROR") if err.headers else "ERROR"
    except (urllib.error.URLError, TimeoutError, OSError):
        status = 599
        state_hdr = "CLIENT_TIMEOUT"
    latency_ms = (time.perf_counter() - started) * 1000.0
    return RequestSample(
        sec=sec,
        cell_id=cell_id,
        status_code=status,
        latency_ms=latency_ms,
        cell_state_header=state_hdr,
    )


def run_load(
    *,
    base_url: str,
    rps: int,
    duration_s: int,
    shard_count: int,
    timeout_s: float,
    output_json: str | None = None,
) -> dict[str, Any]:
    """Run paced open-loop load without coordinated omission across cells."""
    pool = tenant_pool_for_cells(shard_count=shard_count, per_cell=100)
    cells = [f"cell-{i}" for i in range(1, shard_count + 1)]
    all_samples: list[RequestSample] = []
    by_sec_completed: dict[int, list[RequestSample]] = defaultdict(list)
    lock = threading.Lock()

    print(f"Starting load: url={base_url} rps={rps} duration={duration_s}s shards={shard_count}")
    header = " | ".join(f"{c} ok%/p95ms" for c in cells)
    print(f"sec | {header}")

    def _on_done(fut: concurrent.futures.Future[RequestSample]) -> None:
        sample = fut.result()
        with lock:
            all_samples.append(sample)
            by_sec_completed[sample.sec].append(sample)

    max_workers = max(32, int(rps * max(2.0, timeout_s + 1.0)))
    all_futures: list[concurrent.futures.Future[RequestSample]] = []
    run_start = time.perf_counter()
    interval = 1.0 / max(1, rps)

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        for sec in range(1, duration_s + 1):
            for idx in range(rps):
                global_idx = (sec - 1) * rps + idx
                target_t = run_start + global_idx * interval
                delay = target_t - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
                cell_id, tenant_id = pool[global_idx % len(pool)]
                fut = executor.submit(
                    _send_order_request, base_url, cell_id, tenant_id, sec, timeout_s
                )
                fut.add_done_callback(_on_done)
                all_futures.append(fut)

            with lock:
                sec_snapshot = list(by_sec_completed.get(sec, []))
            sec_summary = summarize_samples(sec_snapshot, cells)
            row = " | ".join(
                f"{sec_summary[c]['success_pct']:6.1f}% / {sec_summary[c]['p95_ms']:6.1f}ms"
                for c in cells
            )
            print(f"{sec:3d} | {row}", flush=True)

        concurrent.futures.wait(all_futures)

    overall = summarize_samples(all_samples, cells)
    print("\nSummary:")
    print(format_markdown_summary(overall))

    report = {
        "base_url": base_url,
        "rps": rps,
        "duration_s": duration_s,
        "shard_count": shard_count,
        "summary": overall,
    }
    if output_json:
        with open(output_json, "w", encoding="utf-8", newline="\n") as fh:
            json.dump(report, fh, indent=2, ensure_ascii=False)
    return report


def parse_cns_ymq_body(body: str) -> dict[str, Any]:
    """Parse a YMQ message body delivered from Yandex CNS (raw JSON) or AWS SNS/moto envelope.

    Live Yandex Cloud Notification Service delivers the raw string from the `sqs` key
    directly into YMQ without an outer AWS SNS `{"Type": "Notification", "Message": ...}`
    wrapper. When an SNS envelope is present (e.g., in `moto` tests), it is unwrapped cleanly.
    """
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return {"raw": body}

    if (
        isinstance(parsed, dict)
        and parsed.get("Type") == "Notification"
        and isinstance(parsed.get("Message"), str)
    ):
        try:
            inner = json.loads(parsed["Message"])
            if isinstance(inner, dict):
                return inner
        except json.JSONDecodeError:
            return {"raw": parsed["Message"]}
    if isinstance(parsed, dict):
        return parsed
    return {"raw": body}


def read_ymq_alerts(
    queue_url: str,
    max_messages: int = 10,
    *,
    endpoint_url: str = "https://message-queue.api.cloud.yandex.net",
    region_name: str = "ru-central1",
    delete_after_read: bool = False,
    max_polls: int = 3,
    wait_time_seconds: int = 3,
    sqs_client: Any | None = None,
) -> list[dict[str, Any]]:
    if max_messages <= 0:
        return []

    if sqs_client is None:
        import boto3

        client = boto3.client(
            "sqs",
            endpoint_url=endpoint_url,
            region_name=region_name,
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID") or None,
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY") or None,
        )
    else:
        client = sqs_client

    messages: list[dict[str, Any]] = []
    polls = max(1, max_polls)

    for _ in range(polls):
        remaining = max_messages - len(messages)
        if remaining <= 0:
            break
        resp = client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=min(10, remaining),
            WaitTimeSeconds=wait_time_seconds,
        )
        batch = resp.get("Messages", [])
        if not batch:
            break
        for raw in batch:
            body = raw.get("Body", "")
            messages.append(
                {
                    "message_id": raw.get("MessageId"),
                    "body": parse_cns_ymq_body(body),
                }
            )
            if delete_after_read and raw.get("ReceiptHandle"):
                client.delete_message(
                    QueueUrl=queue_url,
                    ReceiptHandle=raw["ReceiptHandle"],
                )

    return messages


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="SPQR cell load and chaos verification tool")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_load = sub.add_parser("load", help="Generate steady multi-tenant load across cells")
    p_load.add_argument("--url", default="http://127.0.0.1:8080")
    p_load.add_argument("--rps", type=int, default=60)
    p_load.add_argument("--duration", type=int, default=30)
    p_load.add_argument("--shards", type=int, default=3, choices=[2, 3])
    p_load.add_argument("--timeout", type=float, default=5.0)
    p_load.add_argument("--output-json", default=None)

    p_ymq = sub.add_parser("read-ymq", help="Read CELL_DEGRADED / CELL_RECOVERED alerts from YMQ")
    p_ymq.add_argument("--queue-url", default=os.environ.get("YMQ_QUEUE_URL", ""))
    p_ymq.add_argument("--max-messages", type=int, default=10)
    p_ymq.add_argument("--delete", action="store_true", help="Delete messages after reading")

    args = parser.parse_args(argv)
    if args.cmd == "load":
        run_load(
            base_url=args.url,
            rps=args.rps,
            duration_s=args.duration,
            shard_count=args.shards,
            timeout_s=args.timeout,
            output_json=args.output_json,
        )
        return 0
    if args.cmd == "read-ymq":
        if not args.queue_url:
            print("Error: --queue-url (or YMQ_QUEUE_URL) is required.", file=sys.stderr)
            return 2
        alerts = read_ymq_alerts(
            args.queue_url,
            max_messages=args.max_messages,
            delete_after_read=args.delete,
        )
        print(json.dumps(alerts, indent=2, ensure_ascii=False))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
