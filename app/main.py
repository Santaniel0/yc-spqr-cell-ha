"""FastAPI application demonstrating fault-tolerant cell isolation on Managed Service for SPQR."""

from __future__ import annotations

import logging
import re
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Query, Response
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel, Field

from app.cns_notifier import CnsCellNotifier
from app.config import AppConfig
from app.dsn import active_cells, build_spqr_dsn, tenant_to_cell, tenant_to_shard
from app.resilience import (
    CellIsolationError,
    CellIsolationManager,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("spqr-cell-api")

SHARD_NAME_RE = re.compile(r"^shard[1-3]$")

_NON_RETRYABLE_TIMEOUT_MARKERS = (
    "statement timeout",
    "canceling statement",
    "timeout",
    "timed out",
    "context deadline exceeded",
)


class OrderCreateRequest(BaseModel):
    tenant_id: int = Field(..., ge=1, le=3000)
    order_id: str | None = Field(default=None, min_length=1, max_length=64)
    amount_cents: int = Field(..., ge=1, le=10_000_000)
    payload: str = Field(default="", max_length=256)


class ModeUpdateRequest(BaseModel):
    naive_mode: bool | None = None
    reset_breakers: bool = False


def _is_transient_db_error(exc: Exception) -> bool:
    """Retry transient failover/disconnect errors on idempotent queries, never timeouts."""
    if isinstance(exc, PoolTimeout) or type(exc).__name__ == "PoolTimeout":
        return False
    if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        msg = str(exc).lower()
        return not any(marker in msg for marker in _NON_RETRYABLE_TIMEOUT_MARKERS)
    return False


class SpqrCellAppState:
    def __init__(
        self,
        config: AppConfig,
        *,
        pool_factory: Callable[..., Any] = ConnectionPool,
    ) -> None:
        self.config = config
        self._pool_factory = pool_factory
        self._pool_lock = threading.Lock()
        self.notifier = CnsCellNotifier(
            topic_arn=config.cns_topic_arn,
            endpoint_url=config.cns_endpoint_url,
            region_name=config.cns_region,
            aws_access_key_id=config.aws_access_key_id,
            aws_secret_access_key=config.aws_secret_access_key,
            verify_ssl=config.cns_verify_ssl,
            async_publish=True,
        )
        self.manager = CellIsolationManager(
            cells=active_cells(config.shard_count),
            naive_mode=config.naive_mode,
            naive_pool_max_size=config.naive_pool_max_size,
            cell_max_concurrency=config.cell_max_concurrency,
            bulkhead_wait_s=config.bulkhead_wait_s,
            cb_failure_threshold=config.cb_failure_threshold,
            cb_open_duration_s=config.cb_open_duration_s,
            cb_half_open_max_probes=config.cb_half_open_max_probes,
            retry_attempts=config.retry_attempts,
            retry_backoff_s=config.retry_backoff_s,
            on_transition=self.notifier.publish_transition,
        )
        self.pool: Any | None = None

    def _build_pool(self, cfg: AppConfig) -> Any:
        dsn = build_spqr_dsn(
            cfg.spqr_hosts,
            dbname=cfg.spqr_dbname,
            user=cfg.spqr_user,
            password=cfg.spqr_password,
            port=cfg.spqr_port,
            sslmode=cfg.spqr_sslmode,
            sslrootcert=cfg.spqr_sslrootcert,
            allow_insecure_ssl=cfg.allow_insecure_ssl,
            connect_timeout_s=cfg.connect_timeout_s,
            tcp_user_timeout_ms=0 if cfg.naive_mode else cfg.tcp_user_timeout_ms,
            statement_timeout_ms=0 if cfg.naive_mode else cfg.statement_timeout_ms,
            load_balance_hosts=cfg.load_balance_hosts,
            naive_single_host=cfg.naive_mode,
            target_session_attrs=cfg.target_session_attrs,
        )
        max_size = (
            cfg.naive_pool_max_size
            if cfg.naive_mode
            else cfg.cell_max_concurrency * cfg.shard_count + 4
        )
        pool = self._pool_factory(
            conninfo=dsn,
            min_size=2,
            max_size=max_size,
            timeout=15.0 if cfg.naive_mode else 1.5,
            open=True,
        )
        logger.info(
            "Opened SPQR pool (naive_mode=%s, hosts=%d, max_size=%d, target_session_attrs=%s)",
            cfg.naive_mode,
            1 if cfg.naive_mode else len(cfg.spqr_hosts),
            max_size,
            cfg.target_session_attrs,
        )
        return pool

    def get_pool(self) -> Any:
        with self._pool_lock:
            pool = self.pool
        if pool is None:
            raise RuntimeError("SPQR connection pool is not initialized")
        return pool

    def open_pool(self) -> None:
        new_pool = self._build_pool(self.config)
        with self._pool_lock:
            old_pool, self.pool = self.pool, new_pool
        if old_pool is not None:
            old_pool.close()

    def swap_pool(self, new_config: AppConfig) -> None:
        """Atomically replace the connection pool under lock; keeps old pool if open fails."""
        new_pool = self._build_pool(new_config)
        with self._pool_lock:
            old_pool, self.pool = self.pool, new_pool
            self.config = new_config
            self.manager.set_naive_mode(new_config.naive_mode)
        if old_pool is not None:
            old_pool.close()

    def close_pool(self) -> None:
        with self._pool_lock:
            old_pool, self.pool = self.pool, None
        if old_pool is not None:
            old_pool.close()

    def close(self) -> None:
        self.close_pool()
        self.notifier.close(wait=True)


def create_app(
    config: AppConfig | None = None,
    *,
    pool_factory: Callable[..., Any] = ConnectionPool,
) -> FastAPI:
    initial_cfg = config or AppConfig.from_env()
    state = SpqrCellAppState(initial_cfg, pool_factory=pool_factory)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        state.open_pool()
        try:
            yield
        finally:
            state.close()

    app = FastAPI(title="SPQR Fault-Tolerant Cell API", lifespan=lifespan)
    app.state.cell_state = state

    @app.get("/health")
    def health() -> dict[str, Any]:
        cfg = state.config
        return {
            "status": "ok",
            "naive_mode": state.manager.naive_mode,
            "shard_count": cfg.shard_count,
            "spqr_hosts_count": len(cfg.spqr_hosts),
            "target_session_attrs": cfg.target_session_attrs,
            "cns_enabled": state.notifier.enabled,
        }

    @app.get("/health/cells")
    def health_cells() -> dict[str, Any]:
        return state.manager.snapshot()

    @app.post("/admin/mode")
    def update_mode(req: ModeUpdateRequest) -> dict[str, Any]:
        if req.naive_mode is not None and req.naive_mode != state.manager.naive_mode:
            new_cfg = replace(state.config, naive_mode=req.naive_mode)
            state.swap_pool(new_cfg)
        if req.reset_breakers:
            state.manager.reset_all()
        return state.manager.snapshot()

    @app.post("/orders")
    def create_order(req: OrderCreateRequest, response: Response) -> dict[str, Any]:
        cfg = state.config
        try:
            cell_id = tenant_to_cell(req.tenant_id, shard_count=cfg.shard_count)
            shard = tenant_to_shard(req.tenant_id, shard_count=cfg.shard_count)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        order_id = req.order_id or f"ord-{uuid.uuid4().hex[:12]}"
        started = time.perf_counter()

        def _db_write() -> dict[str, Any]:
            pool = state.get_pool()
            with pool.connection() as conn:
                conn.autocommit = True
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(
                        """
                        INSERT INTO tenant_orders (tenant_id, order_id, amount_cents, payload)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (tenant_id, order_id) DO NOTHING
                        RETURNING tenant_id, order_id, amount_cents
                        """,
                        (req.tenant_id, order_id, req.amount_cents, req.payload),
                    )
                    row = cur.fetchone()
                    return row or {
                        "tenant_id": req.tenant_id,
                        "order_id": order_id,
                        "amount_cents": req.amount_cents,
                        "idempotent_replay": True,
                    }

        try:
            record = state.manager.execute(
                cell_id, _db_write, idempotent=True, is_retryable=_is_transient_db_error
            )
        except CellIsolationError as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            raise HTTPException(
                status_code=503,
                detail={
                    "error": exc.reason,
                    "cell_id": cell_id,
                    "elapsed_ms": elapsed_ms,
                    "message": str(exc),
                },
                headers={"X-Cell-Id": cell_id, "X-Cell-State": exc.reason},
            ) from exc
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            logger.warning("Write failed for %s (%s): %s", cell_id, type(exc).__name__, exc)
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "SHARD_ERROR",
                    "cell_id": cell_id,
                    "elapsed_ms": elapsed_ms,
                    "message": f"Shard write failed ({type(exc).__name__})",
                },
                headers={"X-Cell-Id": cell_id, "X-Cell-State": "SHARD_ERROR"},
            ) from exc

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        response.headers["X-Cell-Id"] = cell_id
        response.headers["X-Shard"] = shard
        return {"cell_id": cell_id, "shard": shard, "elapsed_ms": elapsed_ms, "order": record}

    @app.get("/orders/{tenant_id}")
    def list_orders(
        tenant_id: int,
        response: Response,
        limit: int = Query(10, ge=1, le=100),
    ) -> dict[str, Any]:
        cfg = state.config
        try:
            cell_id = tenant_to_cell(tenant_id, shard_count=cfg.shard_count)
            shard = tenant_to_shard(tenant_id, shard_count=cfg.shard_count)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        started = time.perf_counter()

        def _db_read() -> list[dict[str, Any]]:
            pool = state.get_pool()
            with pool.connection() as conn:
                conn.autocommit = True
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(
                        """
                        SELECT tenant_id, order_id, amount_cents, payload
                        FROM tenant_orders
                        WHERE tenant_id = %s
                        ORDER BY created_at DESC
                        LIMIT %s
                        """,
                        (tenant_id, limit),
                    )
                    return list(cur.fetchall())

        try:
            rows = state.manager.execute(
                cell_id, _db_read, idempotent=True, is_retryable=_is_transient_db_error
            )
        except CellIsolationError as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            raise HTTPException(
                status_code=503,
                detail={
                    "error": exc.reason,
                    "cell_id": cell_id,
                    "elapsed_ms": elapsed_ms,
                    "message": str(exc),
                },
                headers={"X-Cell-Id": cell_id, "X-Cell-State": exc.reason},
            ) from exc
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            logger.warning("Read failed for %s (%s): %s", cell_id, type(exc).__name__, exc)
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "SHARD_ERROR",
                    "cell_id": cell_id,
                    "elapsed_ms": elapsed_ms,
                    "message": f"Shard read failed ({type(exc).__name__})",
                },
                headers={"X-Cell-Id": cell_id, "X-Cell-State": "SHARD_ERROR"},
            ) from exc

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        response.headers["X-Cell-Id"] = cell_id
        response.headers["X-Shard"] = shard
        return {"cell_id": cell_id, "shard": shard, "elapsed_ms": elapsed_ms, "orders": rows}

    @app.get("/admin/scatter-count")
    def scatter_count(
        allow_scatter: bool = Query(False),
        execute_on: str | None = Query(None),
    ) -> dict[str, Any]:
        """Experiment 5 endpoint: demonstrates SPQR default_route_behavior=BLOCK vs scatter-gather."""
        if execute_on is not None and not SHARD_NAME_RE.match(execute_on):
            raise HTTPException(status_code=400, detail="execute_on must match shard1..shard3")

        if execute_on:
            query = f"SELECT /* __spqr__execute_on: {execute_on} */ count(*) AS total FROM tenant_orders"
            mode = f"execute_on:{execute_on}"
        elif allow_scatter:
            query = "SELECT /* __spqr__scatter_query: true */ count(*) AS total FROM tenant_orders"
            mode = "scatter_query"
        else:
            query = "SELECT count(*) AS total FROM tenant_orders"
            mode = "unsharded_default_block"

        started = time.perf_counter()
        try:
            pool = state.get_pool()
            with pool.connection() as conn:
                conn.autocommit = True
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(query)
                    rows = list(cur.fetchall())
            per_shard_counts = [int(r["total"]) for r in rows]
            return {
                "mode": mode,
                "total": sum(per_shard_counts),
                "per_shard_counts": per_shard_counts,
                "shards_responded": len(per_shard_counts),
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
            }
        except Exception as exc:
            logger.warning("scatter-count (%s) failed: %s", mode, exc)
            raise HTTPException(
                status_code=503,
                detail={
                    "mode": mode,
                    "error": type(exc).__name__,
                    "message": f"Scatter query failed ({type(exc).__name__})",
                    "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
                },
            ) from exc

    return app
