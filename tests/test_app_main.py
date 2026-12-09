from __future__ import annotations

import importlib
import sys
import threading
import types
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

import pytest

from app.config import AppConfig

THREE_HOSTS = (
    "rc1a-infra1.mdb.yandexcloud.net",
    "rc1d-infra2.mdb.yandexcloud.net",
    "rc1e-infra3.mdb.yandexcloud.net",
)


def _load_app_main_module():
    """Import app.main directly if FastAPI/psycopg are installed, or with minimal runtime stubs."""
    try:
        import fastapi  # noqa: F401
        import psycopg  # noqa: F401
        import psycopg_pool  # noqa: F401
        import pydantic  # noqa: F401

        return importlib.import_module("app.main"), True
    except ImportError:
        pass

    # Lightweight stubs so app.main runtime logic is still exercised in minimal venvs
    psycopg_mod = types.ModuleType("psycopg")

    class OperationalError(Exception):
        pass

    class InterfaceError(Exception):
        pass

    psycopg_mod.OperationalError = OperationalError  # type: ignore[attr-defined]
    psycopg_mod.InterfaceError = InterfaceError  # type: ignore[attr-defined]

    psycopg_rows_mod = types.ModuleType("psycopg.rows")
    psycopg_rows_mod.dict_row = object()  # type: ignore[attr-defined]

    psycopg_pool_mod = types.ModuleType("psycopg_pool")

    class PoolTimeout(OperationalError):
        pass

    class ConnectionPool:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def close(self) -> None:
            pass

    psycopg_pool_mod.PoolTimeout = PoolTimeout  # type: ignore[attr-defined]
    psycopg_pool_mod.ConnectionPool = ConnectionPool  # type: ignore[attr-defined]

    pydantic_mod = types.ModuleType("pydantic")

    class BaseModel:
        def __init__(self, **kwargs: Any) -> None:
            for k, v in kwargs.items():
                setattr(self, k, v)

    def Field(default: Any = ..., **_kwargs: Any) -> Any:
        return default

    pydantic_mod.BaseModel = BaseModel  # type: ignore[attr-defined]
    pydantic_mod.Field = Field  # type: ignore[attr-defined]

    fastapi_mod = types.ModuleType("fastapi")

    class HTTPException(Exception):
        def __init__(
            self, status_code: int, detail: Any = None, headers: dict[str, str] | None = None
        ) -> None:
            super().__init__(str(detail))
            self.status_code = status_code
            self.detail = detail
            self.headers = headers or {}

    class Response:
        def __init__(self) -> None:
            self.headers: dict[str, str] = {}

    def Query(default: Any = None, **_kwargs: Any) -> Any:
        return default

    class FastAPI:
        def __init__(self, title: str = "", lifespan: Any = None) -> None:
            self.title = title
            self.lifespan = lifespan
            self.state = types.SimpleNamespace()
            self.routes_map: dict[tuple[str, str], Any] = {}

        def get(self, path: str):
            def _dec(fn):
                self.routes_map[("GET", path)] = fn
                return fn

            return _dec

        def post(self, path: str):
            def _dec(fn):
                self.routes_map[("POST", path)] = fn
                return fn

            return _dec

    fastapi_mod.FastAPI = FastAPI  # type: ignore[attr-defined]
    fastapi_mod.HTTPException = HTTPException  # type: ignore[attr-defined]
    fastapi_mod.Query = Query  # type: ignore[attr-defined]
    fastapi_mod.Response = Response  # type: ignore[attr-defined]

    sys.modules["psycopg"] = psycopg_mod
    sys.modules["psycopg.rows"] = psycopg_rows_mod
    sys.modules["psycopg_pool"] = psycopg_pool_mod
    sys.modules["pydantic"] = pydantic_mod
    sys.modules["fastapi"] = fastapi_mod
    sys.modules.pop("app.main", None)
    return importlib.import_module("app.main"), False


APP_MAIN, HAS_REAL_FASTAPI = _load_app_main_module()


@dataclass
class FakePool:
    conninfo: str
    min_size: int = 2
    max_size: int = 12
    timeout: float = 1.5
    open: bool = True
    closed: bool = False
    scatter_rows: list[dict[str, int]] | None = None
    idempotent_replay: bool = False
    fail_with: Exception | None = None

    @contextmanager
    def connection(self):
        if self.closed:
            raise RuntimeError("PoolClosed")
        pool_ref = self

        class FakeCursor:
            def __init__(self) -> None:
                self._last_query = ""
                self._last_params: tuple[Any, ...] = ()

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def execute(self, query: str, params: tuple[Any, ...] = ()) -> None:
                if pool_ref.fail_with is not None:
                    raise pool_ref.fail_with
                self._last_query = query
                self._last_params = params

            def fetchone(self) -> dict[str, Any] | None:
                if pool_ref.idempotent_replay:
                    return None
                tenant_id, order_id, amount_cents, _payload = self._last_params
                return {
                    "tenant_id": tenant_id,
                    "order_id": order_id,
                    "amount_cents": amount_cents,
                }

            def fetchall(self) -> list[dict[str, Any]]:
                if "count(*) AS total" in self._last_query:
                    if pool_ref.scatter_rows is not None:
                        return list(pool_ref.scatter_rows)
                    return [{"total": 100}, {"total": 200}, {"total": 300}]
                return [
                    {
                        "tenant_id": self._last_params[0],
                        "order_id": "ord-1",
                        "amount_cents": 500,
                        "payload": "demo",
                    }
                ]

        class FakeConn:
            autocommit = False

            def cursor(self, row_factory: Any = None):
                _ = row_factory
                return FakeCursor()

        yield FakeConn()

    def close(self) -> None:
        self.closed = True


def _make_config(shard_count: int = 3) -> AppConfig:
    return AppConfig(
        spqr_hosts=THREE_HOSTS,
        shard_count=shard_count,
        cb_failure_threshold=2,
        retry_attempts=2,
        retry_backoff_s=0.0,
    )


def test_is_transient_db_error_distinguishes_disconnect_from_timeouts() -> None:
    psycopg_mod = sys.modules["psycopg"]
    pool_mod = sys.modules["psycopg_pool"]

    # Genuine disconnect / failover errors are retryable
    assert APP_MAIN._is_transient_db_error(
        psycopg_mod.OperationalError("server closed the connection unexpectedly")
    ) is True
    assert APP_MAIN._is_transient_db_error(
        psycopg_mod.InterfaceError("connection already closed")
    ) is True

    # PoolTimeout and timeout messages must NOT be retried
    assert APP_MAIN._is_transient_db_error(pool_mod.PoolTimeout("pool exhausted")) is False
    assert APP_MAIN._is_transient_db_error(
        psycopg_mod.OperationalError("canceling statement due to statement timeout")
    ) is False
    assert APP_MAIN._is_transient_db_error(
        psycopg_mod.OperationalError("read tcp: i/o timeout")
    ) is False
    assert APP_MAIN._is_transient_db_error(
        psycopg_mod.OperationalError("context deadline exceeded")
    ) is False
    assert APP_MAIN._is_transient_db_error(ValueError("not a db error")) is False


def test_swap_pool_is_atomic_under_concurrent_load_and_preserves_old_pool_on_failure() -> None:
    created_pools: list[FakePool] = []
    fail_next = {"flag": False}

    def factory(**kwargs: Any) -> FakePool:
        if fail_next["flag"]:
            raise RuntimeError("failed to open new pool")
        p = FakePool(**kwargs)
        created_pools.append(p)
        return p

    state = APP_MAIN.SpqrCellAppState(_make_config(), pool_factory=factory)
    state.open_pool()
    initial_pool = state.get_pool()

    # If swap fails, existing pool remains active and open
    fail_next["flag"] = True
    with pytest.raises(RuntimeError, match="failed to open"):
        state.swap_pool(AppConfig(spqr_hosts=THREE_HOSTS, naive_mode=True))
    assert state.get_pool() is initial_pool
    assert initial_pool.closed is False

    # Concurrent mode swaps while workers read get_pool() never observe None
    fail_next["flag"] = False
    errors: list[Exception] = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            try:
                p = state.get_pool()
                assert p is not None
            except (RuntimeError, AssertionError) as exc:  # pragma: no cover
                errors.append(exc)

    workers = [threading.Thread(target=reader) for _ in range(4)]
    for w in workers:
        w.start()
    try:
        for i in range(10):
            state.swap_pool(AppConfig(spqr_hosts=THREE_HOSTS, naive_mode=(i % 2 == 0)))
    finally:
        stop.set()
        for w in workers:
            w.join(timeout=2.0)

    assert errors == []
    assert state.get_pool() is created_pools[-1]
    assert created_pools[0].closed is True
    state.close()


def test_routes_orders_scatter_count_and_validation() -> None:
    cfg = _make_config(shard_count=2)
    fake_pools: list[FakePool] = []

    def factory(**kwargs: Any) -> FakePool:
        p = FakePool(**kwargs, scatter_rows=[{"total": 120}, {"total": 230}])
        fake_pools.append(p)
        return p

    app = APP_MAIN.create_app(cfg, pool_factory=factory)
    state = app.state.cell_state
    state.open_pool()

    if HAS_REAL_FASTAPI:
        from fastapi.testclient import TestClient

        with TestClient(app) as client:
            r_health = client.get("/health")
            assert r_health.status_code == 200
            assert r_health.json()["shard_count"] == 2

            r_ok = client.post(
                "/orders",
                json={"tenant_id": 1050, "order_id": "ord-42", "amount_cents": 999},
            )
            assert r_ok.status_code == 200
            assert r_ok.headers["X-Cell-Id"] == "cell-2"
            assert r_ok.json()["shard"] == "shard2"

            # Out-of-range for shard_count=2 returns 400
            r_bad_tenant = client.post(
                "/orders", json={"tenant_id": 2500, "amount_cents": 100}
            )
            assert r_bad_tenant.status_code == 400

            # Multi-row scatter_count sums across all returned shard rows
            r_scatter = client.get("/admin/scatter-count", params={"allow_scatter": "true"})
            assert r_scatter.status_code == 200
            body = r_scatter.json()
            assert body["total"] == 350
            assert body["per_shard_counts"] == [120, 230]
            assert body["shards_responded"] == 2

            # SQLi attempt via execute_on rejected with 400
            r_sqli = client.get(
                "/admin/scatter-count", params={"execute_on": "shard1; DROP TABLE x"}
            )
            assert r_sqli.status_code == 400
    else:
        # Exercise route callables directly via stubbed FastAPI
        health_fn = app.routes_map[("GET", "/health")]
        assert health_fn()["shard_count"] == 2

        resp = APP_MAIN.Response()
        create_order_fn = app.routes_map[("POST", "/orders")]
        out = create_order_fn(
            APP_MAIN.OrderCreateRequest(
                tenant_id=1050, order_id="ord-42", amount_cents=999, payload=""
            ),
            resp,
        )
        assert out["cell_id"] == "cell-2"
        assert resp.headers["X-Shard"] == "shard2"

        with pytest.raises(APP_MAIN.HTTPException) as bad_tenant_exc:
            create_order_fn(
                APP_MAIN.OrderCreateRequest(
                    tenant_id=2500, order_id=None, amount_cents=100, payload=""
                ),
                APP_MAIN.Response(),
            )
        assert bad_tenant_exc.value.status_code == 400

        scatter_fn = app.routes_map[("GET", "/admin/scatter-count")]
        scatter_res = scatter_fn(allow_scatter=True, execute_on=None)
        assert scatter_res["total"] == 350
        assert scatter_res["per_shard_counts"] == [120, 230]
        assert scatter_res["shards_responded"] == 2

        with pytest.raises(APP_MAIN.HTTPException) as sqli_exc:
            scatter_fn(allow_scatter=False, execute_on="shard1; DROP TABLE x")
        assert sqli_exc.value.status_code == 400

        # Mode switch via /admin/mode updates state.config and swaps pool cleanly
        mode_fn = app.routes_map[("POST", "/admin/mode")]
        mode_res = mode_fn(APP_MAIN.ModeUpdateRequest(naive_mode=True, reset_breakers=True))
        assert mode_res["naive_mode"] is True
        assert state.config.naive_mode is True

        state.close()
