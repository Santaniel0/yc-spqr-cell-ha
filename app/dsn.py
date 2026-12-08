"""SPQR multi-host libpq DSN builder and deterministic tenant-to-cell mapper."""

from __future__ import annotations

from collections.abc import Sequence

CELL_RANGES: tuple[tuple[str, str, int, int], ...] = (
    ("cell-1", "shard1", 1, 1000),
    ("cell-2", "shard2", 1001, 2000),
    ("cell-3", "shard3", 2001, 3000),
)

VALID_LOAD_BALANCE_MODES = frozenset({"random", "disable"})


def active_cells(shard_count: int = 3) -> tuple[str, ...]:
    """Return active cell IDs for 2-shard or 3-shard deployment."""
    if shard_count not in (2, 3):
        raise ValueError("shard_count must be 2 or 3")
    return tuple(entry[0] for entry in CELL_RANGES[:shard_count])


def tenant_to_cell(tenant_id: int, shard_count: int = 3) -> str:
    """Map an integer tenant_id to its SPQR cell identifier."""
    if shard_count not in (2, 3):
        raise ValueError("shard_count must be 2 or 3")
    for cell_id, _shard, low, high in CELL_RANGES[:shard_count]:
        if low <= tenant_id <= high:
            return cell_id
    max_tenant = CELL_RANGES[shard_count - 1][3]
    raise ValueError(f"tenant_id={tenant_id} out of supported range 1..{max_tenant}")


def tenant_to_shard(tenant_id: int, shard_count: int = 3) -> str:
    """Map an integer tenant_id to its underlying SPQR shard name."""
    if shard_count not in (2, 3):
        raise ValueError("shard_count must be 2 or 3")
    for _cell_id, shard_name, low, high in CELL_RANGES[:shard_count]:
        if low <= tenant_id <= high:
            return shard_name
    max_tenant = CELL_RANGES[shard_count - 1][3]
    raise ValueError(f"tenant_id={tenant_id} out of supported range 1..{max_tenant}")


def _escape_conninfo(value: str) -> str:
    if value == "" or any(ch.isspace() or ch in ("'", "\\") for ch in value):
        escaped = value.replace("\\", "\\\\").replace("'", "\\'")
        return f"'{escaped}'"
    return value


def build_spqr_dsn(
    hosts: Sequence[str],
    *,
    dbname: str,
    user: str,
    password: str = "",
    port: int = 6432,
    sslmode: str = "verify-full",
    sslrootcert: str = "/home/ubuntu/.postgresql/root.crt",
    allow_insecure_ssl: bool = False,
    connect_timeout_s: int = 2,
    tcp_user_timeout_ms: int = 3000,
    keepalives: bool = True,
    keepalives_idle_s: int = 5,
    keepalives_interval_s: int = 2,
    keepalives_count: int = 2,
    statement_timeout_ms: int = 0,
    load_balance_hosts: str = "random",
    naive_single_host: bool = False,
    target_session_attrs: str = "read-write",
) -> str:
    """Build a libpq >= 16 multi-host conninfo string for Managed SPQR.

    Enforces:
    - `target_session_attrs=read-write` so SPQR routes writes strictly to the primary host
      of each Multi-AZ PostgreSQL shard;
    - `sslmode=verify-full` with an explicit `sslrootcert` (unless `allow_insecure_ssl=True`);
    - client-side `tcp_user_timeout` and TCP keepalives so connections drop predictably
      during a silent TCP blackhole (SPQR excludes startup `options` from backend forwarding).
    """
    cleaned = list(dict.fromkeys(h.strip() for h in hosts if h and h.strip()))
    if not cleaned:
        raise ValueError("At least one SPQR INFRA host FQDN is required.")
    if target_session_attrs != "read-write":
        raise ValueError(
            "Managed SPQR requires target_session_attrs=read-write (never 'any') "
            "to avoid routing write queries to read-only standby replicas."
        )
    if not naive_single_host and len(cleaned) < 2:
        raise ValueError(
            "Multi-host SPQR DSN requires at least 2 unique INFRA host FQDNs "
            "(pass naive_single_host=True for single-host experiments)."
        )
    if not allow_insecure_ssl and sslmode != "verify-full":
        raise ValueError(
            "Managed SPQR requires sslmode='verify-full' "
            "(pass allow_insecure_ssl=True only for local testing)."
        )
    if sslmode in {"verify-ca", "verify-full"} and not sslrootcert.strip():
        raise ValueError("sslrootcert is required when sslmode is verify-ca or verify-full.")
    if load_balance_hosts not in VALID_LOAD_BALANCE_MODES:
        raise ValueError("load_balance_hosts must be 'random' or 'disable'.")
    if connect_timeout_s < 1:
        raise ValueError("connect_timeout_s must be >= 1.")
    if tcp_user_timeout_ms < 0:
        raise ValueError("tcp_user_timeout_ms must be >= 0.")

    # statement_timeout_ms is accepted for API compatibility; SPQR excludes startup `options`
    # from backend forwarding even with maintain_params=true, so tcp_user_timeout is used.
    _ = statement_timeout_ms

    selected_hosts = [cleaned[0]] if naive_single_host else cleaned
    parts = [
        f"host={','.join(selected_hosts)}",
        f"port={port}",
        f"dbname={_escape_conninfo(dbname)}",
        f"user={_escape_conninfo(user)}",
    ]
    if password:
        parts.append(f"password={_escape_conninfo(password)}")
    parts.append(f"sslmode={sslmode}")
    if sslmode in {"verify-ca", "verify-full"} and sslrootcert.strip():
        parts.append(f"sslrootcert={_escape_conninfo(sslrootcert.strip())}")
    parts.append(f"target_session_attrs={target_session_attrs}")
    if len(selected_hosts) > 1 and load_balance_hosts:
        parts.append(f"load_balance_hosts={load_balance_hosts}")
    parts.append(f"connect_timeout={connect_timeout_s}")
    if tcp_user_timeout_ms > 0:
        parts.append(f"tcp_user_timeout={tcp_user_timeout_ms}")
    if keepalives:
        parts.extend(
            [
                "keepalives=1",
                f"keepalives_idle={keepalives_idle_s}",
                f"keepalives_interval={keepalives_interval_s}",
                f"keepalives_count={keepalives_count}",
            ]
        )
    return " ".join(parts)
