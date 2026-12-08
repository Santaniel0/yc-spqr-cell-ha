"""Configuration loader for the SPQR fault-tolerant cell API."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class AppConfig:
    spqr_hosts: tuple[str, ...]
    spqr_port: int = 6432
    spqr_dbname: str = "appdb"
    spqr_user: str = "appuser"
    spqr_password: str = ""
    spqr_sslmode: str = "verify-full"
    spqr_sslrootcert: str = "/home/ubuntu/.postgresql/root.crt"
    allow_insecure_ssl: bool = False
    # Strictly enforced per ru/managed-spqr/operations/connect.md
    target_session_attrs: str = "read-write"
    load_balance_hosts: str = "random"
    connect_timeout_s: int = 2
    tcp_user_timeout_ms: int = 3000
    statement_timeout_ms: int = 1500
    shard_count: int = 3

    # Toggle between NAIVE (shared pool, no bulkhead/CB) and RESILIENT cell mode
    naive_mode: bool = False
    naive_pool_max_size: int = 12
    cell_max_concurrency: int = 8
    bulkhead_wait_s: float = 0.05
    cb_failure_threshold: int = 5
    cb_open_duration_s: float = 10.0
    cb_half_open_max_probes: int = 1
    retry_attempts: int = 2
    retry_backoff_s: float = 0.15

    # Optional Yandex Cloud Notification Service (CNS -> YMQ) alerting contour
    cns_topic_arn: str = ""
    cns_endpoint_url: str = "https://notifications.yandexcloud.net/"
    cns_region: str = "ru-central1"
    cns_verify_ssl: bool = True
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""
    extra_tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        deduped = tuple(dict.fromkeys(h.strip() for h in self.spqr_hosts if h and h.strip()))
        if not deduped:
            raise ValueError("SPQR_HOSTS must contain at least one host FQDN.")
        object.__setattr__(self, "spqr_hosts", deduped)

        if self.target_session_attrs != "read-write":
            raise ValueError(
                "target_session_attrs must be 'read-write' for Managed SPQR write routing "
                "(using 'any' breaks writes when shards have standby replicas)."
            )
        if not self.allow_insecure_ssl and self.spqr_sslmode != "verify-full":
            raise ValueError(
                "SPQR_SSLMODE must be 'verify-full' (set allow_insecure_ssl=True only for local tests)."
            )
        if self.spqr_sslmode in {"verify-ca", "verify-full"} and not self.spqr_sslrootcert.strip():
            raise ValueError("SPQR_SSLROOTCERT must be non-empty when sslmode is verify-ca or verify-full.")
        if self.load_balance_hosts not in {"random", "disable"}:
            raise ValueError("SPQR_LOAD_BALANCE_HOSTS must be 'random' or 'disable'.")
        if self.shard_count not in (2, 3):
            raise ValueError("SHARD_COUNT must be 2 or 3.")
        if self.connect_timeout_s < 1:
            raise ValueError("CONNECT_TIMEOUT_S must be >= 1.")
        if self.tcp_user_timeout_ms < 0:
            raise ValueError("TCP_USER_TIMEOUT_MS must be >= 0.")
        if self.statement_timeout_ms < 0:
            raise ValueError("STATEMENT_TIMEOUT_MS must be >= 0.")
        if self.naive_pool_max_size < 1:
            raise ValueError("NAIVE_POOL_MAX_SIZE must be >= 1.")
        if self.cell_max_concurrency < 1:
            raise ValueError("CELL_MAX_CONCURRENCY must be >= 1.")
        if self.bulkhead_wait_s < 0:
            raise ValueError("BULKHEAD_WAIT_S must be >= 0.")
        if self.cb_failure_threshold < 1:
            raise ValueError("CB_FAILURE_THRESHOLD must be >= 1.")
        if self.cb_open_duration_s <= 0:
            raise ValueError("CB_OPEN_DURATION_S must be > 0.")
        if self.cb_half_open_max_probes < 1:
            raise ValueError("CB_HALF_OPEN_MAX_PROBES must be >= 1.")
        if self.retry_attempts < 1:
            raise ValueError("RETRY_ATTEMPTS must be >= 1.")
        if self.retry_backoff_s < 0:
            raise ValueError("RETRY_BACKOFF_S must be >= 0.")

    @classmethod
    def from_env(cls) -> AppConfig:
        hosts_raw = os.environ.get("SPQR_HOSTS", "")
        hosts = tuple(dict.fromkeys(h.strip() for h in hosts_raw.split(",") if h.strip()))
        return cls(
            spqr_hosts=hosts,
            spqr_port=int(os.environ.get("SPQR_PORT", "6432")),
            spqr_dbname=os.environ.get("SPQR_DBNAME", "appdb"),
            spqr_user=os.environ.get("SPQR_USER", "appuser"),
            spqr_password=os.environ.get("SPQR_PASSWORD", ""),
            spqr_sslmode=os.environ.get("SPQR_SSLMODE", "verify-full"),
            spqr_sslrootcert=os.environ.get(
                "SPQR_SSLROOTCERT", "/home/ubuntu/.postgresql/root.crt"
            ),
            allow_insecure_ssl=_parse_bool(os.environ.get("ALLOW_INSECURE_SSL"), False),
            target_session_attrs=os.environ.get("SPQR_TARGET_SESSION_ATTRS", "read-write"),
            load_balance_hosts=os.environ.get("SPQR_LOAD_BALANCE_HOSTS", "random"),
            connect_timeout_s=int(os.environ.get("CONNECT_TIMEOUT_S", "2")),
            tcp_user_timeout_ms=int(os.environ.get("TCP_USER_TIMEOUT_MS", "3000")),
            statement_timeout_ms=int(os.environ.get("STATEMENT_TIMEOUT_MS", "1500")),
            shard_count=int(os.environ.get("SHARD_COUNT", "3")),
            naive_mode=_parse_bool(os.environ.get("NAIVE_MODE"), False),
            naive_pool_max_size=int(os.environ.get("NAIVE_POOL_MAX_SIZE", "12")),
            cell_max_concurrency=int(os.environ.get("CELL_MAX_CONCURRENCY", "8")),
            bulkhead_wait_s=float(os.environ.get("BULKHEAD_WAIT_S", "0.05")),
            cb_failure_threshold=int(os.environ.get("CB_FAILURE_THRESHOLD", "5")),
            cb_open_duration_s=float(os.environ.get("CB_OPEN_DURATION_S", "10.0")),
            cb_half_open_max_probes=int(os.environ.get("CB_HALF_OPEN_MAX_PROBES", "1")),
            retry_attempts=int(os.environ.get("RETRY_ATTEMPTS", "2")),
            retry_backoff_s=float(os.environ.get("RETRY_BACKOFF_S", "0.15")),
            cns_topic_arn=os.environ.get("CNS_TOPIC_ARN", "").strip(),
            cns_endpoint_url=os.environ.get(
                "CNS_ENDPOINT_URL", "https://notifications.yandexcloud.net/"
            ).strip(),
            cns_region=os.environ.get("CNS_REGION", "ru-central1").strip(),
            cns_verify_ssl=_parse_bool(os.environ.get("CNS_VERIFY_SSL"), True),
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "").strip(),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip(),
        )
