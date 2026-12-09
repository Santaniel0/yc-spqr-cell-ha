from __future__ import annotations

import pytest

from app.config import AppConfig
from app.dsn import active_cells, build_spqr_dsn, tenant_to_cell, tenant_to_shard

THREE_HOSTS = (
    "rc1a-infra1.mdb.yandexcloud.net",
    "rc1d-infra2.mdb.yandexcloud.net",
    "rc1e-infra3.mdb.yandexcloud.net",
)


def test_multihost_dsn_enforces_read_write_tls_and_tcp_timeouts() -> None:
    dsn = build_spqr_dsn(
        THREE_HOSTS,
        dbname="appdb",
        user="appuser",
        password="secret",
        connect_timeout_s=2,
        tcp_user_timeout_ms=3000,
    )
    assert (
        "host=rc1a-infra1.mdb.yandexcloud.net,rc1d-infra2.mdb.yandexcloud.net,rc1e-infra3.mdb.yandexcloud.net"
        in dsn
    )
    assert "port=6432" in dsn
    assert "target_session_attrs=read-write" in dsn
    assert "target_session_attrs=any" not in dsn
    assert "load_balance_hosts=random" in dsn
    assert "connect_timeout=2" in dsn
    assert "sslmode=verify-full" in dsn
    assert "sslrootcert=/home/ubuntu/.postgresql/root.crt" in dsn
    assert "tcp_user_timeout=3000" in dsn
    assert "keepalives=1" in dsn
    assert "keepalives_idle=5" in dsn
    assert "options=" not in dsn


def test_naive_single_host_dsn_uses_only_first_host() -> None:
    dsn = build_spqr_dsn(
        ["rc1a-infra1.mdb.yandexcloud.net", "rc1d-infra2.mdb.yandexcloud.net"],
        dbname="appdb",
        user="appuser",
        naive_single_host=True,
        tcp_user_timeout_ms=0,
    )
    assert "host=rc1a-infra1.mdb.yandexcloud.net " in dsn
    assert "rc1d-infra2" not in dsn
    assert "load_balance_hosts" not in dsn
    assert "target_session_attrs=read-write" in dsn
    assert "tcp_user_timeout" not in dsn


def test_dsn_and_config_reject_invalid_target_session_attrs() -> None:
    for bad_attr in ("any", "read-only", "prefer-standby"):
        with pytest.raises(ValueError, match="read-write"):
            build_spqr_dsn(
                THREE_HOSTS,
                dbname="appdb",
                user="appuser",
                target_session_attrs=bad_attr,
            )

        with pytest.raises(ValueError, match="read-write"):
            AppConfig(spqr_hosts=THREE_HOSTS, target_session_attrs=bad_attr)


def test_dsn_rejects_insecure_ssl_missing_rootcert_and_single_host_in_multihost_mode() -> None:
    with pytest.raises(ValueError, match="verify-full"):
        build_spqr_dsn(THREE_HOSTS, dbname="appdb", user="appuser", sslmode="disable")

    with pytest.raises(ValueError, match="verify-full"):
        build_spqr_dsn(THREE_HOSTS, dbname="appdb", user="appuser", sslmode="prefer")

    with pytest.raises(ValueError, match="sslrootcert"):
        build_spqr_dsn(THREE_HOSTS, dbname="appdb", user="appuser", sslrootcert="  ")

    with pytest.raises(ValueError, match="at least 2"):
        build_spqr_dsn(
            ["rc1a-infra1.mdb.yandexcloud.net", "rc1a-infra1.mdb.yandexcloud.net"],
            dbname="appdb",
            user="appuser",
            naive_single_host=False,
        )

    with pytest.raises(ValueError, match="load_balance_hosts"):
        build_spqr_dsn(
            THREE_HOSTS, dbname="appdb", user="appuser", load_balance_hosts="roundrobin"
        )

    with pytest.raises(ValueError, match="connect_timeout_s"):
        build_spqr_dsn(THREE_HOSTS, dbname="appdb", user="appuser", connect_timeout_s=0)

    with pytest.raises(ValueError, match="At least one"):
        build_spqr_dsn(["   ", ""], dbname="appdb", user="appuser")


def test_dsn_escapes_special_characters_in_password() -> None:
    dsn = build_spqr_dsn(
        THREE_HOSTS,
        dbname="appdb",
        user="appuser",
        password="p@ss'w\\o\trd 1",
    )
    assert "password='p@ss\\'w\\\\o\trd 1'" in dsn


def test_config_from_env_parses_booleans_validates_bounds_and_requires_hosts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPQR_HOSTS", raising=False)
    with pytest.raises(ValueError, match="SPQR_HOSTS"):
        AppConfig.from_env()

    monkeypatch.setenv("SPQR_HOSTS", ",".join(THREE_HOSTS))
    monkeypatch.setenv("NAIVE_MODE", "yes")
    monkeypatch.delenv("CNS_VERIFY_SSL", raising=False)
    cfg = AppConfig.from_env()
    assert cfg.naive_mode is True
    assert cfg.cns_verify_ssl is True
    assert cfg.cb_half_open_max_probes == 1

    monkeypatch.setenv("CNS_VERIFY_SSL", "false")
    monkeypatch.setenv("NAIVE_MODE", "0")
    cfg2 = AppConfig.from_env()
    assert cfg2.cns_verify_ssl is False
    assert cfg2.naive_mode is False

    monkeypatch.setenv("SHARD_COUNT", "4")
    with pytest.raises(ValueError, match="SHARD_COUNT"):
        AppConfig.from_env()


def test_config_validates_numeric_and_ssl_bounds() -> None:
    with pytest.raises(ValueError, match="SPQR_SSLMODE"):
        AppConfig(spqr_hosts=THREE_HOSTS, spqr_sslmode="disable")
    with pytest.raises(ValueError, match="SPQR_SSLROOTCERT"):
        AppConfig(spqr_hosts=THREE_HOSTS, spqr_sslrootcert="")
    with pytest.raises(ValueError, match="NAIVE_POOL_MAX_SIZE"):
        AppConfig(spqr_hosts=THREE_HOSTS, naive_pool_max_size=0)
    with pytest.raises(ValueError, match="CB_OPEN_DURATION_S"):
        AppConfig(spqr_hosts=THREE_HOSTS, cb_open_duration_s=0)
    with pytest.raises(ValueError, match="CB_HALF_OPEN_MAX_PROBES"):
        AppConfig(spqr_hosts=THREE_HOSTS, cb_half_open_max_probes=0)
    with pytest.raises(ValueError, match="BULKHEAD_WAIT_S"):
        AppConfig(spqr_hosts=THREE_HOSTS, bulkhead_wait_s=-1.0)


@pytest.mark.parametrize(
    ("tenant_id", "expected_cell", "expected_shard"),
    [
        (1, "cell-1", "shard1"),
        (500, "cell-1", "shard1"),
        (1000, "cell-1", "shard1"),
        (1001, "cell-2", "shard2"),
        (2000, "cell-2", "shard2"),
        (2001, "cell-3", "shard3"),
        (3000, "cell-3", "shard3"),
    ],
)
def test_tenant_mapping_three_shards(
    tenant_id: int, expected_cell: str, expected_shard: str
) -> None:
    assert tenant_to_cell(tenant_id, shard_count=3) == expected_cell
    assert tenant_to_shard(tenant_id, shard_count=3) == expected_shard


def test_tenant_mapping_two_shards_and_bounds() -> None:
    assert active_cells(2) == ("cell-1", "cell-2")
    assert active_cells(3) == ("cell-1", "cell-2", "cell-3")
    assert tenant_to_cell(1500, shard_count=2) == "cell-2"
    with pytest.raises(ValueError, match="out of supported range"):
        tenant_to_cell(2001, shard_count=2)
    with pytest.raises(ValueError, match="out of supported range"):
        tenant_to_cell(0, shard_count=3)
