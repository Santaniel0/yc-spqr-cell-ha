from __future__ import annotations

import ast
import re
from pathlib import Path

import hcl2
import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_terraform_variables_forbid_burstable_and_configure_vm_defaults() -> None:
    with (ROOT / "infra" / "variables.tf").open("r", encoding="utf-8") as fh:
        parsed = hcl2.load(fh)
    variables = {k.strip('"'): v for item in parsed["variable"] for k, v in item.items()}

    assert variables["spqr_preset_id"]["default"].strip('"') == "s3-c2-m8"
    assert variables["pg_preset_id"]["default"].strip('"') == "s3-c2-m8"
    assert variables["shard_count"]["default"] == 3
    assert variables["enable_all_shards_ha"]["default"] is False
    assert variables["app_vm_zone"]["default"].strip('"') == "ru-central1-a"
    assert variables["vm_disk_type"]["default"].strip('"') == "network-hdd"
    assert variables["vm_disk_size_gb"]["default"] == 20
    assert variables["spqr_admin_user"]["default"].strip('"') == "console_ops"

    vars_text = (ROOT / "infra" / "variables.tf").read_text(encoding="utf-8")
    assert '!= "0.0.0.0/0"' in vars_text


def test_terraform_versions_has_local_backend() -> None:
    versions_text = (ROOT / "infra" / "versions.tf").read_text(encoding="utf-8")
    assert 'backend "local" {}' in versions_text


def test_terraform_main_topology_iam_and_outputs_contracts() -> None:
    main_text = (ROOT / "infra" / "main.tf").read_text(encoding="utf-8")
    outputs_text = (ROOT / "infra" / "outputs.tf").read_text(encoding="utf-8")

    # 3 AZs and 3 INFRA hosts
    for zone in ("ru-central1-a", "ru-central1-d", "ru-central1-e"):
        assert zone in main_text
    for host in ("infra_a", "infra_d", "infra_e"):
        assert host in main_text

    # Provider v0.228.0 bug workaround: omit default_route_behavior & default_target_session_attrs
    # from infra.router (server defaults are BLOCK and READ_WRITE)
    assert 'prefer_same_availability_zone = "true"' in main_text
    assert 'default_route_behavior        = "BLOCK"' not in main_text
    assert 'default_target_session_attrs  = "READ_WRITE"' not in main_text

    # Dedicated admin user with grants = ["admin"] for spqr-console (not reserved name "admin")
    assert 'resource "yandex_mdb_sharded_postgresql_user" "spqr_admin"' in main_text
    assert 'grants     = ["admin"]' in main_text

    # Aligned connection limits: 3 INFRA * 50 = 150 <= 160 < 250
    assert 'connection_limit   = "50"' in main_text
    assert "conn_limit = 160" in main_text
    assert "max_connections = 250" in main_text

    # Least-privilege 3-SA split for CNS -> YMQ (including notifications.admin + resource-scoped iam.serviceAccounts.user)
    assert 'role      = "notifications.publisher"' in main_text
    assert 'role      = "ymq.writer"' in main_text
    assert '"ymq.admin"' in main_text
    assert '"notifications.admin"' in main_text
    assert 'resource "yandex_iam_service_account_iam_member" "provisioner_sa_user"' in main_text
    assert 'role               = "iam.serviceAccounts.user"' in main_text

    # Strictly read-write DSN in outputs, never any; key outputs exported
    assert "target_session_attrs=read-write" in outputs_text
    assert "target_session_attrs=any" not in outputs_text
    for expected_out in (
        'output "cns_service_account_id"',
        'output "ymq_queue_url"',
        'output "spqr_admin_password"',
        'output "cns_publisher_access_key"',
        'output "ymq_provisioner_access_key"',
    ):
        assert expected_out in outputs_text

    # No deprecated burstable classes referenced as resource presets
    assert not re.search(r'"b[123]-c\d+-m\d+"', main_text)


def test_cloud_init_is_valid_yaml_without_hardcoded_secrets() -> None:
    raw = (ROOT / "infra" / "cloud-init.yaml").read_text(encoding="utf-8")
    rendered = re.sub(r"\$\{[^}]+\}", "placeholder", raw)
    data = yaml.safe_load(rendered)
    assert data["users"][0]["name"] == "ubuntu"
    assert any("root.crt" in cmd for cmd in data["runcmd"])
    assert "db_password" not in raw or "<export-from-terraform-output-db_password>" in raw
    assert "--host 127.0.0.1 --port 8080" in raw
    assert "CNS_VERIFY_SSL=true" in raw


def test_spqr_sql_key_ranges_created_descending_high_to_low() -> None:
    for sql_name, expected_bounds in [
        ("spqr_setup.sql", [2001, 1001, 1]),
        ("spqr_setup_2shards.sql", [1001, 1]),
    ]:
        text = (ROOT / "sql" / sql_name).read_text(encoding="utf-8")
        bounds = [
            int(m.group(1))
            for m in re.finditer(r"CREATE KEY RANGE\s+\w+\s+FROM\s+(\d+)\s+ROUTE TO", text)
        ]
        assert bounds == expected_bounds, f"{sql_name} key ranges must be descending: {bounds}"
        assert "CREATE DISTRIBUTION ds_tenants" in text
        assert "ATTACH RELATION tenant_orders DISTRIBUTION KEY tenant_id" in text
        assert "user=console_ops" in text
        assert "SHOW shards;" in text
        assert "SHOW key_ranges;" in text
        assert "SHOW pools;" in text


def test_scatter_gather_and_schema_sql() -> None:
    schema = (ROOT / "sql" / "schema.sql").read_text(encoding="utf-8")
    assert "PRIMARY KEY (tenant_id, order_id)" in schema
    assert "spqr_setup.sql" in schema

    scatter = (ROOT / "sql" / "scatter_gather_test.sql").read_text(encoding="utf-8")
    assert "__spqr__scatter_query: true" in scatter
    assert "__spqr__execute_on: shard2" in scatter
    assert "__spqr__reply_notice" in scatter
    assert "__spqr__show_notice_messages" not in scatter


def test_app_main_ast_and_no_hardcoded_personal_paths() -> None:
    source = (ROOT / "app" / "main.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    func_names = {
        node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)
    }
    assert {"create_app", "_is_transient_db_error"}.issubset(func_names)

    audit_script = (ROOT / "scripts" / "audit_yfm.py").read_text(encoding="utf-8")
    assert "C:\\Users\\" not in audit_script
    assert "YANDEX_CLOUD_DOCS_REPO" in audit_script


def test_all_project_text_files_use_lf_line_endings() -> None:
    exts = {".py", ".tf", ".tfvars", ".example", ".yaml", ".yml", ".sql", ".md", ".txt"}
    crlf_files = []
    for path in ROOT.rglob("*"):
        if any(
            part in {".terraform", "__pycache__", ".pytest_cache", ".ruff_cache", ".git"}
            for part in path.parts
        ):
            continue
        if path.is_file() and (path.suffix in exts or path.name in {".gitignore", "LICENSE"}):
            raw = path.read_bytes()
            if b"\r\n" in raw:
                crlf_files.append(str(path.relative_to(ROOT)))
    assert crlf_files == [], f"Found CRLF files: {crlf_files}"
