# Проверка реализации

Проект: отказоустойчивая ячеистая архитектура на Yandex Managed Service for SPQR (Issue [#1277](https://github.com/yandex-cloud/docs/issues/1277)).

Среда локальной проверки: Windows, Python 3.12 (`.venv`), Terraform 1.16.3, провайдер `yandex-cloud/yandex` 0.228.0, `hashicorp/random` 3.9.1, эталонное дерево `yandex-cloud/docs` коммита `2a674ee8`.

## Выполнено локально

| Проверка | Команда / инструмент | Результат |
| --- | --- | --- |
| Форматирование Terraform | `terraform fmt -check -recursive infra` | PASS |
| Валидация схемы Terraform (провайдер `yandex` 0.228.0) | `terraform -chdir=infra init -backend=false` + `terraform -chdir=infra validate` | PASS (0 errors) |
| Модульные, конкурентные и контрактные тесты Python | `pytest -q tests` | PASS (47 passed) |
| Статический линтер Python | `ruff check app scripts tests` | PASS (0 errors) |
| Аудит YFM-документации против `2a674ee8` | `python scripts/audit_yfm.py --repo <path>` | PASS (0 missing presets, 0 broken links/anchors, 0 CRLF, 0 `\n` in Mermaid) |

### Что покрыто локальными тестами и аудитом провайдера

* **Провайдер `yandex 0.228.0` и Terraform (`tests/test_infra_and_sql.py`):**
  * Подтверждено по исходному коду провайдера `yandex 0.228.0`: `config.sharded_postgresql_config.infra.resources.disk_size` задается в **гигабайтах** (`datasize.ToBytes`).
  * Устранены баги `yandex 0.228.0` protobuf enum filler: `default_route_behavior` и `default_target_session_attrs` убраны из `infra.router` (используются серверные дефолты Managed SPQR `BLOCK` и `READ_WRITE`).
  * Добавлен выделенный админ-пользователь `console_ops` с `grants = ["admin"]` для TLS-доступа в `spqr-console` (имена с префиксом `spqr` в Managed SPQR запрещены).
  * Раскладка 3 зон доступности обновлена на `ru-central1-a`, `ru-central1-d`, `ru-central1-e` (`ru-central1-b` не принимает новые кластеры MDB).
  * Согласованы лимиты соединений (`connection_limit = "50"` на роутере, `conn_limit = 160` и `max_connections = 250` на шардах PG).
  * Разделены 3 узких сервисных аккаунта CNS → YMQ (`cns-publisher` с `notifications.publisher`, `cns-to-ymq` с `ymq.writer`, `ymq-provisioner` с `ymq.admin` + `notifications.admin` + ресурсной `iam.serviceAccounts.user` на `cns-to-ymq`).
  * Конфигурируемая ВМ приложения (`app_vm_zone = "ru-central1-a"`, `vm_disk_type = "network-hdd"`, `vm_disk_size_gb = 20`), `backend "local" {}`, запрет `0.0.0.0/0` в `ssh_allowed_cidr` и запрет burstable-классов `b1`/`b2`/`b3`.
* **DSN и конфигурация (`tests/test_dsn_and_config.py`):** строгие проверки `target_session_attrs=read-write`, `sslmode=verify-full` + непустой `sslrootcert`, минимум 2 уникальных хоста в multi-host режиме, `load_balance_hosts in {"random", "disable"}`, `tcp_user_timeout=3000` + TCP keepalives, экранирование спецсимволов, границы всех числовых параметров `AppConfig`.
* **Изоляция ячеек (`tests/test_resilience.py`):** epoch-guarded `CellCircuitBreaker` (защита от stale `CLOSED`-запросов и probe из прошлых эпох в `HALF_OPEN`), освобождение слота probe при `BaseException`, изоляция ошибок `on_transition` от `fn()`, многопоточное сравнение `NAIVE_MODE=true` vs `NAIVE_MODE=false`, идемпотентный retry.
* **Приложение FastAPI (`tests/test_app_main.py`):** атомарный `swap_pool` под конкурентной нагрузкой, выделенный per-cell `ConnectionPool` + `psycopg.ClientCursor` в `NAIVE_MODE=false`, точная классификация `_is_transient_db_error` (исключены `PoolTimeout` и таймауты), клиентское суммирование строк в `/admin/scatter-count`, валидация `execute_on` и границ `tenant_id`.
* **Контур уведомлений CNS → YMQ (`tests/test_cns_notifier.py`, `tests/test_load_and_chaos.py`):** `verify_ssl=True` по умолчанию, валидация `SQSServiceAccountId` и `ReturnSubscriptionArn=True` в `setup_cns.py`, нативный разбор сырого JSON Yandex CNS (и распаковка SNS-обертки `moto`) с мульти-poll в `read_ymq_alerts`, интерливированный `tenant_pool_for_cells` (ровно 20 RPS на ячейку каждую секунду при 60 RPS / 3 шардах).
* **SQL и YFM (`tests/test_infra_and_sql.py`, `scripts/audit_yfm.py`):** `SET __spqr__reply_notice TO true;`, убывающий порядок `CREATE KEY RANGE`, все `{{ пресеты }}`, относительные ссылки, `#якоря`, `<br/>` в Mermaid, 0 CRLF.

## Живой облачный прогон в Yandex Cloud (выполнен `2026-12-09`)

Все пять экспериментов и полный цикл жизненного цикла стенда выполнены вживую в изолированном каталоге `lab-proj2-spqr` (`ru-central1-a/d/e`, Managed SPQR `3.2.0`, 3 шарда Managed PostgreSQL 16 `s3-c2-m8`, ВМ `standard-v3`, CNS → YMQ).

* **Развертывание через `terraform apply`:** ~19 мин, подтверждена работа `AddShard` с раздельными группами безопасности `sg-spqr` и `sg-shard1..3`.
* **Настройка `spqr-console` под `console_ops`:** `rc=0`, `SHOW shards;` подтвердил `shard1`, `shard2`, `shard3`.
* **Пять экспериментов:** все 5 сценариев (`PASS`), все 12 плейсхолдеров в YFM-руководстве заменены фактическими замерами.
* **Полный отчет и сырые артефакты:** см. [CLOUD-RUN.md](CLOUD-RUN.md) и [artifacts/cloud/cloud-run-summary.json](../artifacts/cloud/cloud-run-summary.json).
* **Очистка:** удален топик CNS (`scripts/cleanup_cns.py`) и запущен полный `terraform destroy`.
