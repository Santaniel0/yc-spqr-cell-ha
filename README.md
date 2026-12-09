# Отказоустойчивая ячеистая архитектура на Yandex Managed Service for SPQR

Инженерный стенд и практическое руководство для `yandex-cloud/docs` (Issue [#1277](https://github.com/yandex-cloud/docs/issues/1277)): внутришардовое переключение мастера (Multi-AZ HA), кворум роутеров `INFRA` (QDB 2 из 3) и изоляция отказов шардов в трех зонах доступности (`ru-central1-a/d/e`).

## Архитектурные гарантии

* **Managed Service for SPQR (`3.2.0`):** 3 хоста `INFRA` (`s3-c2-m8` или `c3-c2-m4`) в трех зонах доступности (`ru-central1-a/d/e`; зона `ru-central1-b` не принимает новые ресурсы MDB), серверные значения по умолчанию `default_route_behavior = "BLOCK"` и `default_target_session_attrs = "READ_WRITE"` (плюс `prefer_same_availability_zone = "true"`), выделенный администратор `console_ops` с `grants = ["admin"]` для `spqr-console` (имена с префиксом `spqr` запрещены).
* **Managed Service for PostgreSQL (двухуровневый HA):** 3 шарда на гарантированных хостах `s3-c2-m8` (burstable `b1`/`b2`/`b3` запрещены проверками Terraform); `shard1` развернут в двух зонах (`a` + `e`) для демонстрации внутришардового переключения мастера, `shard2` (`e`) и `shard3` (`d`) параметризуются флагами `shard_count = 2|3` и `enable_all_shards_ha = false|true`. Лимиты соединений согласованы: `3 INFRA × 50 = 150 <= 160 < max_connections (250)`.
* **Application Plane (`app/`):** FastAPI (`uvicorn app.main:create_app --factory --host 127.0.0.1 --port 8080`) + `psycopg[binary]` (`libpq >= 16`), multi-host DSN строго с `target_session_attrs=read-write`, `sslmode=verify-full`, `load_balance_hosts=random`, `tcp_user_timeout=3000` и TCP keepalives; переключаемый режим `NAIVE_MODE=true|false` с атомарной заменой пулов, выделенным per-cell `ConnectionPool` и `psycopg.ClientCursor` (Simple Query Protocol), per-cell bulkhead и epoch-guarded Circuit Breaker.
* **Уведомления (`app/cns_notifier.py`, `scripts/setup_cns.py`):** публикация `CELL_DEGRADED` / `CELL_RECOVERED` в Yandex Cloud Notification Service (`notifications.yandexcloud.net`, `verify_ssl=True` по умолчанию) → Yandex Message Queue с разделением на 3 узких сервисных аккаунта (`cns-publisher`, `cns-to-ymq`, `ymq-provisioner`) и нативным разбором сырого JSON Yandex CNS.

## Структура проекта

* `infra/` — Terraform IaC (`versions.tf`, `variables.tf`, `main.tf`, `outputs.tf`, `terraform.tfvars.example`, `cloud-init.yaml`).
* `sql/` — настройка SPQR (`spqr_setup.sql`, `spqr_setup_2shards.sql`), схема (`schema.sql`) и сценарии проверки scatter-gather / подсказок маршрутизации (`scatter_gather_test.sql`).
* `app/` — FastAPI-приложение (`main.py`), конфигурация (`config.py`), multi-host DSN и маппинг тенантов (`dsn.py`), Per-Cell Bulkhead & Circuit Breaker (`resilience.py`), публикатор CNS (`cns_notifier.py`).
* `scripts/` — интерливированный open-loop нагрузочный генератор и чтение YMQ (`load_and_chaos.py`), настройка и удаление топика CNS (`setup_cns.py`, `cleanup_cns.py`), локальный YFM-аудитор (`audit_yfm.py`).
* `tests/` — модульные, конкурентные и контрактные тесты `pytest`.
* `docs/` — [ISSUE.md](docs/ISSUE.md), [VALIDATION.md](docs/VALIDATION.md), отчет о живом облачном прогоне [CLOUD-RUN.md](docs/CLOUD-RUN.md), патчи оглавлений [TOC-PATCHES.md](docs/yandex-cloud/TOC-PATCHES.md) и готовое YFM-руководство в `docs/yandex-cloud/ru/`.
* `.github/workflows/check.yml` — CI-проверки `ruff`, `pytest`, `terraform fmt` и `terraform validate`.

## Локальная проверка

```powershell
terraform fmt -check -recursive infra
terraform -chdir=infra init -backend=false
terraform -chdir=infra validate
ruff check app scripts tests
pytest -q tests
python scripts/audit_yfm.py --repo /path/to/yandex-cloud-docs
```

Статус локальных проверок приведен в [docs/VALIDATION.md](docs/VALIDATION.md), а фактические замеры всех пяти экспериментов живого прогона в Yandex Cloud (`2026-12-09`) — в [docs/CLOUD-RUN.md](docs/CLOUD-RUN.md).
