# Отказоустойчивая ячеистая архитектура на {{ mspqr-name }}: внутришардовая высокая доступность, кворум роутеров и изоляция отказов шардов

В этом руководстве вы развернете в трех зонах доступности отказоустойчивый стенд на базе {{ mspqr-full-name }} и {{ mpg-full-name }}. Вы проверите на практике два уровня отказоустойчивости. Сначала — переключение мастера внутри шарда и кворум роутеров {{ mspqr-name }}. Затем — изоляцию отказа одного шарда, чтобы остальные шарды продолжали работать.

Когда нагрузка превышает пределы одного инстанса {{ PG }}, шардирование через {{ SPQR }} убирает ограничение по нагрузке на один кластер. Без ячеистой (cell-based) изоляции отказ одного шарда выводит из строя все приложение. Зависшие запросы занимают общий пул соединений. Нешардированный запрос без ключа маршрутизации завершается ошибкой, даже если два других шарда работают.

В этом руководстве вы проведете пять экспериментов:

1. Проверите базовую нагрузку (60 RPS по 300 тенантам) и распределение строк по трем шардам {{ mpg-name }}.
1. Переключите мастер в двуххостовом шарде `shard1` и убедитесь, что ячейка 1 (`cell-1`) сохраняет запись при `target_session_attrs=read-write`.
1. Смоделируете потерю одного из трех хостов `INFRA` (совмещают роли роутера и координатора) и сравните работу одного FQDN с multi-host DSN при кворуме базы правил шардирования QDB (2 из 3).
1. Смоделируете сетевой разрыв без TCP RST (TCP blackhole) и остановку `shard1`. Сравните каскадный отказ при `NAIVE_MODE=true` с изоляцией `cell-1` при `NAIVE_MODE=false`. Проверите доставку событий `CELL_DEGRADED` и `CELL_RECOVERED` из {{ cns-full-name }} в {{ message-queue-full-name }}.
1. Воспроизведете мультишардовые запросы (scatter-gather) без ключа шардирования и проверите защиту на уровне роутера {{ SPQR }}.

## Архитектура стенда {#architecture}

Стенд состоит из трех независимых плоскостей в одной [облачной сети](../../vpc/concepts/network.md) с подсетями в зонах `{{ region-id }}-a`, `{{ region-id }}-b` и `{{ region-id }}-d`.

```mermaid
flowchart TB
    Client["Нагрузочный генератор<br/>60 RPS / 300 тенантов"] --> App["ВМ {{ compute-name }} (sg-app)<br/>FastAPI + psycopg v3 (libpq >= 16)<br/>Per-Cell Bulkhead + Circuit Breaker"]
    App -->|"multi-host DSN<br/>target_session_attrs=read-write"| SPQR["{{ mspqr-name }} (sg-spqr)<br/>3 хоста INFRA: a / b / d<br/>Кворум QDB (Raft): 2 из 3"]
    SPQR -->|"tenant_id 1..1000"| S1["shard1 (sg-shard1)<br/>Multi-AZ HA: 2 хоста (a + b)"]
    SPQR -->|"tenant_id 1001..2000"| S2["shard2 (sg-shard2)<br/>1 хост (b) или 2 хоста в HA"]
    SPQR -->|"tenant_id 2001..3000"| S3["shard3 (sg-shard3)<br/>1 хост (d) или 2 хоста в HA"]
    App -.->|"CELL_DEGRADED /<br/>CELL_RECOVERED"| CNS["{{ cns-name }}"]
    CNS -.-> YMQ["{{ message-queue-full-name }}"]
    SPQR -.-> Monium["{{ monium-full-name }}"]
```

Ключевые механизмы стенда:

* **QDB** — база правил шардирования (кластер etcd с консенсусом Raft), размещенная на трех хостах `INFRA`.
* **Ограничение параллелизма на ячейку (per-cell bulkhead)** — отдельный семафор на каждую ячейку, который не дает медленному шарду занять все потоки приложения.
* **Прерыватель цепи (Circuit Breaker)** — автомат состояний `CLOSED → OPEN → HALF_OPEN → CLOSED`. После серии ошибок в одной ячейке он переходит в `OPEN` и включает быстрый отказ (fail-fast), а после паузы проверяет восстановление пробным запросом (`HALF_OPEN`).

### Отказовые домены и механизмы защиты {#fault-domains}

| Плоскость | Компонент | Группа безопасности | Механизм отказоустойчивости | Область влияния отказа |
| --- | --- | --- | --- | --- |
| Маршрутизация и QDB | Кластер {{ mspqr-name }} (3 хоста `INFRA` в `{{ region-id }}-a/b/d`) | `sg-spqr` | Кворум QDB 2 из 3 по Raft + multi-host DSN на клиенте | Потеря 1 зоны маршрутизации не прерывает работу |
| Данные — `cell-1` | `shard1` (`tenant_id` 1..1000), 2 хоста в `a` и `b` | `sg-shard1` | Внутришардовое переключение мастера (HA) + `target_session_attrs=read-write` | Потеря 1 хоста прозрачна; полный отказ изолирован в `cell-1` |
| Данные — `cell-2` | `shard2` (`tenant_id` 1001..2000), хост в `b` | `sg-shard2` | Отдельная группа безопасности, per-cell bulkhead и Circuit Breaker | Изолирован в `cell-2` |
| Данные — `cell-3` | `shard3` (`tenant_id` 2001..3000), хост в `d` | `sg-shard3` | Отдельная группа безопасности, per-cell bulkhead и Circuit Breaker | Изолирован в `cell-3` |
| Приложение и алерты | ВМ {{ compute-name }} + {{ cns-name }} + {{ message-queue-name }} | `sg-app` | Per-cell bulkhead, Circuit Breaker, клиентские TCP-таймауты | Быстрый отказ HTTP `503` для деградировавшей ячейки без влияния на остальные |

{% note info %}

Стенд демонстрирует отказоустойчивость уровня маршрутизации и данных с тремя учебными упрощениями:
* ВМ приложения развернута в одном экземпляре в зоне `{{ region-id }}-a`. Для промышленной эксплуатации вынесите приложение в группу ВМ в трех зонах за балансировщиком.
* Ограничители параллелизма (per-cell bulkhead) и прерыватели цепи (Circuit Breaker) хранят состояние в памяти процесса приложения и не синхронизируются между инстансами.
* При `enable_all_shards_ha = false` два хоста есть только у `shard1`, а `shard2` и `shard3` работают на одном хосте.

{% endnote %}

## Перед началом работы {#before-you-begin}

Убедитесь, что у вас готовы следующие ресурсы и инструменты:

* активный платежный аккаунт {{ yandex-cloud }} и отдельный каталог для стенда;
* установленные и настроенные `yc` CLI, {{ TF }} 1.10+, Python 3.12+, `jq` и клиент `psql`;
* назначенные роли для развертывания кластеров {{ mspqr-name }} и {{ mpg-name }} (см. [роли для создания кластера](../../managed-spqr/operations/cluster-create.md#roles)), а также права на создание ВМ, сетей, сервисных аккаунтов и очередей {{ message-queue-name }};
* ключ SSH для доступа на ВМ и внешний IP-адрес оператора в формате `<IP>/32` для ограничения входящего трафика.

1. Скачайте исходный код стенда из [репозитория](https://github.com/Santaniel0/yc-spqr-cell-ha/tree/v1.0.0) (или [архив проверенной версии](https://github.com/Santaniel0/yc-spqr-cell-ha/archive/refs/tags/v1.0.0.zip)) и перейдите в каталог проекта.

### Требуемые квоты {#quotas}

Для стандартной конфигурации из трех шардов (`shard_count = 3`, `enable_all_shards_ha = false`) проверьте свободные [квоты {{ mspqr-name }}](../../managed-spqr/concepts/limits.md) и [{{ mpg-name }}](../../managed-postgresql/concepts/limits.md):

| Квота | Потребуется для стенда (3 шарда) | Потребуется в экономном режиме (`shard_count = 2`) | Базовая квота облака |
| --- | --- | --- | --- |
| Кластеры MDB (`mdb.clusters.count`) | 4 (1 {{ SPQR }} + 3 {{ PG }}) | 3 (1 {{ SPQR }} + 2 {{ PG }}) | 16 |
| Ядра CPU MDB (`mdb.cpu.count`) | 14 vCPU (7 хостов `s3-c2-m8`) | 12 vCPU (6 хостов `s3-c2-m8`) | 64 |
| Оперативная память MDB (`mdb.memory.size`) | 56 ГБ (`28 ГБ` на `c3-c2-m4`) | 48 ГБ (`24 ГБ` на `c3-c2-m4`) | 512 ГБ |
| Диски MDB (`mdb.ssd.size`) | 140 ГБ (`network-ssd`) | 120 ГБ (`network-ssd`) | 4 096 ГБ |

{% note warning %}

Стенд использует только гарантированные классы хостов `s3-c2-m8` (2 vCPU со 100% производительностью, 8 ГБ RAM) или `c3-c2-m4` (2 vCPU, 4 ГБ RAM). В {{ yandex-cloud }} нельзя создать кластеры с гарантированной долей vCPU ниже 100% (`b1`, `b2`, `b3`). Подробнее см. [классы хостов {{ mspqr-full-name }}](../../managed-spqr/concepts/instance-types.md#available-flavors).

{% endnote %}

### Необходимые платные ресурсы {#paid-resources}

В стоимость прогона входят:

* кластер {{ mspqr-name }} из трех хостов `INFRA` класса `s3-c2-m8` — см. [тарифы {{ mspqr-name }}](../../managed-spqr/pricing.md);
* кластеры {{ mpg-name }} класса `s3-c2-m8`: 4 хоста при `shard_count = 3` (2 хоста на `shard1` и по 1 хосту на `shard2` и `shard3`) или 3 хоста при `shard_count = 2` — см. [тарифы {{ mpg-name }}](../../managed-postgresql/pricing.md);
* ВМ {{ compute-name }} `standard-v3` (2 vCPU, 4 ГБ RAM, диск 20 ГБ `network-hdd`, публичный IP-адрес) — см. [тарифы {{ compute-name }}](../../compute/pricing.md);
* очередь {{ message-queue-name }} и отправка тестовых уведомлений {{ cns-name }} — см. [тарифы {{ message-queue-name }}](../../message-queue/pricing.md).

После экспериментов удалите все ресурсы, чтобы остановить тарификацию.

## Подготовка инфраструктуры {#infrastructure}

Конфигурация {{ TF }} лежит в каталоге `infra/`. Она создает:

* облачную сеть и три подсети в зонах `{{ region-id }}-a`, `{{ region-id }}-b` и `{{ region-id }}-d`;
* пять групп безопасности (`sg-app`, `sg-spqr`, `sg-shard1`..`sg-shard3`);
* кластер {{ mspqr-name }} с тремя хостами `INFRA` и пользователями `appuser` и `spqr_admin` (`grants = ["admin"]`);
* кластеры-шарды {{ mpg-name }};
* ВМ {{ compute-name }} для приложения (FastAPI привязан к `127.0.0.1:8080`, снаружи открыт только SSH);
* очередь {{ message-queue-name }} и три узких сервисных аккаунта для {{ cns-name }} (если `enable_cns_ymq = true`).

Все шаги этого раздела выполните **на локальной машине**.

1. Аутентифицируйте {{ TF }} через переменную окружения `YC_TOKEN` (не сохраняйте токен в `.tfvars`):

   ```bash
   export YC_TOKEN=$(yc iam create-token)
   ```

1. Скопируйте `infra/terraform.tfvars.example` в `infra/terraform.tfvars` и заполните параметры `cloud_id`, `folder_id`, `ssh_public_key` и `ssh_allowed_cidr`:

   ```hcl
   cloud_id             = "<идентификатор-облака>"
   folder_id            = "<идентификатор-каталога>"
   prefix               = "spqr-cell"
   ssh_public_key       = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAI... operator@host"
   ssh_allowed_cidr     = "203.0.113.10/32"
   shard_count          = 3
   enable_all_shards_ha = false
   spqr_preset_id       = "s3-c2-m8"
   pg_preset_id         = "s3-c2-m8"
   app_vm_zone          = "{{ region-id }}-a"
   vm_disk_type         = "network-hdd"
   vm_disk_size_gb      = 20
   enable_cns_ymq       = true
   ```

   Для промышленной эксплуатации установите `enable_all_shards_ha = true`, чтобы каждый шард имел по два хоста в разных зонах доступности.

   {% note warning %}

   Всегда ограничивайте `ssh_allowed_cidr` своим адресом `<ваш-IP>/32`, бастион-хостом или VPN. Не оставляйте `0.0.0.0/0` для SSH-доступа — проверка в `infra/variables.tf` отклонит такое значение на этапе `terraform plan`.

   {% endnote %}

1. Инициализируйте {{ TF }} и разверните стенд. Храните файл состояния в приватном каталоге с правами `0700` вне облачных дисков, потому что он содержит пароли БД и статические ключи:

   ```bash
   mkdir -p -m 0700 "$HOME/.local/state/spqr-cell"
   terraform -chdir=infra init -backend-config="path=$HOME/.local/state/spqr-cell/terraform.tfstate"
   terraform -chdir=infra plan -out="$HOME/.local/state/spqr-cell/spqr-cell.tfplan"
   terraform -chdir=infra apply "$HOME/.local/state/spqr-cell/spqr-cell.tfplan"
   rm -f "$HOME/.local/state/spqr-cell/spqr-cell.tfplan"
   chmod 0600 "$HOME/.local/state/spqr-cell/terraform.tfstate"
   ```

   Фактическое время развертывания: `[будет заполнено после живого прогона]`.

1. Сохраните выходные параметры {{ TF }} на локальной машине:

   ```bash
   export APP_VM_IP=$(terraform -chdir=infra output -raw app_vm_public_ip)
   export SPQR_HOST_A=$(terraform -chdir=infra output -json spqr_infra_fqdns | jq -r '.[0]')
   export SPQR_HOSTS=$(terraform -chdir=infra output -json spqr_infra_fqdns | jq -r 'join(",")')
   export DB_PASSWORD=$(terraform -chdir=infra output -raw db_password)
   export SPQR_ADMIN_PASSWORD=$(terraform -chdir=infra output -raw spqr_admin_password)
   export YMQ_QUEUE_URL=$(terraform -chdir=infra output -raw ymq_queue_url)
   export CNS_SA_ID=$(terraform -chdir=infra output -raw cns_service_account_id)
   export CNS_PUBLISHER_ACCESS_KEY=$(terraform -chdir=infra output -raw cns_publisher_access_key)
   export CNS_PUBLISHER_SECRET_KEY=$(terraform -chdir=infra output -raw cns_publisher_secret_key)
   export YMQ_PROVISIONER_ACCESS_KEY=$(terraform -chdir=infra output -raw ymq_provisioner_access_key)
   export YMQ_PROVISIONER_SECRET_KEY=$(terraform -chdir=infra output -raw ymq_provisioner_secret_key)
   ```

Настройки роутера и групп безопасности в `infra/main.tf`:

* Кластер {{ mspqr-name }} использует серверные значения по умолчанию `default_route_behavior = "BLOCK"` (блокирует нешардированные мультишардовые запросы на роутере) и `default_target_session_attrs = "READ_WRITE"` (направляет запись только на хост-мастер шарда) — см. [настройки {{ SPQR }}](../../managed-spqr/concepts/settings-list.md). В блоке `router` явно задано `prefer_same_availability_zone = "true"` для снижения межзональных задержек.
* Вместо одной общей группы безопасности для роутера и шардов конфигурация создает отдельные группы `sg-shard1`..`sg-shard3`, чтобы в эксперименте 4 можно было изолировать один шард без влияния на остальные.

## Настройка шардирования и диагностика через spqr-console {#spqr-setup}

На этом шаге вы перенесете код на ВМ, настроите правила шардирования в административной консоли `spqr-console` и создадите таблицу заказов.

1. **На локальной машине** скопируйте код приложения, SQL-скрипты и утилиты на ВМ, а затем передайте переменные окружения и подключитесь по SSH:

   ```bash
   scp -r app sql scripts ubuntu@${APP_VM_IP}:/opt/spqr-cell/
   ssh ubuntu@${APP_VM_IP}
   ```

1. **На ВМ приложения** экспортируйте полученные на предыдущем шаге значения `SPQR_HOST_A`, `SPQR_HOSTS`, `DB_PASSWORD` и `SPQR_ADMIN_PASSWORD` (подставьте ваши значения из вывода `terraform output` на локальной машине). Затем подключитесь к `spqr-console` под выделенным пользователем `spqr_admin` с проверкой TLS-сертификата ([подробнее о подключении](../../managed-spqr/operations/connect.md#with-ssl)):

   ```bash
   PGPASSWORD="${SPQR_ADMIN_PASSWORD}" psql "host=${SPQR_HOST_A} \
     port={{ port-mpg }} \
     sslmode=verify-full \
     sslrootcert=~/.postgresql/root.crt \
     dbname=spqr-console \
     user=spqr_admin" \
     -f /opt/spqr-cell/sql/spqr_setup.sql
   ```

   Если вы развернули стенд в экономном режиме (`shard_count = 2`), передайте файл `/opt/spqr-cell/sql/spqr_setup_2shards.sql`, а в следующих шагах укажите `SHARD_COUNT=2` и `--shards 2`.

   Файл `sql/spqr_setup.sql` создает диапазонное распределение по целочисленному ключу `tenant_id` и привязывает таблицу `tenant_orders`:

   ```sql
   CREATE DISTRIBUTION ds_tenants COLUMN TYPES integer;
   ALTER DISTRIBUTION ds_tenants ATTACH RELATION tenant_orders DISTRIBUTION KEY tenant_id;

   CREATE KEY RANGE krid3 FROM 2001 ROUTE TO shard3 FOR DISTRIBUTION ds_tenants;
   CREATE KEY RANGE krid2 FROM 1001 ROUTE TO shard2 FOR DISTRIBUTION ds_tenants;
   CREATE KEY RANGE krid1 FROM 1 ROUTE TO shard1 FOR DISTRIBUTION ds_tenants;
   ```

   {% note warning %}

   Создавайте диапазоны ключей строго от большего значения нижней границы к меньшему (`2001` → `1001` → `1`). В QDB каждый новый диапазон простирается до бесконечности вправо; обратный порядок приведет к ошибке `key range krid2 intersects with key range krid1 in QDB`.

   {% endnote %}

1. **На ВМ приложения** проверьте состояние координаторов, шардов и пулов соединений в `spqr-console`:

   ```sql
   SHOW shards;
   SHOW key_ranges;
   SHOW routers;
   SHOW pools;
   SHOW backend_connections;
   ```

   Пример результата на тестовом стенде: `[будет заполнено после живого прогона]`.

   Команда `SHOW routers` подтверждает, что все три хоста `INFRA` синхронизированы через QDB. Команды `SHOW pools` и `SHOW backend_connections` показывают серверные пулы к каждому шарду {{ mpg-name }}.

1. **На ВМ приложения** создайте таблицу `tenant_orders` через роутер {{ SPQR }} с обязательным параметром `target_session_attrs=read-write` (строго после `spqr_setup.sql`):

   ```bash
   PGPASSWORD="${DB_PASSWORD}" psql "host=${SPQR_HOSTS} \
     port={{ port-mpg }} \
     sslmode=verify-full \
     sslrootcert=~/.postgresql/root.crt \
     dbname=appdb \
     user=appuser \
     target_session_attrs=read-write \
     load_balance_hosts=random \
     connect_timeout=2" \
     -f /opt/spqr-cell/sql/schema.sql
   ```

   Первичный ключ `PRIMARY KEY (tenant_id, order_id)` включает ключ шардирования. Это локально гарантирует уникальность внутри каждого шарда и позволяет безопасно повторять идемпотентные вставки (`ON CONFLICT DO NOTHING`) при переключениях мастера или роутера.

## Настройка контура уведомлений {{ cns-name }} и запуск приложения {#cns-and-app}

Этот шаг связывает переходы состояния Circuit Breaker (`CELL_DEGRADED` и `CELL_RECOVERED`) с топиком [{{ cns-name }}](../../notifications/concepts/topics.md) и очередью {{ message-queue-name }}. Если вы разворачивали стенд с `enable_cns_ymq = false`, пропустите пункт 1 и оставьте `CNS_TOPIC_ARN` пустым.

Для принципа наименьших привилегий ключи разделены: административный ключ `ymq_provisioner` (`notifications.admin` + `ymq.admin` + `iam.serviceAccounts.user` на `cns-to-ymq`) используется только для настройки и удаления топика, а в `/etc/spqr-cell/app.env` на ВМ записывается только ключ `cns_publisher` (`notifications.publisher`).

1. **На локальной машине** создайте топик {{ cns-name }} с атрибутом `SQSServiceAccountId` и подпишите на него очередь {{ message-queue-name }} (см. [начало работы с топиками {{ cns-name }}](../../notifications/quickstart-topics.md#create-topic) и [AWS SDK для Python](../../notifications/tools/sdk-python.md#aws-sdk)):

   ```bash
   export CNS_TOPIC_ARN=$(AWS_ACCESS_KEY_ID="${YMQ_PROVISIONER_ACCESS_KEY}" \
     AWS_SECRET_ACCESS_KEY="${YMQ_PROVISIONER_SECRET_KEY}" \
     python3 scripts/setup_cns.py \
       --topic-name spqr-cell-alerts-topic \
       --ymq-queue-url "${YMQ_QUEUE_URL}" \
       --sa-id "${CNS_SA_ID}" | jq -r '.topic_arn')
   echo "CNS_TOPIC_ARN=${CNS_TOPIC_ARN}"
   ```

   Модуль `app/cns_notifier.py` публикует JSON-уведомления в `https://{{ cns-host }}/` в отдельном фоновом пуле потоков (`MessageStructure="json"` с полями `default` и `sqs`). Публикация не блокирует клиентские запросы. Проверка TLS включена по умолчанию (`CNS_VERIFY_SSL=true`).

1. **На ВМ приложения** атомарно создайте файл `/etc/spqr-cell/app.env` с правами `0600` (подставьте значения переменных, полученных на локальной машине) и запустите сервис:

   ```bash
   sudo install -m 0600 -o ubuntu -g ubuntu /dev/null /etc/spqr-cell/app.env
   cat <<EOF > /etc/spqr-cell/app.env
   SPQR_HOSTS=${SPQR_HOSTS}
   SPQR_PORT={{ port-mpg }}
   SPQR_DBNAME=appdb
   SPQR_USER=appuser
   SPQR_PASSWORD=${DB_PASSWORD}
   SPQR_SSLMODE=verify-full
   SPQR_SSLROOTCERT=/home/ubuntu/.postgresql/root.crt
   SPQR_TARGET_SESSION_ATTRS=read-write
   SPQR_LOAD_BALANCE_HOSTS=random
   SHARD_COUNT=3
   NAIVE_MODE=false
   CONNECT_TIMEOUT_S=2
   TCP_USER_TIMEOUT_MS=3000
   STATEMENT_TIMEOUT_MS=1500
   CELL_MAX_CONCURRENCY=8
   CB_FAILURE_THRESHOLD=5
   CB_OPEN_DURATION_S=10
   CB_HALF_OPEN_MAX_PROBES=1
   CNS_TOPIC_ARN=${CNS_TOPIC_ARN}
   CNS_ENDPOINT_URL=https://{{ cns-host }}/
   CNS_REGION={{ region-id }}
   CNS_VERIFY_SSL=true
   AWS_ACCESS_KEY_ID=${CNS_PUBLISHER_ACCESS_KEY}
   AWS_SECRET_ACCESS_KEY=${CNS_PUBLISHER_SECRET_KEY}
   EOF
   sudo systemctl enable --now spqr-cell-api.service
   ```

1. **На ВМ приложения** убедитесь, что сервис работает в устойчивом режиме и использует все три хоста `INFRA` с `target_session_attrs=read-write`:

   ```bash
   curl -s http://127.0.0.1:8080/health | jq .
   curl -s http://127.0.0.1:8080/health/cells | jq .
   ```

## Эксперимент 1: базовая нагрузка и проверка изоляции данных {#exp-baseline}

Убедитесь, что трафик равномерно распределяется по трем ячейкам и каждая строка попадает строго в свой шард {{ mpg-name }}.

1. **На ВМ приложения** запустите нагрузочный генератор (60 RPS в течение 30 секунд равномерно по 300 тенантам — по 20 RPS в каждую ячейку на каждой секунде):

   ```bash
   /opt/spqr-cell/venv/bin/python /opt/spqr-cell/scripts/load_and_chaos.py load \
     --url http://127.0.0.1:8080 \
     --rps 60 \
     --duration 30 \
     --shards 3
   ```

1. Получите FQDN хостов каждого шарда **на локальной машине**:

   ```bash
   terraform -chdir=infra output -json pg_shards | jq .
   ```

   Затем **на ВМ приложения** подключитесь напрямую к хосту каждого шарда {{ mpg-name }} и проверьте границы `tenant_id`:

   ```bash
   set -a; source /etc/spqr-cell/app.env; set +a
   PGPASSWORD="${SPQR_PASSWORD}" psql \
     "host=<FQDN_хоста_шарда> port={{ port-mpg }} sslmode=verify-full sslrootcert=/home/ubuntu/.postgresql/root.crt dbname=appdb user=appuser target_session_attrs=read-write" \
     -c "SELECT min(tenant_id), max(tenant_id), count(*) FROM tenant_orders;"
   ```

   Ожидаемый результат: на `shard1` находятся только тенанты `1..1000`, на `shard2` — `1001..2000`, на `shard3` — `2001..3000`.

1. Откройте [{{ monium-full-name }}]({{ link-monium }}), перейдите на дашборд **{{ mspqr-name }} — Cluster Overview** и выберите созданный кластер (см. [настройку мониторинга {{ mspqr-name }}](../../managed-spqr/operations/monitoring.md#monitoring-integration)). Убедитесь, что метрики `spqr-is-alive` и `etcd-is-alive` равны `3`, а роутеры получают нагрузку равномерно.

Пример результата на тестовом стенде: `[будет заполнено после живого прогона]`.

## Эксперимент 2: внутришардовое переключение мастера на shard1 {#exp-intra-shard-ha}

Проверьте внутришардовую отказоустойчивость: когда в шарде `shard1` работают два хоста в разных зонах доступности, `cell-1` переходит на новый мастер без длительного простоя. Ячейки `cell-2` и `cell-3` не затрагиваются.

1. **На ВМ приложения** запустите фоновую нагрузку на 90 секунд (60 RPS):

   ```bash
   /opt/spqr-cell/venv/bin/python /opt/spqr-cell/scripts/load_and_chaos.py load \
     --url http://127.0.0.1:8080 \
     --rps 60 \
     --duration 90 \
     --shards 3
   ```

1. **На локальной машине** на 15-й секунде переключите мастер на двуххостовом кластере `spqr-cell-shard1` (см. [переключение мастера в {{ mpg-name }}](../../managed-postgresql/operations/update.md#start-manual-failover)):

   ```bash
   {{ yc-mdb-pg }} cluster start-failover spqr-cell-shard1
   ```

1. **На ВМ приложения** проанализируйте посекундную таблицу нагрузки и статус `GET /health/cells`:

   * Благодаря `target_session_attrs=read-write` роутер {{ SPQR }} автоматически направляет запись на новый мастер `shard1`, а не на реплику.
   * Идемпотентные повторные попытки (`ON CONFLICT DO NOTHING`) сглаживают кратковременный разрыв TCP-соединения при смене роли.
   * Ячейки `cell-2` и `cell-3` сохраняют стабильную работу и p95 во время переключения.

| Ячейка | Запросов | HTTP 200 | HTTP 503 | Доступность, % | p50, мс | p95, мс |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `cell-1` (переключение мастера) | `[будет заполнено после живого прогона]` | — | — | — | — | — |
| `cell-2` | `[будет заполнено после живого прогона]` | — | — | — | — | — |
| `cell-3` | `[будет заполнено после живого прогона]` | — | — | — | — | — |

## Эксперимент 3: потеря одного из трех хостов INFRA {#exp-infra-failover}

Убедитесь, что кворум QDB (2 из 3 хостов `INFRA`) и multi-host DSN драйвера `psycopg` v3 (`libpq >= 16`) сохраняют доступность кластера при потере одной зоны маршрутизации.

1. **На ВМ приложения** переключите сервис в наивный режим (`NAIVE_MODE=true`, один FQDN `INFRA`):

   ```bash
   curl -s -X POST http://127.0.0.1:8080/admin/mode \
     -H "Content-Type: application/json" \
     -d '{"naive_mode": true, "reset_breakers": true}' | jq .
   ```

1. **На ВМ приложения** запустите фоновую нагрузку и заблокируйте сетевой маршрут к первому хосту `INFRA` (`SPQR_HOST_A`):

   ```bash
   set -a; source /etc/spqr-cell/app.env; set +a
   FIRST_INFRA=$(echo "${SPQR_HOSTS}" | cut -d',' -f1)
   INFRA_A_IP=$(getent ahostsv4 "${FIRST_INFRA}" | awk 'NR==1 {print $1}')
   sudo ip route add blackhole "${INFRA_A_IP}/32"
   ```

   В режиме одного FQDN приложение полностью теряет связь со всеми тремя ячейками. Снимите блокировку перед переходом к следующему шагу:

   ```bash
   sudo ip route del blackhole "${INFRA_A_IP}/32"
   ```

1. **На ВМ приложения** верните устойчивый режим с multi-host DSN на все три FQDN (`load_balance_hosts=random`, `connect_timeout=2`, `target_session_attrs=read-write`):

   ```bash
   curl -s -X POST http://127.0.0.1:8080/admin/mode \
     -H "Content-Type: application/json" \
     -d '{"naive_mode": false, "reset_breakers": true}' | jq .
   ```

1. **На ВМ приложения** повторите блокировку `sudo ip route add blackhole "${INFRA_A_IP}/32"` во время нагрузки. Два оставшихся хоста сохраняют кворум QDB (`etcd-is-alive = 2`). Клиентский драйвер переключается на доступные роутеры после срабатывания `connect_timeout` (2 с), поэтому переключение занимает около 2–3 с. По завершении теста снимите блокировку командой `sudo ip route del blackhole "${INFRA_A_IP}/32"`.

Пример сравнения (`NAIVE_MODE=true` против `NAIVE_MODE=false`): `[будет заполнено после живого прогона]`.

## Эксперимент 4: TCP blackhole и остановка shard1 {#exp-shard-blackhole}

Смоделируйте полный отказ ячейки `cell-1` двумя способами. Сначала создайте сетевой обрыв без TCP RST (TCP blackhole) — удалите правило в группе безопасности, чтобы сеть молча отбрасывала пакеты (см. [удаление правила группы безопасности](../../vpc/operations/security-group-delete-rule.md)). Затем остановите кластер `shard1`.

### Каскадный отказ при NAIVE_MODE=true {#exp-blackhole-naive}

1. **На ВМ приложения** переключите приложение в наивный режим с общим пулом соединений без per-cell bulkhead и без Circuit Breaker:

   ```bash
   curl -s -X POST http://127.0.0.1:8080/admin/mode \
     -H "Content-Type: application/json" \
     -d '{"naive_mode": true, "reset_breakers": true}' | jq .
   ```

1. **На ВМ приложения** запустите нагрузку на 60 секунд. Одновременно **на локальной машине** удалите в группе безопасности `spqr-cell-sg-shard1` входящее правило TCP `{{ port-mpg }}` от `spqr-cell-sg-spqr`:

   ```bash
   SG_SHARD1_ID=$(terraform -chdir=infra output -json shard_security_group_ids | jq -r '.shard1')
   yc vpc security-group get "${SG_SHARD1_ID}"
   yc vpc security-group update-rules "${SG_SHARD1_ID}" --delete-rule-id <ID_правила_от_sg-spqr>
   ```

1. **На ВМ приложения** зафиксируйте состояние роутера {{ SPQR }} через `spqr-console` во время сетевого обрыва:

   ```sql
   SHOW pools;
   SHOW backend_connections;
   SHOW clients;
   ```

   Пример состояния пулов роутера и метрик `cell-2` / `cell-3` при `NAIVE_MODE=true`: `[будет заполнено после живого прогона]`.

   Без per-cell bulkhead и Circuit Breaker зависающие запросы к `cell-1` быстро занимают все слоты общего пула и блокируют работу `cell-2` и `cell-3`.

### Изоляция ячейки при NAIVE_MODE=false и уведомление в {{ cns-name }} {#exp-blackhole-resilient}

1. **На ВМ приложения** верните устойчивый режим (`NAIVE_MODE=false`, `TCP_USER_TIMEOUT_MS=3000`, `CELL_MAX_CONCURRENCY=8`, `CB_FAILURE_THRESHOLD=5`):

   ```bash
   curl -s -X POST http://127.0.0.1:8080/admin/mode \
     -H "Content-Type: application/json" \
     -d '{"naive_mode": false, "reset_breakers": true}' | jq .
   ```

1. **На ВМ приложения** повторите нагрузку при активном TCP blackhole на `shard1`. Затем проверьте сценарий с остановкой кластера: выполните **на локальной машине** `{{ yc-mdb-pg }} cluster stop spqr-cell-shard1`. Предварительно убедитесь, что у кластера есть резервная копия, иначе [остановка кластера {{ PG }}](../../managed-postgresql/operations/cluster-stop.md#stop-cluster) вернет ошибку.

1. Наблюдайте за поведением системы:

   * Первые 5 запросов к `cell-1` завершаются по таймауту, после чего Circuit Breaker переводит `cell-1` в состояние `OPEN`.
   * Приложение сразу отклоняет последующие запросы к `cell-1` с кодом HTTP `503` и заголовком `X-Cell-State: CIRCUIT_OPEN` (быстрый отказ за единицы миллисекунд) и не занимает пул роутера {{ SPQR }}.
   * Здоровые ячейки `cell-2` и `cell-3` (67% тенантов при трех шардах) остаются доступными со стабильным p95.
   * Приложение публикует событие `CELL_DEGRADED` в {{ cns-name }} → {{ message-queue-name }}.

1. **На локальной машине** восстановите правило группы безопасности `spqr-cell-sg-shard1` командой `terraform -chdir=infra apply`. Если вы останавливали кластер `shard1`, запустите его командой `{{ yc-mdb-pg }} cluster start spqr-cell-shard1`. Через 10 с (`CB_OPEN_DURATION_S`) Circuit Breaker при следующем запросе переведет `cell-1` в состояние `HALF_OPEN`, выполнит пробный запрос, вернет состояние `CLOSED` и отправит событие `CELL_RECOVERED`.

1. **На локальной машине** прочитайте доставленные уведомления из очереди {{ message-queue-name }} (используйте ключ `ymq_provisioner`):

   ```bash
   AWS_ACCESS_KEY_ID="${YMQ_PROVISIONER_ACCESS_KEY}" \
   AWS_SECRET_ACCESS_KEY="${YMQ_PROVISIONER_SECRET_KEY}" \
   python3 scripts/load_and_chaos.py read-ymq \
     --queue-url "${YMQ_QUEUE_URL}"
   ```

| Режим и ячейка | Запросов | HTTP 200 | HTTP 503 | Доступность, % | p50, мс | p95, мс |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `NAIVE_MODE=true` — `cell-1` | `[будет заполнено после живого прогона]` | — | — | — | — | — |
| `NAIVE_MODE=true` — `cell-2` / `cell-3` | `[будет заполнено после живого прогона]` | — | — | — | — | — |
| `NAIVE_MODE=false` — `cell-1` (fail-fast) | `[будет заполнено после живого прогона]` | — | — | — | — | — |
| `NAIVE_MODE=false` — `cell-2` / `cell-3` | `[будет заполнено после живого прогона]` | — | — | — | — | — |

## Эксперимент 5: мультишардовые запросы и подсказки маршрутизации {{ SPQR }} {#exp-scatter-gather}

Пока `shard1` недоступен, выполните **на ВМ приложения** три типа запросов через роутер {{ mspqr-name }}. Используйте файл `sql/scatter_gather_test.sql` (сессионные уведомления включаются командой `SET __spqr__reply_notice TO true;`) или эндпоинт `/admin/scatter-count`:

1. Проверьте защиту по умолчанию (`default_route_behavior = BLOCK`):

   ```bash
   curl -s "http://127.0.0.1:8080/admin/scatter-count?allow_scatter=false" | jq .
   ```

   Роутер {{ mspqr-name }} отклоняет запрос `SELECT count(*) FROM tenant_orders` без условия `WHERE tenant_id = ...` еще до обращения к шардам.

1. Проверьте принудительный scatter-gather (`/* __spqr__scatter_query: true */`):

   ```bash
   curl -s "http://127.0.0.1:8080/admin/scatter-count?allow_scatter=true" | jq .
   ```

   Когда все шарды здоровы, {{ SPQR }} возвращает по одной строке `count(*)` от каждого шарда, а эндпоинт суммирует их на стороне клиента. Если `shard1` недоступен, запрос падает целиком даже при двух живых шардах. Любой нешардированный запрос на основном пути обработки запросов разрушает ячеистую изоляцию.

1. Проверьте адресный запрос на здоровый шард через подсказку маршрутизации (`/* __spqr__execute_on: shard2 */`):

   ```bash
   curl -s "http://127.0.0.1:8080/admin/scatter-count?execute_on=shard2" | jq .
   ```

   Запрос с явным указанием здорового шарда выполняется успешно даже во время отказа `shard1`. Подробнее о ключах и правилах маршрутизации читайте в разделах [ключ шардирования](../../managed-spqr/concepts/sharding-keys.md) и [управление шардами](../../managed-spqr/operations/shards.md#create-shard).

## Особенности и ограничения {#pitfalls}

* **Устаревшие burstable-классы `b1`, `b2`, `b3`.** Не копируйте старые примеры с `b2-medium` или `b3-c1-m4`. В {{ yandex-cloud }} нельзя создать кластеры с долей vCPU ниже 100%; используйте гарантированные классы (`s3-c2-m8`, `c3-c2-m4` и выше). Файл `infra/variables.tf` отклоняет классы `b1`, `b2` и `b3` на этапе `terraform plan`.
* **Опасность `target_session_attrs=any`.** При подключении к {{ mspqr-name }} всегда указывайте `target_session_attrs=read-write`. Значение `any` может направить запись на read-only реплику внутри двуххостового шарда и сломать приложение.
* **Порядок создания `CREATE KEY RANGE` и DDL.** В `spqr-console` всегда создавайте диапазоны ключей сверху вниз (от наибольшей нижней границы к наименьшей), иначе возникнет ошибка пересечения диапазонов в QDB. Выполняйте `sql/schema.sql` строго после `sql/spqr_setup.sql`, иначе {{ SPQR }} отклонит `CREATE TABLE` с ошибкой отсутствующего распределения.
* **Кворум QDB.** Чтобы кластер {{ mspqr-name }} пережил отказ зоны доступности, разверните минимум три хоста `INFRA` в трех зонах (`{{ region-id }}-a`, `{{ region-id }}-b`, `{{ region-id }}-d`). При двух хостах потеря одного нарушает кворум.
* **Остановка кластера {{ mpg-name }} без резервной копии.** Сервис не позволяет остановить кластер, у которого нет резервной копии. Перед `{{ yc-mdb-pg }} cluster stop` убедитесь, что у кластера есть хотя бы одна резервная копия.
* **Защита пула при TCP blackhole.** Настроек роутера недостаточно, если клиент не ограничивает число параллельных запросов и таймауты. При «тихом» сетевом обрыве серверный `statement_timeout` не срабатывает, а {{ SPQR }} не пробрасывает стартовый параметр `options` на шарды. Зависшие запросы быстро занимают все соединения в пуле. Комбинация `default_route_behavior = BLOCK` на роутере, клиентского `tcp_user_timeout` + keepalives, per-cell bulkhead и Circuit Breaker закрывает оба уровня.

## Как удалить созданные ресурсы {#clear-out}

Чтобы прекратить тарификацию стенда, удалите топик {{ cns-name }}, который вы создали вручную (вне {{ TF }}), а затем уничтожьте всю инфраструктуру командой `terraform destroy`. Выполните шаги **на локальной машине**:

1. Удалите топик {{ cns-name }} (подписка {{ message-queue-name }} удалится автоматически):

   ```bash
   AWS_ACCESS_KEY_ID="${YMQ_PROVISIONER_ACCESS_KEY}" \
   AWS_SECRET_ACCESS_KEY="${YMQ_PROVISIONER_SECRET_KEY}" \
   python3 scripts/cleanup_cns.py --topic-arn "${CNS_TOPIC_ARN}"
   ```

1. Удалите все ресурсы {{ TF }} (кластер {{ mspqr-name }}, шарды {{ mpg-name }}, ВМ, сеть, подсети, группы безопасности, очередь {{ message-queue-name }} и сервисные аккаунты) и локальный файл состояния:

   ```bash
   terraform -chdir=infra destroy -auto-approve
   rm -rf "$HOME/.local/state/spqr-cell"
   ```

1. Проверьте, что в каталоге не осталось платных ресурсов:

   ```bash
   {{ yc-mdb-spqr }} cluster list
   {{ yc-mdb-pg }} cluster list
   yc compute instance list
   ```
