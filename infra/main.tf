locals {
  zones = {
    a = { zone = "ru-central1-a", cidr = "10.20.1.0/24" }
    b = { zone = "ru-central1-b", cidr = "10.20.2.0/24" }
    d = { zone = "ru-central1-d", cidr = "10.20.3.0/24" }
  }

  app_vm_az_key = {
    "ru-central1-a" = "a"
    "ru-central1-d" = "d"
  }[var.app_vm_zone]

  # Two-tier HA layout:
  # - shard1 ALWAYS has 2 hosts in ru-central1-a and ru-central1-b (intra-shard HA failover demo)
  # - shard2 and shard3 have 1 host in lab mode, or 2 hosts across AZs when enable_all_shards_ha = true
  all_shards = {
    shard1 = {
      primary_az   = "a"
      secondary_az = "b"
      ha           = true
      key_from     = 1
      key_to       = 1000
    }
    shard2 = {
      primary_az   = "b"
      secondary_az = "d"
      ha           = var.enable_all_shards_ha
      key_from     = 1001
      key_to       = 2000
    }
    shard3 = {
      primary_az   = "d"
      secondary_az = "a"
      ha           = var.enable_all_shards_ha
      key_from     = 2001
      key_to       = 3000
    }
  }

  active_shards = var.shard_count == 3 ? local.all_shards : {
    shard1 = local.all_shards.shard1
    shard2 = local.all_shards.shard2
  }

  spqr_infra_fqdns = [
    yandex_mdb_sharded_postgresql_cluster.spqr.hosts["infra_a"].fqdn,
    yandex_mdb_sharded_postgresql_cluster.spqr.hosts["infra_b"].fqdn,
    yandex_mdb_sharded_postgresql_cluster.spqr.hosts["infra_d"].fqdn,
  ]
}

# -----------------------------------------------------------------------------
# Network & Multi-AZ Subnets (ru-central1-a, ru-central1-b, ru-central1-d)
# -----------------------------------------------------------------------------
resource "yandex_vpc_network" "main" {
  name        = "${var.prefix}-net"
  description = "VPC network for fault-tolerant Managed SPQR cell architecture"
  labels      = var.labels
}

resource "yandex_vpc_subnet" "az" {
  for_each = local.zones

  name           = "${var.prefix}-subnet-${each.key}"
  zone           = each.value.zone
  network_id     = yandex_vpc_network.main.id
  v4_cidr_blocks = [each.value.cidr]
  labels         = var.labels
}

# -----------------------------------------------------------------------------
# Fault-Domain Security Groups: sg-app, sg-spqr, sg-shard-1..N
# -----------------------------------------------------------------------------
resource "yandex_vpc_security_group" "app" {
  name        = "${var.prefix}-sg-app"
  description = "Application VM security group (SSH only; FastAPI binds to 127.0.0.1:8080)"
  network_id  = yandex_vpc_network.main.id
  labels      = var.labels

  ingress {
    protocol       = "TCP"
    description    = "SSH access from operator CIDR"
    port           = 22
    v4_cidr_blocks = [var.ssh_allowed_cidr]
  }

  egress {
    protocol       = "ANY"
    description    = "Allow outbound traffic to SPQR, shards, CNS/YMQ, and package mirrors"
    from_port      = 0
    to_port        = 65535
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "yandex_vpc_security_group" "spqr" {
  name        = "${var.prefix}-sg-spqr"
  description = "Managed SPQR INFRA router/coordinator quorum security group"
  network_id  = yandex_vpc_network.main.id
  labels      = var.labels

  ingress {
    protocol          = "TCP"
    description       = "PostgreSQL wire protocol from application VM to SPQR INFRA hosts"
    port              = 6432
    security_group_id = yandex_vpc_security_group.app.id
  }

  ingress {
    protocol          = "ANY"
    description       = "Intra-cluster QDB (etcd Raft) and coordinator-router sync between INFRA hosts"
    from_port         = 0
    to_port           = 65535
    predefined_target = "self_security_group"
  }

  egress {
    protocol          = "ANY"
    description       = "Intra-cluster QDB (etcd Raft) and coordinator-router sync"
    from_port         = 0
    to_port           = 65535
    predefined_target = "self_security_group"
  }

  egress {
    protocol       = "ANY"
    description    = "Outbound access to PostgreSQL shards and Yandex Cloud Managed DB service plane"
    from_port      = 0
    to_port        = 65535
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "yandex_vpc_security_group" "shard" {
  for_each = local.active_shards

  name        = "${var.prefix}-sg-${each.key}"
  description = "Isolated per-shard security group for ${each.key}"
  network_id  = yandex_vpc_network.main.id
  labels      = merge(var.labels, { shard = each.key })

  ingress {
    protocol          = "TCP"
    description       = "SPQR router traffic to ${each.key} (remove this rule to simulate TCP blackhole)"
    port              = 6432
    security_group_id = yandex_vpc_security_group.spqr.id
  }

  ingress {
    protocol          = "TCP"
    description       = "Direct read-only verification from app VM to ${each.key}"
    port              = 6432
    security_group_id = yandex_vpc_security_group.app.id
  }

  ingress {
    protocol          = "ANY"
    description       = "Intra-shard PostgreSQL replication and HA health checks"
    from_port         = 0
    to_port           = 65535
    predefined_target = "self_security_group"
  }

  egress {
    protocol       = "ANY"
    description    = "Outbound replication and Managed PostgreSQL service traffic"
    from_port      = 0
    to_port        = 65535
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}

# -----------------------------------------------------------------------------
# Credentials
# -----------------------------------------------------------------------------
resource "random_password" "db_password" {
  length           = 24
  special          = true
  override_special = "_-"
}

resource "random_password" "spqr_admin_password" {
  length           = 24
  special          = true
  override_special = "_-"
}

# -----------------------------------------------------------------------------
# Data Plane: Managed Service for PostgreSQL Shards (s3-c2-m8, no b1/b2/b3)
# -----------------------------------------------------------------------------
resource "yandex_mdb_postgresql_cluster" "shards" {
  for_each = local.active_shards

  name                = "${var.prefix}-${each.key}"
  description         = "PostgreSQL data shard ${each.key} (tenants ${each.value.key_from}..${each.value.key_to})"
  environment         = "PRODUCTION"
  network_id          = yandex_vpc_network.main.id
  security_group_ids  = [yandex_vpc_security_group.shard[each.key].id]
  deletion_protection = false
  labels              = merge(var.labels, { shard = each.key })

  config {
    version = var.pg_version

    resources {
      resource_preset_id = var.pg_preset_id
      disk_type_id       = "network-ssd"
      disk_size          = var.pg_disk_size_gb
    }

    # Aligned with 3 SPQR INFRA hosts * connection_limit(50) = 150 <= shard_user.conn_limit(160) < max_connections(250)
    postgresql_config = {
      max_connections = 250
    }
  }

  host {
    name             = "${each.key}-primary"
    zone             = local.zones[each.value.primary_az].zone
    subnet_id        = yandex_vpc_subnet.az[each.value.primary_az].id
    assign_public_ip = false
  }

  dynamic "host" {
    for_each = each.value.ha ? [1] : []
    content {
      name             = "${each.key}-standby"
      zone             = local.zones[each.value.secondary_az].zone
      subnet_id        = yandex_vpc_subnet.az[each.value.secondary_az].id
      assign_public_ip = false
    }
  }
}

resource "yandex_mdb_postgresql_user" "shard_user" {
  for_each = local.active_shards

  cluster_id = yandex_mdb_postgresql_cluster.shards[each.key].id
  name       = var.db_user
  password   = random_password.db_password.result
  conn_limit = 160
}

resource "yandex_mdb_postgresql_database" "shard_db" {
  for_each = local.active_shards

  cluster_id = yandex_mdb_postgresql_cluster.shards[each.key].id
  name       = var.db_name
  owner      = yandex_mdb_postgresql_user.shard_user[each.key].name
}

# -----------------------------------------------------------------------------
# Control & Routing Plane: Managed Service for SPQR (3 INFRA hosts across 3 AZ)
# -----------------------------------------------------------------------------
resource "yandex_mdb_sharded_postgresql_cluster" "spqr" {
  name                = "${var.prefix}-spqr"
  description         = "Managed SPQR cluster with 3 INFRA hosts across 3 AZs for QDB Raft quorum"
  environment         = "PRODUCTION"
  network_id          = yandex_vpc_network.main.id
  security_group_ids  = [yandex_vpc_security_group.spqr.id]
  deletion_protection = false
  labels              = var.labels

  config = {
    sharded_postgresql_config = {
      infra = {
        resources = {
          resource_preset_id = var.spqr_preset_id
          disk_size          = var.spqr_disk_size_gb
          disk_type_id       = "network-ssd"
        }
        # NOTE: default_route_behavior ("BLOCK") and default_target_session_attrs ("READ_WRITE")
        # are already server-side defaults in Managed SPQR. Passing them explicitly in `router`
        # triggers a protobuf-enum filler bug in terraform-provider-yandex v0.228.0.
        router = {
          prefer_same_availability_zone = "true"
        }
      }
    }
  }

  hosts = {
    infra_a = {
      type             = "INFRA"
      zone             = local.zones.a.zone
      subnet_id        = yandex_vpc_subnet.az["a"].id
      assign_public_ip = false
    }
    infra_b = {
      type             = "INFRA"
      zone             = local.zones.b.zone
      subnet_id        = yandex_vpc_subnet.az["b"].id
      assign_public_ip = false
    }
    infra_d = {
      type             = "INFRA"
      zone             = local.zones.d.zone
      subnet_id        = yandex_vpc_subnet.az["d"].id
      assign_public_ip = false
    }
  }
}

resource "yandex_mdb_sharded_postgresql_database" "appdb" {
  cluster_id = yandex_mdb_sharded_postgresql_cluster.spqr.id
  name       = var.db_name
}

resource "yandex_mdb_sharded_postgresql_user" "appuser" {
  cluster_id = yandex_mdb_sharded_postgresql_cluster.spqr.id
  name       = var.db_user
  password   = random_password.db_password.result
  grants     = ["reader", "writer"]

  permissions {
    database = yandex_mdb_sharded_postgresql_database.appdb.name
  }

  settings = {
    connection_limit   = "50"
    connection_retries = "3"
  }
}

# Dedicated non-reserved admin user with "admin" grant for TLS-authenticated spqr-console access
# (replaces deprecated common.console_password).
resource "yandex_mdb_sharded_postgresql_user" "spqr_admin" {
  cluster_id = yandex_mdb_sharded_postgresql_cluster.spqr.id
  name       = var.spqr_admin_user
  password   = random_password.spqr_admin_password.result
  grants     = ["admin"]

  permissions {
    database = yandex_mdb_sharded_postgresql_database.appdb.name
  }
}

resource "yandex_mdb_sharded_postgresql_shard" "shards" {
  for_each = local.active_shards

  cluster_id = yandex_mdb_sharded_postgresql_cluster.spqr.id
  name       = each.key
  shard_spec = {
    mdb_postgresql = yandex_mdb_postgresql_cluster.shards[each.key].id
  }

  depends_on = [
    yandex_mdb_postgresql_database.shard_db,
    yandex_mdb_sharded_postgresql_user.appuser,
  ]
}

# -----------------------------------------------------------------------------
# Optional Cell Alerting Contour: Yandex Cloud Notification Service -> YMQ
# Least-privilege 3-SA split:
#   1. cns_publisher   -> notifications.publisher (runtime key on app VM)
#   2. cns_to_ymq      -> ymq.writer (passed as SQSServiceAccountId in CNS)
#   3. ymq_provisioner -> ymq.admin + notifications.admin + resource-scoped
#                         iam.serviceAccounts.user on cns_to_ymq (operator/TF only)
# -----------------------------------------------------------------------------
resource "yandex_iam_service_account" "cns_publisher" {
  count = var.enable_cns_ymq ? 1 : 0

  name        = "${var.prefix}-cns-publisher"
  description = "Runtime service account publishing CELL_DEGRADED / CELL_RECOVERED events to CNS"
}

resource "yandex_resourcemanager_folder_iam_member" "cns_publisher_role" {
  count = var.enable_cns_ymq ? 1 : 0

  folder_id = var.folder_id
  role      = "notifications.publisher"
  member    = "serviceAccount:${yandex_iam_service_account.cns_publisher[0].id}"
}

resource "yandex_iam_service_account_static_access_key" "cns_publisher_key" {
  count = var.enable_cns_ymq ? 1 : 0

  service_account_id = yandex_iam_service_account.cns_publisher[0].id
  description        = "Runtime static access key for publishing events to CNS"

  depends_on = [yandex_resourcemanager_folder_iam_member.cns_publisher_role]
}

resource "yandex_iam_service_account" "cns_to_ymq" {
  count = var.enable_cns_ymq ? 1 : 0

  name        = "${var.prefix}-cns-to-ymq"
  description = "Service account bound to CNS topic via SQSServiceAccountId to write into YMQ"
}

resource "yandex_resourcemanager_folder_iam_member" "cns_to_ymq_writer" {
  count = var.enable_cns_ymq ? 1 : 0

  folder_id = var.folder_id
  role      = "ymq.writer"
  member    = "serviceAccount:${yandex_iam_service_account.cns_to_ymq[0].id}"
}

resource "yandex_iam_service_account" "ymq_provisioner" {
  count = var.enable_cns_ymq ? 1 : 0

  name        = "${var.prefix}-ymq-provisioner"
  description = "Operator/Terraform service account managing YMQ queue and CNS topic lifecycle"
}

resource "yandex_resourcemanager_folder_iam_member" "ymq_provisioner_roles" {
  for_each = var.enable_cns_ymq ? toset([
    "ymq.admin",
    "notifications.admin",
  ]) : toset([])

  folder_id = var.folder_id
  role      = each.value
  member    = "serviceAccount:${yandex_iam_service_account.ymq_provisioner[0].id}"
}

resource "yandex_iam_service_account_iam_member" "provisioner_sa_user" {
  count = var.enable_cns_ymq ? 1 : 0

  service_account_id = yandex_iam_service_account.cns_to_ymq[0].id
  role               = "iam.serviceAccounts.user"
  member             = "serviceAccount:${yandex_iam_service_account.ymq_provisioner[0].id}"
}

resource "yandex_iam_service_account_static_access_key" "ymq_provisioner_key" {
  count = var.enable_cns_ymq ? 1 : 0

  service_account_id = yandex_iam_service_account.ymq_provisioner[0].id
  description        = "Operator/Terraform static access key for YMQ and CNS topic provisioning"

  depends_on = [
    yandex_resourcemanager_folder_iam_member.ymq_provisioner_roles,
    yandex_iam_service_account_iam_member.provisioner_sa_user,
  ]
}

resource "yandex_message_queue" "cell_alerts" {
  count = var.enable_cns_ymq ? 1 : 0

  name                       = "${var.prefix}-cell-alerts"
  visibility_timeout_seconds = 60
  message_retention_seconds  = 86400
  receive_wait_time_seconds  = 5
  access_key                 = yandex_iam_service_account_static_access_key.ymq_provisioner_key[0].access_key
  secret_key                 = yandex_iam_service_account_static_access_key.ymq_provisioner_key[0].secret_key

  depends_on = [
    yandex_resourcemanager_folder_iam_member.ymq_provisioner_roles,
    yandex_resourcemanager_folder_iam_member.cns_to_ymq_writer,
    yandex_iam_service_account_iam_member.provisioner_sa_user,
  ]
}

# -----------------------------------------------------------------------------
# Application Plane: Compute Cloud VM (Python 3.12 + FastAPI + psycopg v3)
# -----------------------------------------------------------------------------
data "yandex_compute_image" "ubuntu" {
  family = "ubuntu-2404-lts-oslogin"
}

resource "yandex_compute_instance" "app" {
  name        = "${var.prefix}-app-vm"
  description = "Application VM hosting FastAPI SPQR cell client and load/chaos runner"
  platform_id = "standard-v3"
  zone        = var.app_vm_zone
  labels      = var.labels

  resources {
    cores  = var.app_vm_cores
    memory = var.app_vm_memory
  }

  boot_disk {
    initialize_params {
      image_id = data.yandex_compute_image.ubuntu.id
      type     = var.vm_disk_type
      size     = var.vm_disk_size_gb
    }
  }

  network_interface {
    subnet_id          = yandex_vpc_subnet.az[local.app_vm_az_key].id
    nat                = true
    security_group_ids = [yandex_vpc_security_group.app.id]
  }

  metadata = {
    user-data = templatefile("${path.module}/cloud-init.yaml", {
      ssh_public_key = var.ssh_public_key
      spqr_hosts     = join(",", local.spqr_infra_fqdns)
      db_name        = var.db_name
      db_user        = var.db_user
      shard_count    = var.shard_count
      ymq_queue_url  = var.enable_cns_ymq ? yandex_message_queue.cell_alerts[0].id : ""
      cns_sa_id      = var.enable_cns_ymq ? yandex_iam_service_account.cns_to_ymq[0].id : ""
    })
  }

  depends_on = [yandex_mdb_sharded_postgresql_shard.shards]
}
