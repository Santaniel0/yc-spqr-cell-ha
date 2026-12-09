output "vpc_network_id" {
  description = "VPC network ID."
  value       = yandex_vpc_network.main.id
}

output "spqr_cluster_id" {
  description = "Managed SPQR cluster ID."
  value       = yandex_mdb_sharded_postgresql_cluster.spqr.id
}

output "spqr_cluster_name" {
  description = "Managed SPQR cluster name."
  value       = yandex_mdb_sharded_postgresql_cluster.spqr.name
}

output "spqr_infra_fqdns" {
  description = "FQDNs of all 3 SPQR INFRA hosts across ru-central1-a, d, e."
  value       = local.spqr_infra_fqdns
}

output "spqr_multihost_dsn_template" {
  description = "Multi-host libpq DSN template (strictly using target_session_attrs=read-write and TCP timeouts)."
  value       = "host=${join(",", local.spqr_infra_fqdns)} port=6432 dbname=${var.db_name} user=${var.db_user} sslmode=verify-full sslrootcert=/home/ubuntu/.postgresql/root.crt target_session_attrs=read-write load_balance_hosts=random connect_timeout=2 tcp_user_timeout=3000 keepalives=1 keepalives_idle=5 keepalives_interval=2 keepalives_count=2"
}

output "pg_shards" {
  description = "Managed PostgreSQL shard cluster IDs, names, and host FQDNs."
  value = {
    for k, c in yandex_mdb_postgresql_cluster.shards : k => {
      id    = c.id
      name  = c.name
      hosts = [for h in c.host : { fqdn = h.fqdn, zone = h.zone }]
    }
  }
}

output "shard_security_group_ids" {
  description = "Per-shard Security Group IDs (used for TCP blackhole isolation experiments)."
  value       = { for k, sg in yandex_vpc_security_group.shard : k => sg.id }
}

output "spqr_security_group_id" {
  description = "Security Group ID of the Managed SPQR cluster."
  value       = yandex_vpc_security_group.spqr.id
}

output "app_vm_public_ip" {
  description = "Public IPv4 address of the Compute Cloud application VM."
  value       = yandex_compute_instance.app.network_interface[0].nat_ip_address
}

output "app_vm_internal_ip" {
  description = "Internal IPv4 address of the Compute Cloud application VM."
  value       = yandex_compute_instance.app.network_interface[0].ip_address
}

output "db_password" {
  description = "Generated password for application user on SPQR and PostgreSQL shards."
  value       = random_password.db_password.result
  sensitive   = true
}

output "spqr_admin_user" {
  description = "Dedicated admin username for TLS-authenticated spqr-console access."
  value       = var.spqr_admin_user
}

output "spqr_admin_password" {
  description = "Generated password for the dedicated spqr-console admin user."
  value       = random_password.spqr_admin_password.result
  sensitive   = true
}

output "ymq_queue_url" {
  description = "Yandex Message Queue URL for CELL_DEGRADED / CELL_RECOVERED alerts."
  value       = var.enable_cns_ymq ? yandex_message_queue.cell_alerts[0].id : null
}

output "ymq_queue_arn" {
  description = "Yandex Message Queue ARN."
  value       = var.enable_cns_ymq ? yandex_message_queue.cell_alerts[0].arn : null
}

output "cns_service_account_id" {
  description = "Service account ID (ymq.writer) passed as SQSServiceAccountId when creating the CNS topic."
  value       = var.enable_cns_ymq ? yandex_iam_service_account.cns_to_ymq[0].id : null
}

output "cns_publisher_access_key" {
  description = "Least-privilege static access key ID (notifications.publisher) for the application VM."
  value       = var.enable_cns_ymq ? yandex_iam_service_account_static_access_key.cns_publisher_key[0].access_key : null
  sensitive   = true
}

output "cns_publisher_secret_key" {
  description = "Least-privilege static secret key (notifications.publisher) for the application VM."
  value       = var.enable_cns_ymq ? yandex_iam_service_account_static_access_key.cns_publisher_key[0].secret_key : null
  sensitive   = true
}

output "ymq_provisioner_access_key" {
  description = "Operator static access key ID (notifications.admin + ymq.admin) for setup_cns.py, cleanup_cns.py, and read-ymq."
  value       = var.enable_cns_ymq ? yandex_iam_service_account_static_access_key.ymq_provisioner_key[0].access_key : null
  sensitive   = true
}

output "ymq_provisioner_secret_key" {
  description = "Operator static secret key (notifications.admin + ymq.admin) for setup_cns.py, cleanup_cns.py, and read-ymq."
  value       = var.enable_cns_ymq ? yandex_iam_service_account_static_access_key.ymq_provisioner_key[0].secret_key : null
  sensitive   = true
}
