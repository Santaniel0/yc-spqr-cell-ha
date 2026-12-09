variable "cloud_id" {
  description = "Yandex Cloud ID."
  type        = string
}

variable "folder_id" {
  description = "Yandex Cloud folder ID where the SPQR cell lab will be deployed."
  type        = string
}

variable "prefix" {
  description = "Resource name prefix."
  type        = string
  default     = "spqr-cell"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,20}$", var.prefix))
    error_message = "prefix must start with a lowercase letter and contain 2-21 lowercase letters, digits, or hyphens."
  }
}

variable "shard_count" {
  description = "Number of PostgreSQL shards (cells). Supported values: 2 or 3."
  type        = number
  default     = 3

  validation {
    condition     = contains([2, 3], var.shard_count)
    error_message = "shard_count must be 2 or 3."
  }
}

variable "enable_all_shards_ha" {
  description = "When false (lab default), shard1 runs 2 Multi-AZ hosts (ru-central1-a/b) and shard2/shard3 run 1 host each. Set true for 2-host Multi-AZ HA on every shard."
  type        = bool
  default     = false
}

variable "spqr_preset_id" {
  description = "Host class for Managed SPQR INFRA hosts (for example, s3-c2-m8 or c3-c2-m4). Burstable b1/b2/b3 classes are deprecated and forbidden."
  type        = string
  default     = "s3-c2-m8"

  validation {
    condition     = !can(regex("^b[123](-|\\.)", var.spqr_preset_id))
    error_message = "Burstable host classes (b1/b2/b3) are no longer available in Yandex Cloud. Use guaranteed classes such as s3-c2-m8 or c3-c2-m4."
  }
}

variable "pg_preset_id" {
  description = "Host class for Managed PostgreSQL shard hosts (for example, s3-c2-m8 or c3-c2-m4). Burstable b1/b2/b3 classes are deprecated and forbidden."
  type        = string
  default     = "s3-c2-m8"

  validation {
    condition     = !can(regex("^b[123](-|\\.)", var.pg_preset_id))
    error_message = "Burstable host classes (b1/b2/b3) are no longer available in Yandex Cloud. Use guaranteed classes such as s3-c2-m8 or c3-c2-m4."
  }
}

variable "pg_version" {
  description = "Managed PostgreSQL major version for shards."
  type        = string
  default     = "16"
}

variable "spqr_disk_size_gb" {
  description = "Disk size in GB for Managed SPQR INFRA hosts (network-ssd)."
  type        = number
  default     = 20

  validation {
    condition     = var.spqr_disk_size_gb >= 10 && var.spqr_disk_size_gb <= 512
    error_message = "spqr_disk_size_gb must be between 10 and 512 GB."
  }
}

variable "pg_disk_size_gb" {
  description = "Disk size in GB for Managed PostgreSQL shard hosts (network-ssd)."
  type        = number
  default     = 20

  validation {
    condition     = var.pg_disk_size_gb >= 10 && var.pg_disk_size_gb <= 4096
    error_message = "pg_disk_size_gb must be between 10 and 4096 GB."
  }
}

variable "db_name" {
  description = "Application database name created on every shard and in the SPQR cluster."
  type        = string
  default     = "appdb"
}

variable "db_user" {
  description = "Application database user created on every shard and in the SPQR cluster."
  type        = string
  default     = "appuser"
}

variable "spqr_admin_user" {
  description = "Dedicated Managed SPQR console admin user (must not use reserved names or the forbidden 'spqr' prefix)."
  type        = string
  default     = "console_ops"

  validation {
    condition     = !contains(["admin", "repl", "monitor", "postgres", "mdb_admin", "mdb_monitor", "mdb_replication"], lower(var.spqr_admin_user)) && !startswith(lower(var.spqr_admin_user), "spqr")
    error_message = "spqr_admin_user must not use a reserved Managed SPQR username or start with the forbidden 'spqr' prefix."
  }
}

variable "ssh_public_key" {
  description = "SSH public key for the ubuntu user on the application VM."
  type        = string
}

variable "ssh_allowed_cidr" {
  description = "CIDR block allowed to access SSH (22) on the application VM. Restrict to your operator IP (<IP>/32); 0.0.0.0/0 is forbidden."
  type        = string

  validation {
    condition     = can(cidrnetmask(var.ssh_allowed_cidr)) && var.ssh_allowed_cidr != "0.0.0.0/0"
    error_message = "ssh_allowed_cidr must be a valid IPv4 CIDR block restricted to operator access (e.g. 203.0.113.10/32) and must not be 0.0.0.0/0."
  }
}

variable "app_vm_zone" {
  description = "Availability zone for the Compute Cloud application VM (ru-central1-a or ru-central1-d)."
  type        = string
  default     = "ru-central1-a"

  validation {
    condition     = contains(["ru-central1-a", "ru-central1-d"], var.app_vm_zone)
    error_message = "app_vm_zone must be ru-central1-a or ru-central1-d."
  }
}

variable "app_vm_cores" {
  description = "Number of vCPUs for the Compute Cloud application VM (standard-v3)."
  type        = number
  default     = 2
}

variable "app_vm_memory" {
  description = "RAM in GB for the Compute Cloud application VM."
  type        = number
  default     = 4
}

variable "vm_disk_type" {
  description = "Boot disk type for the Compute Cloud application VM (network-hdd fits tight SSD quotas; network-ssd is optional)."
  type        = string
  default     = "network-hdd"

  validation {
    condition     = contains(["network-hdd", "network-ssd"], var.vm_disk_type)
    error_message = "vm_disk_type must be network-hdd or network-ssd."
  }
}

variable "vm_disk_size_gb" {
  description = "Boot disk size in GB for the Compute Cloud application VM."
  type        = number
  default     = 20

  validation {
    condition     = var.vm_disk_size_gb >= 10 && var.vm_disk_size_gb <= 200
    error_message = "vm_disk_size_gb must be between 10 and 200 GB."
  }
}

variable "enable_cns_ymq" {
  description = "Create a Yandex Message Queue and least-privilege service accounts for Yandex Cloud Notification Service (CNS) CELL_DEGRADED / CELL_RECOVERED alerts."
  type        = bool
  default     = true
}

variable "labels" {
  description = "Common labels applied to all supported resources."
  type        = map(string)
  default = {
    project = "spqr-cell-architecture"
    managed = "terraform"
  }
}
