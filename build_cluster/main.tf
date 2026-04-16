# Interpret namespace and network name based on user name
locals {
  namespace = "${var.username}${var.namespace_ending}"
  network_name = "${var.username}${var.namespace_ending}/ds4eng"
}

data "harvester_image" "img" {
  display_name = var.img_display_name
  namespace    = "harvester-public"
}

data "harvester_ssh_key" "mysshkey" {
  name      = var.keyname
  namespace = local.namespace
}

resource "random_id" "secret" {
  byte_length = 5
}

resource "harvester_cloudinit_secret" "cloud-config" {
  name      = "cloud-config-${random_id.secret.hex}"
  namespace = local.namespace

  user_data = templatefile("cloud-init.tmpl.yml", {
      public_key_openssh = data.harvester_ssh_key.mysshkey.public_key
    })
}

# ── Host / CNC node ──────────────────────────────────────────────
# 2 cores, 8 GB RAM, 35 GB disk
# Runs: Spark Master, PostgreSQL, Prometheus, Grafana, cwltool, Web UI
resource "harvester_virtualmachine" "host" {

  count = var.host

  name                 = "${var.username}-host-${random_id.secret.hex}"
  namespace            = local.namespace
  restart_after_update = true

  description = "CNC / Host node"

  cpu    = 2
  memory = "8Gi"

  efi         = true
  secure_boot = true

  run_strategy    = "RerunOnFailure"
  hostname        = "${var.username}-host-${random_id.secret.hex}"
  reserved_memory = "100Mi"
  machine_type    = "q35"

  network_interface {
    name           = "nic-1"
    wait_for_lease = true
    type           = "bridge"
    network_name   = local.network_name
  }

  disk {
    name       = "rootdisk"
    type       = "disk"
    size       = "35Gi"
    bus        = "virtio"
    boot_order = 1

    image       = data.harvester_image.img.id
    auto_delete = true
  }

  cloudinit {
    user_data_secret_name = harvester_cloudinit_secret.cloud-config.name
  }

  timeouts {
    create = "20m"
    update = "20m"
    delete = "20m"
  }
}

# ── Worker-01 (dataset staging node) ────────────────────────────
# 5 cores, 33 GB RAM, 165 GB disk
# Extra disk: downloads + extracts the full dataset zip before
# deleting the zip and rsyncing the extracted data to workers 02-04.
resource "harvester_virtualmachine" "worker_01" {

  name                 = "${var.username}-worker-01-${random_id.secret.hex}"
  namespace            = local.namespace
  restart_after_update = true

  description = "Worker 01 – dataset staging"

  cpu    = 5
  memory = "33Gi"

  efi         = true
  secure_boot = true

  run_strategy    = "RerunOnFailure"
  hostname        = "${var.username}-worker-01-${random_id.secret.hex}"
  reserved_memory = "100Mi"
  machine_type    = "q35"

  network_interface {
    name           = "nic-1"
    wait_for_lease = true
    type           = "bridge"
    network_name   = local.network_name
  }

  disk {
    name       = "rootdisk"
    type       = "disk"
    size       = "165Gi"
    bus        = "virtio"
    boot_order = 1

    image       = data.harvester_image.img.id
    auto_delete = true
  }

  cloudinit {
    user_data_secret_name = harvester_cloudinit_secret.cloud-config.name
  }

  timeouts {
    create = "20m"
    update = "20m"
    delete = "20m"
  }
}

# ── Workers 02-04 (compute nodes) ──────────────────────────────
# 5 cores each, 33 GB RAM, 100 GB disk
# Receive the extracted dataset via rsync from worker-01.
resource "harvester_virtualmachine" "worker" {

  count = 3

  name                 = "${var.username}-worker-${format("%02d", count.index + 2)}-${random_id.secret.hex}"
  namespace            = local.namespace
  restart_after_update = true

  description = "Worker ${format("%02d", count.index + 2)} – compute"

  cpu    = 5
  memory = "33Gi"

  efi         = true
  secure_boot = true

  run_strategy    = "RerunOnFailure"
  hostname        = "${var.username}-worker-${format("%02d", count.index + 2)}-${random_id.secret.hex}"
  reserved_memory = "100Mi"
  machine_type    = "q35"

  network_interface {
    name           = "nic-1"
    wait_for_lease = true
    type           = "bridge"
    network_name   = local.network_name
  }

  disk {
    name       = "rootdisk"
    type       = "disk"
    size       = "100Gi"
    bus        = "virtio"
    boot_order = 1

    image       = data.harvester_image.img.id
    auto_delete = true
  }

  cloudinit {
    user_data_secret_name = harvester_cloudinit_secret.cloud-config.name
  }

  timeouts {
    create = "20m"
    update = "20m"
    delete = "20m"
  }
}
