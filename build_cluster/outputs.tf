output host_ips {
  value = harvester_virtualmachine.host[*].network_interface[0].ip_address
}

output host_ids {
  value = harvester_virtualmachine.host.*.id
}

output worker_01_ip {
  value = harvester_virtualmachine.worker_01.network_interface[0].ip_address
}

output worker_01_id {
  value = harvester_virtualmachine.worker_01.id
}

output worker_ips {
  description = "IPs for workers 02-04"
  value       = harvester_virtualmachine.worker[*].network_interface[0].ip_address
}

output worker_ids {
  description = "IDs for workers 02-04"
  value       = harvester_virtualmachine.worker.*.id
}
