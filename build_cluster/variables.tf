variable img_display_name {
  type = string
  default = "AlmaLinux-9-GenericCloud-9.6-20250522"
}

# your rancher username (e.g. ucbcdwb)
variable username {
  type = string
  default = "ucab320"
}

variable namespace_ending {
  type = string
  default = "-comp0235-ns"
}

# The name of your ssh key uploaded to rancher 
variable keyname {
  type = string
  default = "comp0235"
}

variable host {
  type    = number
  default = 1
}

# worker count is for workers 02-04 only (worker-01 is a separate resource)
variable worker {
  type    = number
  default = 3
}
