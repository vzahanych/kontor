path "sys/mounts" {
  capabilities = ["read"]
}

path "sys/mounts/*" {
  capabilities = ["create", "read", "update", "sudo"]
}

path "sys/policies/acl/*" {
  capabilities = ["create", "read", "update", "list"]
}

path "auth/kubernetes/*" {
  capabilities = ["create", "read", "update", "list"]
}

path "pki-root/*" {
  capabilities = ["create", "read", "update", "list"]
}

path "pki/*" {
  capabilities = ["create", "read", "update", "list"]
}

path "transit/*" {
  capabilities = ["create", "read", "update", "list"]
}
