#!/bin/sh
# Runs once after "vault operator init" with the root token on standard input.
# It creates the administration role and then revokes the root token, so later
# configuration logs in with a service account token.
set -eu
dir=$(dirname "$0")

VAULT_TOKEN=$(cat)
export VAULT_TOKEN

vault auth enable kubernetes >/dev/null
vault write auth/kubernetes/config kubernetes_host=https://kubernetes.default.svc >/dev/null
vault policy write vault-admin "$dir/vault-admin.hcl" >/dev/null
vault write auth/kubernetes/role/vault-admin \
  bound_service_account_names=vault-admin \
  bound_service_account_namespaces=vault \
  audience=vault \
  token_policies=vault-admin \
  token_ttl=10m >/dev/null
vault token revoke -self >/dev/null
