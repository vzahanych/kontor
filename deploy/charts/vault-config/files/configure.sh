#!/bin/sh
# Configures the secrets engines, the certificate hierarchy, the roles and the
# policies. It expects a token of the service account vault-admin on standard
# input and can be run again after a change. The files poolers, year-keys and
# identities beside it name what the services of the project need, one entry
# on each line.
set -eu
dir=$(dirname "$0")

VAULT_TOKEN=$(vault write -field=token auth/kubernetes/login role=vault-admin jwt=-)
export VAULT_TOKEN

mounted() {
  vault read "sys/mounts/$1" >/dev/null 2>&1
}

mounted pki-root || vault secrets enable -path=pki-root -max-lease-ttl=87600h pki >/dev/null
mounted pki || vault secrets enable -path=pki -max-lease-ttl=43800h pki >/dev/null
mounted transit || vault secrets enable transit >/dev/null

if ! vault list pki-root/issuers >/dev/null 2>&1; then
  vault write pki-root/root/generate/internal \
    common_name="Kontor Root CA" key_type=ec key_bits=384 ttl=87600h >/dev/null
fi

# The issuing CA is imported together with the root certificate, so every
# certificate is returned with its full chain.
if ! vault list pki/issuers >/dev/null 2>&1; then
  csr=$(vault write -field=csr pki/intermediate/generate/internal \
    common_name="Kontor Issuing CA" key_type=ec key_bits=384)
  issuing=$(vault write -field=certificate pki-root/root/sign-intermediate csr="$csr" ttl=43800h)
  root=$(vault read -field=certificate pki-root/cert/ca)
  vault write pki/intermediate/set-signed certificate="$issuing
$root" >/dev/null
fi

vault write pki/roles/platform-server \
  allowed_domains=vault.svc,vault.svc.cluster.local,vault-internal,kontor-platform.svc,kontor-platform.svc.cluster.local \
  allow_subdomains=true allow_bare_domains=false allow_localhost=false allow_ip_sans=false \
  server_flag=true client_flag=false \
  key_type=ec key_bits=384 max_ttl=2160h >/dev/null

poolers=$(sed 's/^/,/' "$dir/poolers" | tr -d '\n')
vault write pki/roles/platform-client \
  allowed_domains="streaming_replica,apicurio-registry,keycloak-pgbouncer,otel-collector,prometheus,otel-agent$poolers" \
  allow_bare_domains=true allow_subdomains=false allow_localhost=false allow_ip_sans=false \
  enforce_hostnames=false \
  server_flag=false client_flag=true \
  key_type=ec key_bits=384 max_ttl=2160h >/dev/null

vault policy write cert-manager "$dir/cert-manager.hcl" >/dev/null
vault write auth/kubernetes/role/cert-manager \
  bound_service_account_names=vault-issuer \
  bound_service_account_namespaces=cert-manager \
  audience=vault \
  token_policies=cert-manager \
  token_ttl=10m >/dev/null

# A year key encrypts the data keys of one service, data class, tenant and
# calendar year. A key that exists is not changed.
first=$(date -u +%Y)
for key in $(cat "$dir/year-keys"); do
  for year in "$first" $((first + 1)) $((first + 2)) $((first + 3)); do
    vault write "transit/keys/$key.$year" type=aes256-gcm96 >/dev/null
  done
done

# An identity is one certificate name that a service account in the namespace
# kontor may request for itself. The further arguments are the paths of the
# transit engine that it may call.
identity() {
  name=$1
  shift
  vault write "pki/roles/$name" \
    allowed_domains="$name" \
    allow_bare_domains=true allow_subdomains=false allow_localhost=false allow_ip_sans=false \
    key_type=ec key_bits=384 ttl=24h max_ttl=72h >/dev/null
  for path in "pki/sign/$name" "$@"; do
    printf 'path "%s" {\n  capabilities = ["update"]\n}\n' "$path"
  done | vault policy write "$name" - >/dev/null
  vault write "auth/kubernetes/role/$name" \
    bound_service_account_names="$name" \
    bound_service_account_namespaces=kontor \
    audience=vault \
    token_policies="$name" \
    token_ttl=1h >/dev/null
}

# The paths end with a star, which the shell must not expand.
set -f
while read -r name paths || [ -n "$name" ]; do
  identity "$name" $paths
done <"$dir/identities"
