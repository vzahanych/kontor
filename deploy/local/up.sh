#!/usr/bin/env bash
# Brings the local environment up from nothing: up.sh [project]. The project is
# a folder with the file environments/local.yaml, by default reference/.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
charts=$(dirname "$here")/charts
. "$here/env.sh"
project=$(realpath "${1:-$here/../../reference}")
services=$project/environments/local.yaml
[ -f "$services" ] || { echo "$services is missing" >&2; exit 1; }

# release <name> <namespace> <repository> <chart> <version> [helm arguments]
release() {
  local name=$1 namespace=$2 repository=$3 chart=$4 version=$5
  shift 5
  helm upgrade --install "$name" "$chart" --repo "$repository" --version "$version" \
    --namespace "$namespace" "$@"
}

# wait_for <seconds> <command>
wait_for() {
  local deadline=$((SECONDS + $1))
  shift
  until "$@"; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "timed out waiting for: $*" >&2
      return 1
    fi
    sleep 2
  done
}

vault_exec() {
  kubectl exec -i -n vault vault-0 -- "$@"
}

# "vault status" returns 2 for a sealed Vault and 1 when it cannot be reached.
vault_listening() {
  local code=0
  vault_exec vault status >/dev/null 2>&1 || code=$?
  [ "$code" -eq 0 ] || [ "$code" -eq 2 ]
}

vault_active() {
  vault_exec vault status 2>/dev/null | grep -q '^HA Mode *active'
}

vault_ready() {
  kubectl wait pod/vault-0 -n vault --for=condition=Ready --timeout=5s >/dev/null 2>&1
}

vault_certificate_revision() {
  [ "$(kubectl get certificate vault-server -n vault -o jsonpath='{.status.revision}')" = "$1" ]
}

# The Secret that the cert-manager issuers verify Vault's certificate against.
issuer_trust() {
  kubectl create secret generic kontor-ca -n cert-manager --from-literal=ca.crt="$1" \
    --dry-run=client -o yaml | kubectl apply -f -
}

k3d cluster create --config "$here/k3d.yaml"
mkdir -p "$(dirname "$KUBECONFIG")"
k3d kubeconfig write "$cluster" --output "$KUBECONFIG" >/dev/null
kubectl apply -f "$here/namespaces.yaml"

release cert-manager cert-manager https://charts.jetstack.io cert-manager "$cert_manager_chart" \
  -f "$here/values/cert-manager.yaml" --wait --timeout 10m
release cloudnative-pg cnpg-system https://cloudnative-pg.github.io/charts cloudnative-pg "$cloudnative_pg_chart" \
  --wait --timeout 10m
release strimzi strimzi https://strimzi.io/charts strimzi-kafka-operator "$strimzi_chart" \
  -f "$here/values/strimzi-kafka-operator.yaml" --wait --timeout 10m
release keda keda https://kedacore.github.io/charts keda "$keda_chart" --wait --timeout 10m

# Vault starts with a self-signed certificate, because the PKI engine that
# issues its certificate does not exist yet.
helm upgrade --install vault-config "$charts/vault-config" --namespace vault -f "$services" --set bootstrap=true
kubectl wait certificate/vault-server -n vault --for=condition=Ready --timeout=2m
release vault vault https://helm.releases.hashicorp.com vault "$vault_chart" -f "$here/values/vault.yaml"
wait_for 600 vault_listening

# The key share and the root token exist only in the variables of this script.
# The key share is stored in the cluster, and the root token is revoked.
init=$(vault_exec vault operator init -key-shares=1 -key-threshold=1)
unseal_key=$(printf '%s\n' "$init" | sed -n 's/^Unseal Key 1: //p')
root_token=$(printf '%s\n' "$init" | sed -n 's/^Initial Root Token: //p')
printf '%s' "$unseal_key" | kubectl create secret generic vault-unseal -n vault --from-file=key=/dev/stdin
printf '%s' "$unseal_key" | vault_exec vault write sys/unseal key=- >/dev/null
wait_for 120 vault_active
printf '%s' "$root_token" | vault_exec sh /vault/scripts/admin.sh
unset init unseal_key root_token

kubectl create token vault-admin -n vault --audience vault --duration 10m | tr -d '\n' \
  | vault_exec sh /vault/scripts/configure.sh

# The issuers trust the self-signed certificate until Vault serves the one
# from its own PKI engine, which it loads at the restart.
root_ca=$(vault_exec vault read -field=certificate pki-root/cert/ca)
self_signed=$(kubectl get secret vault-server-tls -n vault -o jsonpath='{.data.tls\.crt}' | base64 -d)
issuer_trust "$root_ca
$self_signed"
helm upgrade vault-config "$charts/vault-config" --namespace vault -f "$services" --set bootstrap=false
wait_for 120 vault_certificate_revision 2
kubectl delete pod vault-0 -n vault
wait_for 300 vault_ready
issuer_trust "$root_ca"

kubectl create configmap kontor-ca -n kontor --from-literal=ca.crt="$root_ca"
# The kontor.yaml of the project names this file.
printf '%s\n' "$root_ca" >"$project/environments/local.pem"

# The administrator of Keycloak gets a password that exists only in the
# cluster.
head -c 24 /dev/urandom | base64 | tr -d '\n' | kubectl create secret generic keycloak-admin \
  -n kontor-platform --from-literal=username=admin --from-file=password=/dev/stdin

helm upgrade --install platform "$charts/platform" --namespace kontor-platform -f "$here/values/platform.yaml" -f "$services"
kubectl wait cluster/postgresql -n kontor-platform --for=condition=Ready --timeout=10m
kubectl wait databaserole,database --all -n kontor-platform --for=jsonpath='{.status.applied}'=true --timeout=5m
kubectl wait kafka/kontor -n kontor-platform --for=condition=Ready --timeout=15m
kubectl wait kafkatopic,kafkauser --all -n kontor-platform --for=condition=Ready --timeout=5m
kubectl rollout status deployment,statefulset,daemonset -n kontor-platform --timeout=10m

echo "The local environment is up. kubectl reads it with KUBECONFIG=$KUBECONFIG"
