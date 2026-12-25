#!/usr/bin/env bash
# Tests which TLS 1.3 key exchange groups the components accept. The registry,
# the collector and Jaeger are the recorded exceptions, which cannot negotiate
# the required group.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
. "$here/env.sh"

# target <name> <protocol> <namespace> <service> <port>
target() {
  echo "$1,$2,$(service_address "$3" "$4"):$5,$4.$3.svc"
}

# A port that kubectl forwards is no substitute for the node: it closes when a
# server resets a connection, and PgBouncer resets it after a refused
# handshake.
node_program kex

poolers=()
for name in $(kubectl get service -n kontor-platform -o name | sed -n 's|^service/\(.*-pgbouncer\)$|\1|p'); do
  poolers+=("$(target "$name" postgres kontor-platform "$name" 5432)")
done

kontor_ca \
  | docker exec -i "$node" /tmp/kex -ca /dev/stdin -exceptions registry,collector,jaeger \
    "${poolers[@]}" \
    "$(target postgresql postgres kontor-platform postgresql-rw 5432)" \
    "$(target kafka tls kontor-platform kontor-kafka-bootstrap 9093)" \
    "$(target registry tls kontor-platform apicurio-registry 8443)" \
    "$(target vault tls vault vault 8200)" \
    "$(target keycloak tls kontor-platform keycloak 8443)" \
    "$(target collector tls kontor-platform otel-collector 4318)" \
    "$(target prometheus tls kontor-platform prometheus 9090)" \
    "$(target jaeger tls kontor-platform jaeger 4318)" \
    "$(target loki tls kontor-platform loki 3100)"
