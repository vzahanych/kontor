#!/usr/bin/env bash
# Shows that the certificate logins work, that password logins are refused,
# that Flyway applies the generated migrations of incoming-payments, that
# telemetry reaches its stores, that a process with the runtime package
# identity obtains its certificate and reaches the components with it, that a
# process with the runtime package telemetry sends to the stores, answers the
# probes of the kubelet and stops in its steps, that a process with the runtime
# package db runs its transactions through the pooler with the tenant setting
# and the time limits, that a process with the runtime package outbox carries
# its messages from a transaction to the broker in their order, that a process
# with the runtime package eventstore records the events of an object under its
# lock and loads them, that a process with the runtime package audit writes a
# record of each change and of each refusal in its transaction, cannot alter
# one, publishes them in one chain of batches for each tenant and finds what an
# administrator of the database alters afterwards, that a process with the
# runtime package fieldcrypt stores classified values encrypted through the
# generated aggregate and queries and reads them with keys of Vault, that a
# process with the runtime package inbox recognises a repeated event, stores
# the refused and the held ones and discards a held one with the approval of a
# second person, that a process with the runtime package events hands each
# event of a topic to its business function once and in order, that a process
# with the runtime package jobs runs each job once per interval and tenant,
# that the generated program of incoming-payments handles events, runs its
# job and publishes in several replicas, that its role api answers the calls
# of the service gateway while its replicas are added and replaced, that a
# person who logs in at Keycloak gets a token that follows the rules for OIDC
# providers, that a process with the runtime package oidc accepts this person
# and refuses what breaks a rule, and that two operators release a held key and
# discard a held event with the command kontor, which reaches the role admin of
# the generated program through the entry point.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
project=$(dirname "$here")
. "$project/../deploy/local/env.sh"

image() {
  kubectl get pod "$2" -n "$1" -o jsonpath='{.spec.containers[0].image}'
}

# The jobs named check-runtime- and the name of a program run these programs
# from the node, built as a service is built.
GOFIPS140=v1.26.0 node_program identity "$here/identity"
GOFIPS140=v1.26.0 node_program telemetry "$here/telemetry"
GOFIPS140=v1.26.0 node_program db "$here/db"
GOFIPS140=v1.26.0 node_program outbox "$here/outbox"
GOFIPS140=v1.26.0 node_program eventstore "$here/eventstore"
GOFIPS140=v1.26.0 node_program audit "$here/audit"
GOFIPS140=v1.26.0 node_program fieldcrypt "$here/fieldcrypt"
GOFIPS140=v1.26.0 node_program inbox "$here/inbox"
GOFIPS140=v1.26.0 node_program events "$here/events"
GOFIPS140=v1.26.0 node_program jobs "$here/jobs"
GOFIPS140=v1.26.0 node_program oidc "$here/oidc"
GOFIPS140=v1.26.0 node_program service "$here/service"

# The generated program of incoming-payments gets the business functions of
# the program service in place of its own files.
service=$project/services/incoming-payments
business_files() {
  local file
  printf '{"Replace": {'
  for file in "$service"/internal/logic/*.go; do
    printf '"%s": "", ' "$file"
  done
  printf '"%s": "%s"}}' "$service/internal/logic/test.go" "$here/service/logic/logic.go"
}
overlay=$(mktemp)
business_files >"$overlay"
GOFIPS140=v1.26.0 node_program incoming-payments "$service/cmd/incoming-payments" -overlay "$overlay"
rm "$overlay"

# The programs wait for their tables for one minute, which the download of
# this image could exceed.
docker exec "$node" sh -c "crictl inspecti $flyway_image || crictl pull $flyway_image" >/dev/null 2>&1

# Each map holds one folder of migrations of incoming-payments.
migrations() {
  kubectl create configmap "check-migrations-$1" --from-file="$service/$2" --dry-run=client -o yaml |
    kubectl apply -n kontor -f - >/dev/null
}
migrations kontor internal/gen/migrations/kontor
migrations service internal/gen/migrations/service
migrations declared db/migrations

# The check of the migration certificate applies the migrations of
# incoming-payments and creates the table of the job check-runtime-db. A run
# that was interrupted leaves the tables behind.
drop_tables() {
  kubectl exec -n kontor-platform postgresql-1 -c postgres -- \
    psql -Xq -d incoming_payments -c "set client_min_messages = warning" \
    -c "drop table if exists check_runtime_db, incoming_payment, flyway_schema_history" -c "drop schema if exists kontor cascade"
}

# The service incoming-payments may open a data key of gateway and may not
# create one.
gateway_data_key=$(kubectl create token vault-admin -n vault --audience vault --duration 10m | tr -d '\n' |
  kubectl exec -i -n vault vault-0 -- sh -c '
    VAULT_TOKEN=$(vault write -field=token auth/kubernetes/login role=vault-admin jwt=-)
    export VAULT_TOKEN
    vault write -f -field=ciphertext "transit/datakey/wrapped/gateway.personal.bank-a.$(date -u +%Y)"')

status=0
helm uninstall check --namespace kontor --ignore-not-found --wait >/dev/null
# The hooks of the chart stay when their release is removed.
remove_roles() {
  kubectl delete deployment -l app=incoming-payments -n kontor --cascade=foreground --wait >/dev/null
}
remove_roles
# The batches in the topic continue the chain of the tables, which are created
# again.
audit_topic=kafkatopic/kontor.audit.incoming-payments
kubectl get "$audit_topic" -n kontor-platform -o yaml | kubectl replace --force -f - >/dev/null
kubectl wait "$audit_topic" -n kontor-platform --for=condition=Ready --timeout=1m >/dev/null
kubectl delete job check-runtime-eventstore check-runtime-audit check-runtime-fieldcrypt check-runtime-events check-runtime-service-publish check-runtime-service check-runtime-rpc \
  check-runtime-admin-publish check-runtime-admin \
  -n kontor --ignore-not-found --wait >/dev/null
drop_tables

# The jobs have no access to the Kubernetes API. Each change that a job needs
# therefore waits for the line of the check before it.
after() {
  local deadline=$((SECONDS + 900))
  until kubectl logs -n kontor "job/check-runtime-$1" 2>/dev/null | grep -q "$2"; do
    [ "$SECONDS" -lt "$deadline" ] || return 1
    sleep 1
  done
}
change_api() {
  local api=deployment/incoming-payments-api
  after rpc "Prometheus holds the calls of both ends"
  kubectl scale "$api" -n kontor --replicas=3
  after rpc "a third replica gets calls"
  kubectl rollout restart "$api" -n kontor
  after rpc "a rollout under load"
  kubectl scale "$api" -n kontor --replicas=0
}
change_api >/dev/null &
changes=$!

# The temporary tables hold the original rows, so both changes are made in one
# session. The program audit names the finding of each alteration.
alter_audit() {
  after audit "a verification of the unaltered tables stores no finding"
  cat <<'SQL'
begin;
create temp view sealed as
  select l.tenant_id, l.transaction_id, l.id, l.object_id,
    (select min(b.sequence) from kontor.audit_batches b
      where b.tenant_id = l.tenant_id and (b.last_transaction_id, b.last_id) >= (l.transaction_id, l.id)) as batch
  from kontor.audit_log l;
create temp table chosen as
  select distinct on (tenant_id, batch) * from sealed
  where (tenant_id, batch) in (('bank-a', 2), ('bank-a', 3), ('bank-b', 1)) order by tenant_id, batch, transaction_id, id;
create temp table records as select l.* from kontor.audit_log l join chosen using (tenant_id, transaction_id, id);
create temp table events as select * from kontor.events_payment where tenant_id = 'bank-a' and id = 'audit-1' and version = 1;
create temp table batches as select * from kontor.audit_batches where tenant_id = 'bank-b' and sequence = 2;

update kontor.audit_log l set cause = 'altered' from chosen c
  where c.tenant_id = 'bank-a' and c.batch = 2 and (l.tenant_id, l.transaction_id, l.id) = (c.tenant_id, c.transaction_id, c.id);
delete from kontor.audit_log l using chosen c
  where c.tenant_id = 'bank-a' and c.batch = 3 and (l.tenant_id, l.transaction_id, l.id) = (c.tenant_id, c.transaction_id, c.id);
insert into kontor.audit_log (tenant_id, transaction_id, service, action, cause, outcome)
  select tenant_id, transaction_id, 'gateway', 'added', 'added', 'done' from chosen where tenant_id = 'bank-b';
update kontor.events_payment set payload = 'altered' where tenant_id = 'bank-a' and id = 'audit-1' and version = 1;
update kontor.audit_batches set hash = decode(repeat('00', 48), 'hex') where tenant_id = 'bank-b' and sequence = 2;
insert into kontor.audit_batches
  select 'bank-a', 1000, last_transaction_id, last_id + 1, hash, now() - interval '2 hours' from batches;
commit;
SQL
  after audit "Prometheus holds the findings and the verified batches"
  cat <<'SQL'
begin;
delete from kontor.audit_log l using chosen c where (l.tenant_id, l.transaction_id, l.id) = (c.tenant_id, c.transaction_id, c.id);
delete from kontor.audit_log where action = 'added';
insert into kontor.audit_log overriding system value select * from records;
update kontor.events_payment e set payload = o.payload from events o where (e.tenant_id, e.id, e.version) = (o.tenant_id, o.id, o.version);
update kontor.audit_batches b set hash = o.hash from batches o where (b.tenant_id, b.sequence) = (o.tenant_id, o.sequence);
delete from kontor.audit_batches where sequence = 1000;
commit;
SQL
}
alter_audit | kubectl exec -i -n kontor-platform postgresql-1 -c postgres -- \
  psql -Xq -v ON_ERROR_STOP=1 -d incoming_payments &
alterations=$!

admin() {
  kubectl get secret keycloak-admin -n kontor-platform -o jsonpath="{.data.$1}" | base64 -d
}
# The program login sends its requests to the job check-runtime-oidc, which
# ends after the last one.
node_program login "$here/login"
login() {
  after oidc "the service receives requests of persons"
  kontor_ca | KEYCLOAK_ADMIN=$(admin username) KEYCLOAK_ADMIN_PASSWORD=$(admin password) \
    docker exec -i -e KEYCLOAK_ADMIN -e KEYCLOAK_ADMIN_PASSWORD "$node" /tmp/login -ca /dev/stdin \
      -address "$(service_address kontor-platform keycloak):8443" \
      -issuer https://keycloak.kontor-platform.svc:8443/realms/kontor \
      -service "$(kubectl get pod -l job-name=check-runtime-oidc -n kontor -o jsonpath='{.items[0].status.podIP}'):8443"
}
login_output=$(mktemp)
login >"$login_output" 2>&1 &
login=$!

# The operators work outside of the cluster, as persons do. The container is on
# the network of this machine and reaches the port of k3d.yaml. The name of
# Keycloak leads to a relay of the program login there, which reads the
# handshakes of the command. The image is the one of the node, because it
# exists on this machine.
run=$(date +%s)
outside=$(mktemp -d)
(cd "$here/login" && CGO_ENABLED=0 go build -o "$outside/" .)
(cd "$project/../command" && CGO_ENABLED=0 go build -o "$outside/" ./kontor)
operate() {
  after admin "the payment arrives after the first event of its screening is held"
  KEYCLOAK_ADMIN=$(admin username) KEYCLOAK_ADMIN_PASSWORD=$(admin password) \
    docker run --rm --network host --add-host keycloak.kontor-platform.svc:127.0.0.2 \
      --user "$(id -u):$(id -g)" --tmpfs /tmp -v "$outside:/programs:ro" -v "$project:/project:ro" \
      -e KEYCLOAK_ADMIN -e KEYCLOAK_ADMIN_PASSWORD --entrypoint /programs/login \
      "$(docker inspect -f '{{.Config.Image}}' "$node")" -ca /project/environments/local.pem -address 127.0.0.1:8443 \
      -issuer https://keycloak.kontor-platform.svc:8443/realms/kontor \
      -kontor /programs/kontor -project /project -run "$(printf %08x "$run")" -relay 127.0.0.2:8443
}
operate_output=$(mktemp)
operate >"$operate_output" 2>&1 &
operate=$!
helm install check "$here/chart" --namespace kontor \
  --set images.vault="$(image vault vault-0)" \
  --set images.postgresql="$(image kontor-platform postgresql-1)" \
  --set images.kafka="$(image kontor-platform kontor-node-0)" \
  --set images.flyway="$flyway_image" \
  --set gatewayDataKey="$gateway_data_key" \
  --set-string run="$run" \
  --set-file opensslConfig=<(kubectl get configmap openssl -n kontor-platform -o jsonpath='{.data.openssl\.cnf}') \
  --wait --wait-for-jobs --timeout 10m >/dev/null || status=1
kill "$changes" "$alterations" 2>/dev/null || true
# Without the job admin nothing starts the operators.
[ "$status" = 0 ] || kill "$operate" 2>/dev/null || true

for job in $(kubectl get jobs -n kontor -o name); do
  kubectl logs -n kontor "$job" --all-containers
done
if kubectl rollout status deployment -l app=incoming-payments -n kontor --timeout=10s >/dev/null; then
  echo "ok    the roles of the generated program are ready"
else
  echo "FAIL  the roles of the generated program are not ready"
  kubectl logs -l app=incoming-payments -n kontor --prefix --tail=20
  status=1
fi
remove_roles
drop_tables
# The release stays for a look at its jobs, and the topics of the other
# services do not.
kubectl delete kafkauser/gateway kafkatopic/gateway.v1 kafkatopic/screening.v1 kafkatopic/booking.v1 -n kontor-platform --ignore-not-found --wait >/dev/null

passwords=$(kubectl exec -n kontor-platform postgresql-1 -c postgres -- \
  psql -XAtc "select count(*) from pg_authid where rolpassword is not null")
if [ "$passwords" = 0 ]; then
  echo "ok    no PostgreSQL role has a password"
else
  echo "FAIL  $passwords PostgreSQL roles have a password"
  status=1
fi

wait "$login" || status=1
wait "$operate" || status=1
cat "$login_output" "$operate_output"
rm -r "$login_output" "$operate_output" "$outside"

exit "$status"
