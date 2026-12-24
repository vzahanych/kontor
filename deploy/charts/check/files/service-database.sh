# The service certificate against PgBouncer and against PostgreSQL.
set -u
. /check/report.sh
export OPENSSL_CONF=/check/openssl.cnf

certificate="sslcert=/certificate/bundle.pem sslkey=/certificate/bundle.pem"
pooler="host=incoming-payments-pgbouncer.kontor-platform.svc dbname=incoming_payments user=incoming_payments_app sslmode=verify-full sslrootcert=/ca/ca.crt"
database="host=postgresql-rw.kontor-platform.svc dbname=incoming_payments user=incoming_payments_app sslmode=verify-full sslrootcert=/ca/ca.crt"

query() {
  psql "$1" -XAtc "$2" 2>&1
}

# The row names the role of the session and the certificate that PostgreSQL
# saw, which is the one of the pooler.
through_pooler() {
  row=$(query "$pooler $certificate" "select current_user, client_dn from pg_stat_ssl where pid = pg_backend_pid()")
  echo "      $row"
  [ "$row" = "incoming_payments_app|/CN=incoming-payments-pgbouncer" ]
}

with_password() {
  PGPASSWORD=password query "$1" "select 1"
}

expect "the service certificate logs in to PgBouncer as incoming_payments_app, and PgBouncer logs in to PostgreSQL with its own certificate" through_pooler
refuse "PgBouncer refuses a login with a password" with_password "$pooler"
refuse "PostgreSQL refuses a login with a password" with_password "$database"
refuse "PostgreSQL refuses the service certificate, which may log in only through PgBouncer" query "$database $certificate" "select 1"
exit "$failed"
