# The migration certificate against PostgreSQL.
set -u
. /check/report.sh
export OPENSSL_CONF=/check/openssl.cnf

connection="host=postgresql-rw.kontor-platform.svc dbname=incoming_payments user=incoming_payments_owner sslmode=verify-full sslrootcert=/ca/ca.crt sslcert=/certificate/bundle.pem sslkey=/certificate/bundle.pem"

owner() {
  role=$(psql "$connection" -XAtc "select current_user" 2>&1)
  echo "      $role"
  [ "$role" = incoming_payments_owner ]
}

expect "the migration certificate logs in to PostgreSQL as incoming_payments_owner" owner
exit "$failed"
