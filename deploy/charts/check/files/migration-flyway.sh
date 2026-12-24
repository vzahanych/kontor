# The generated migrations of incoming-payments, applied by Flyway with the
# migration certificate.
set -u
. /check/report.sh
umask 077

# The PostgreSQL driver for Java loads an ECDSA key from the DER format and
# not from the PEM format, and the file of the certificates may not hold the
# key.
openssl pkcs8 -topk8 -nocrypt -in /certificate/key.pem -outform DER -out /certificate/key.der
sed -n '/BEGIN CERTIFICATE/,/END CERTIFICATE/p' /certificate/bundle.pem > /certificate/chain.pem

export JAVA_ARGS=-Djdk.tls.namedGroups=SecP384r1MLKEM1024
export REDGATE_DISABLE_TELEMETRY=true
export FLYWAY_USER=incoming_payments_owner
export FLYWAY_URL="jdbc:postgresql://postgresql-rw.kontor-platform.svc/incoming_payments?sslmode=verify-full&sslrootcert=/ca/ca.crt&sslcert=/certificate/chain.pem&sslkey=/certificate/key.der&options=-c%20lock_timeout=5s"

runtime() {
  flyway -schemas=kontor -locations=filesystem:/migrations/kontor "$@" migrate
}

service() {
  flyway -schemas=public -locations=filesystem:/migrations/declared,filesystem:/migrations/service,filesystem:/check "$@" migrate
}

# The end of a run applies the file afterMigrate.sql again, so an error of
# the repeated block fails the run.
unchanged() {
  result=$("$@" -outputType=json) && echo "$result" | grep -q '"migrationsExecuted" *: *0' && return
  echo "$result"
  return 1
}

expect "Flyway creates the tables of the runtime library with the migration certificate" runtime
expect "Flyway creates the tables of the service with their policies" service
expect "a second run applies no migration of the runtime library" unchanged runtime
expect "a second run applies no migration of the service" unchanged service
exit "$failed"
