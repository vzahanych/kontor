# The service certificate against the Kafka listener.
set -u
. /check/report.sh
export KAFKA_OPTS=-Djdk.tls.namedGroups=SecP384r1MLKEM1024

bootstrap=kontor-kafka-bootstrap.kontor-platform.svc:9093
cat > /tmp/anonymous.properties <<PROPERTIES
security.protocol=SSL
ssl.enabled.protocols=TLSv1.3
ssl.truststore.type=PEM
ssl.truststore.location=/ca/ca.crt
PROPERTIES
cat /tmp/anonymous.properties - > /tmp/client.properties <<PROPERTIES
ssl.keystore.type=PEM
ssl.keystore.location=/certificate/bundle.pem
PROPERTIES

produce() {
  echo check | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$bootstrap" \
    --command-config /tmp/client.properties --sync --topic incomingpayments.v1
}

list() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$bootstrap" --command-config "$1" --list
}

# A listing contains only the topics that the access rights of the
# certificate name let it describe.
sees_only_its_topics() {
  topics=$(list /tmp/client.properties)
  echo "      "$topics
  echo "$topics" | grep -qx incomingpayments.v1 \
    && ! echo "$topics" | grep -vx -e incomingpayments.v1 -e kontor.audit.incoming-payments -e gateway.v1 -e screening.v1 -e booking.v1
}

expect "the service certificate logs in to Kafka and writes to incomingpayments.v1" produce
expect "the access rights of the certificate name hide every topic that it neither writes nor reads" sees_only_its_topics
refuse "Kafka refuses a client without a certificate" list /tmp/anonymous.properties
exit "$failed"
