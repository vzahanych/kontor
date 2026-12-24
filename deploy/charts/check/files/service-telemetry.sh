# The service certificate against the collector, what the collector stored in
# Jaeger and Prometheus, and a line of this container's output in Loki.
set -u
. /check/report.sh

collector=https://otel-collector.kontor-platform.svc:4318
jaeger=https://jaeger.kontor-platform.svc:16686
prometheus=https://prometheus.kontor-platform.svc:9090
loki=https://loki.kontor-platform.svc:3100
certificate="--cert /certificate/bundle.pem --key /certificate/bundle.pem"
# The collector and Jaeger are recorded exceptions and negotiate this group.
exception="--curves X25519MLKEM768"
required="--curves SecP384r1MLKEM1024"

now=$(date +%s)
trace=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
span=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
resource='"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"check"}}]}'
marker=log-check-$trace

request() {
  curl -sS --fail --cacert /ca/ca.crt -o /dev/null "$@"
}

# send <signal> <content>
send() {
  request $certificate $exception -H 'Content-Type: application/json' -d "$2" "$collector/v1/$1"
}

send_trace() {
  send traces "{\"resourceSpans\":[{$resource,\"scopeSpans\":[{\"spans\":[{\"traceId\":\"$trace\",\"spanId\":\"$span\",\"name\":\"check\",\"kind\":1,\"startTimeUnixNano\":\"${now}000000000\",\"endTimeUnixNano\":\"${now}000000001\"}]}]}]}"
}

send_metric() {
  send metrics "{\"resourceMetrics\":[{$resource,\"scopeMetrics\":[{\"metrics\":[{\"name\":\"kontor_check\",\"gauge\":{\"dataPoints\":[{\"asInt\":\"$now\",\"timeUnixNano\":\"${now}000000000\"}]}}]}]}]}"
}

# The collector passes on what it received with a delay.
eventually() {
  tries=0
  until "$@" 2>/dev/null; do
    tries=$((tries + 1))
    [ "$tries" -lt 30 ] || return 1
    sleep 2
  done
}

trace_stored() {
  request $certificate $exception "$jaeger/api/v3/traces/$trace"
}

# The query returns the series only when its value is the one sent above.
metric_stored() {
  curl -sS --fail --cacert /ca/ca.crt $certificate $required --get \
    --data-urlencode "query=kontor_check == $now" "$prometheus/api/v1/query" | grep -q '"result":\[{'
}

# The filter returns a stream only when a line of this namespace holds the
# marker, which the agent reads from the output of this container.
log_stored() {
  curl -sS --fail --cacert /ca/ca.crt $certificate $required --get \
    --data-urlencode "query={k8s_namespace_name=\"kontor\"} |= \"$marker\"" "$loki/loki/api/v1/query_range" | grep -q '"result":\[{'
}

echo "$marker"
expect "the service certificate sends a trace to the collector" send_trace
expect "the service certificate sends a metric to the collector" send_metric
refuse "the collector refuses a client without a certificate" request $exception -d '{}' "$collector/v1/traces"
expect "the collector stored the trace in Jaeger" eventually trace_stored
expect "the collector stored the metric in Prometheus" eventually metric_stored
expect "the agent stored a line of this container's output in Loki" eventually log_stored
exit "$failed"
