{{/*
A certificate from Vault with an ECDSA P-384 key. Arguments: name, usage
("server" or "client"), commonName, and optionally dnsNames, labels and
combinedPEM.
*/}}
{{- define "platform.certificate" -}}
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: {{ .name }}
spec:
  secretName: {{ .name }}-tls
  {{- with .labels }}
  secretTemplate:
    labels:
      {{- toYaml . | nindent 6 }}
  {{- end }}
  commonName: {{ .commonName }}
  {{- with .dnsNames }}
  dnsNames:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  usages: [{{ .usage }} auth]
  duration: 2160h
  renewBefore: 720h
  privateKey:
    algorithm: ECDSA
    size: 384
    encoding: PKCS8
    rotationPolicy: Always
  {{- if .combinedPEM }}
  additionalOutputFormats:
    - type: CombinedPEM
  {{- end }}
  issuerRef:
    kind: ClusterIssuer
    name: vault-platform-{{ .usage }}
{{- end }}

{{/* The DNS names of a Service in the release namespace. */}}
{{- define "platform.serviceNames" -}}
- {{ .name }}.{{ .namespace }}.svc
- {{ .name }}.{{ .namespace }}.svc.cluster.local
{{- end }}

{{/* The settings of PgBouncer for its connections to PostgreSQL. */}}
{{- define "platform.poolerServerTLS" -}}
server_tls_sslmode = verify-full
server_tls_protocols = tlsv1.3
server_tls_cert_file = /tls/client/tls.crt
server_tls_key_file = /tls/client/tls.key
server_tls_ca_file = /tls/client/ca.crt
{{- end }}

{{/*
The TLS settings of a listener or a client of the collector and of Jaeger.
Arguments: root, dir (the folder of the certificate) and optionally ca:
"client_ca_file" for a listener that demands a client certificate, or
"ca_file" for a client.
*/}}
{{- define "platform.telemetryTLS" -}}
cert_file: {{ .dir }}/tls.crt
key_file: {{ .dir }}/tls.key
{{- with .ca }}
{{ . }}: {{ $.dir }}/ca.crt
{{- end }}
min_version: "1.3"
curve_preferences: [{{ .root.Values.telemetry.keyExchangeGroup }}]
reload_interval: 1h
{{- end }}

{{/*
The annotation that replaces the pods of a workload when its configuration
changes, because they read it only at their start. Arguments: root and
template, the name of the template that holds the configuration.
*/}}
{{- define "platform.configChecksum" -}}
checksum/config: {{ include .template .root | sha256sum }}
{{- end }}
