{{- define "check.mounts" -}}
- name: check
  mountPath: /check
- name: ca
  mountPath: /ca
- name: certificate
  mountPath: /certificate
{{- end }}

# The pod of a process of a service. It gets the files that the deployment of
# a service provides and no certificate. The program is a static binary that
# check.sh copies to the node, so the image only has to exist there.
{{- define "check.program" -}}
serviceAccountName: {{ .identity | default "incoming-payments" }}
automountServiceAccountToken: false
{{- if .vaultProxy }}
# The program listens there and passes the connections on.
hostAliases:
  - ip: 127.0.0.1
    hostnames: [vault.vault.svc]
{{- end }}
securityContext:
  runAsUser: 1000
  runAsGroup: 1000
  runAsNonRoot: true
  seccompProfile:
    type: RuntimeDefault
containers:
  - name: {{ .name }}
    image: {{ required "images.vault is not set" .root.Values.images.vault }}
    command: [/{{ .program | default .name }}]
    {{- with .args }}
    args: {{ tpl (toJson .) $.root }}
    {{- end }}
    {{- if .probes }}
    # The probes of a generated deployment. The kubelet has no
    # certificate, so they use the listener of the package telemetry.
    ports:
      - name: health
        containerPort: 13133
    startupProbe:
      httpGet:
        path: /livez
        port: health
        scheme: HTTPS
      periodSeconds: 2
      failureThreshold: 30
    livenessProbe:
      httpGet:
        path: /livez
        port: health
        scheme: HTTPS
    readinessProbe:
      httpGet:
        path: /readyz
        port: health
        scheme: HTTPS
      periodSeconds: 2
    {{- end }}
    volumeMounts:
      - name: program
        mountPath: /{{ .program | default .name }}
        readOnly: true
      - name: token
        mountPath: /var/run/secrets/kontor
      - name: settings
        mountPath: /etc/kontor
volumes:
  - name: program
    hostPath:
      path: /tmp/{{ .program | default .name }}
      type: File
  - name: token
    projected:
      sources:
        - serviceAccountToken:
            audience: vault
            expirationSeconds: 600
            path: vault-token
  - name: settings
    projected:
      sources:
        - configMap:
            name: kontor-ca
        - configMap:
            name: check
            items:
              - key: environment.json
                path: environment.json
{{- end }}
