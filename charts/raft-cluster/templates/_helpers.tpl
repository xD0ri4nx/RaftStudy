{{- define "raft-cluster.selector" -}}
app.kubernetes.io/name: raft
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
