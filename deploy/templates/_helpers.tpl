{{- define "service" }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}
spec:
  {{- if .bootstrap }}
  clusterIP: None
  publishNotReadyAddresses: true
  {{- end }}
  selector:
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/name: {{ ternary "mongodb" .name (default false .bootstrap) }}
  ports:
  {{- range .ports }}
    - name: tcp-{{ . }}
      port: {{ . }}
  {{- end }}
{{- end }}

{{- define "volume" }}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: {{ .name }}
  annotations:
    helm.sh/resource-policy: keep
spec:
  accessModes: [{{ default "ReadWriteOnce" .mode }}]
  resources:
    requests:
      storage: {{ .root.Values.storage.size }}
{{- end }}

{{- define "deployment" }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .name }}
spec:
  replicas: {{ ternary 0 (int (default 1 .replicas)) .root.Values.paused }}
  strategy:
    type: Recreate
  selector:
    matchLabels: &labels
      app.kubernetes.io/instance: {{ .root.Release.Name }}
      app.kubernetes.io/name: {{ .name }}
  template:
    metadata:
      labels: *labels
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
{{- end }}
