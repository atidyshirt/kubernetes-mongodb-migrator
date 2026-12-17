{{/*
Chart name, truncated to fit Kubernetes name-length limits.
*/}}
{{- define "mongodb-operator.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully-qualified app name, honoring a release name override.
*/}}
{{- define "mongodb-operator.fullname" -}}
{{- printf "%s" .Release.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "mongodb-operator.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "mongodb-operator.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "mongodb-operator.labels" -}}
app.kubernetes.io/name: {{ include "mongodb-operator.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end }}

{{- define "mongodb-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ include "mongodb-operator.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
