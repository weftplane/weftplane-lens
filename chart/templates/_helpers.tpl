{{/* Standard Helm helpers for the weftplane-lens chart. */}}

{{- define "weftplane-lens.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{- define "weftplane-lens.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{ include "weftplane-lens.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "weftplane-lens.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "weftplane-lens.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "weftplane-lens.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end }}

{{- define "weftplane-lens.secretName" -}}
{{- .Values.ingestToken.name -}}
{{- end }}

{{- define "weftplane-lens.ingestTokensKey" -}}
{{- if .Values.ingestToken.tokens -}}
tokens
{{- else -}}
token
{{- end -}}
{{- end }}

{{- define "weftplane-lens.json" -}}
{{- if kindIs "string" . -}}
{{- . -}}
{{- else -}}
{{- toJson . -}}
{{- end -}}
{{- end }}

{{/* Preserve fractional numeric values and integers without truncation. */}}
{{- define "weftplane-lens.scalar" -}}
{{- if kindIs "string" . -}}
{{- . -}}
{{- else -}}
{{- toJson . -}}
{{- end -}}
{{- end }}
