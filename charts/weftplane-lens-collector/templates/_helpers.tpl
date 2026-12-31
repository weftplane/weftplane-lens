{{/* Standard Helm helpers for the weftplane-lens-collector chart. */}}

{{- define "weftplane-lens-collector.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "weftplane-lens-collector.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "weftplane-lens-collector.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{- define "weftplane-lens-collector.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{ include "weftplane-lens-collector.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "weftplane-lens-collector.selectorLabels" -}}
app.kubernetes.io/name: {{ include "weftplane-lens-collector.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "weftplane-lens-collector.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "weftplane-lens-collector.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end }}

{{/* Image reference: optional digest (sha256:<64 lowercase hex>) pins by
     digest; otherwise repository:tag. */}}
{{- define "weftplane-lens-collector.imageRef" -}}
{{- $img := .image -}}
{{- $digest := $img.digest | default "" -}}
{{- if $digest -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" (toString $digest)) -}}
{{- fail (printf "image digest must be sha256:<64 lowercase hex>, got %q" $digest) -}}
{{- end -}}
{{- printf "%s@%s" $img.repository $digest -}}
{{- else -}}
{{- printf "%s:%s" $img.repository $img.tag -}}
{{- end -}}
{{- end }}

{{/* Fail-closed storage validation: the root initContainer is only valid for
     the explicit hostPath backend. */}}
{{- define "weftplane-lens-collector.validateStorage" -}}
{{- if not (or (eq .Values.storage.type "emptyDir") (eq .Values.storage.type "hostPath")) -}}
{{- fail "storage.type must be emptyDir or hostPath" -}}
{{- end -}}
{{- if and .Values.storage.initContainer.enabled (ne .Values.storage.type "hostPath") -}}
{{- fail "storage.initContainer.enabled requires storage.type=hostPath" -}}
{{- end -}}
{{- end }}
