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

{{/* Image reference: optional digest (sha256:<64 lowercase hex>) pins by
     digest; otherwise repository:tag (tag defaults to v<AppVersion>). */}}
{{- define "weftplane-lens.image" -}}
{{- $digest := .Values.image.digest | default "" -}}
{{- if $digest -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" (toString $digest)) -}}
{{- fail (printf "image.digest must be sha256:<64 lowercase hex>, got %q" $digest) -}}
{{- end -}}
{{- printf "%s@%s" .Values.image.repository $digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default (printf "v%s" .Chart.AppVersion)) -}}
{{- end -}}
{{- end }}

{{/* Explicit telemetry tokens must be at least 32 characters, matching the
     chart-minted randAlphaNum 32 values. Empty values are generated/reused. */}}
{{- define "weftplane-lens.checkTokenLength" -}}
{{- $v := toString .value -}}
{{- if lt (len $v) 32 -}}
{{- fail (printf "%s must be at least 32 characters" .name) -}}
{{- end -}}
{{- end }}

{{/* Validate a legacy JSON token list ([{token,...}]); malformed payloads fail
     the render instead of the pod, and every token must be >=32 chars. */}}
{{- define "weftplane-lens.validateTokenList" -}}
{{- $name := .name -}}
{{- $raw := .raw -}}
{{- $list := list -}}
{{- if kindIs "string" $raw -}}
{{- $parsed := mustFromJson $raw -}}
{{- if not (kindIs "slice" $parsed) -}}
{{- fail (printf "%s must be a JSON array of objects with a token" $name) -}}
{{- end -}}
{{- $list = $parsed -}}
{{- else if kindIs "slice" $raw -}}
{{- $list = $raw -}}
{{- else -}}
{{- fail (printf "%s must be a JSON array of objects with a token" $name) -}}
{{- end -}}
{{- range $i, $e := $list -}}
{{- if not (kindIs "map" $e) -}}
{{- fail (printf "%s must be a JSON array of objects with a token" $name) -}}
{{- end -}}
{{- $tok := index $e "token" -}}
{{- if not (kindIs "string" $tok) -}}
{{- fail (printf "%s[%d].token must be a string of at least 32 characters" $name $i) -}}
{{- end -}}
{{- if lt (len $tok) 32 -}}
{{- fail (printf "%s[%d].token must be at least 32 characters" $name $i) -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/* Fail-closed telemetry value validation. */}}
{{- define "weftplane-lens.validateTelemetry" -}}
{{- $t := .Values.telemetry | default dict -}}
{{- $otlp := $t.otlp | default dict -}}
{{- $query := $t.query | default dict -}}
{{- $otlpEnabled := $otlp.enabled | default false -}}
{{- $queryEnabled := $query.enabled | default false -}}
{{- $ingest := .Values.ingestToken | default dict -}}
{{- $ingestToken := $ingest.token | default "" -}}
{{- if $ingestToken -}}
{{- include "weftplane-lens.checkTokenLength" (dict "name" "ingestToken.token" "value" $ingestToken) -}}
{{- end -}}
{{- $ingestTokens := $ingest.tokens | default "" -}}
{{- if $ingestTokens -}}
{{- range $i, $part := splitList "," (toString $ingestTokens) -}}
{{- $tok := trim $part -}}
{{- if $tok -}}
{{- include "weftplane-lens.checkTokenLength" (dict "name" (printf "ingestToken.tokens[%d]" $i) "value" $tok) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $otlpToken := $otlp.token | default "" -}}
{{- if $otlpToken -}}
{{- include "weftplane-lens.checkTokenLength" (dict "name" "telemetry.otlp.token" "value" $otlpToken) -}}
{{- end -}}
{{- $queryToken := $query.token | default "" -}}
{{- if $queryToken -}}
{{- include "weftplane-lens.checkTokenLength" (dict "name" "telemetry.query.token" "value" $queryToken) -}}
{{- end -}}
{{- $ck := $query.cursorKey | default "" -}}
{{- if and $ck (lt (len (toString $ck)) 32) -}}
{{- fail "telemetry.query.cursorKey must be at least 32 characters" -}}
{{- end -}}
{{- $lck := .Values.cursorKey | default "" -}}
{{- if and $lck (lt (len (toString $lck)) 32) -}}
{{- fail "cursorKey must be at least 32 characters" -}}
{{- end -}}
{{- if .Values.otlpBindings -}}
{{- include "weftplane-lens.validateTokenList" (dict "name" "otlpBindings" "raw" .Values.otlpBindings) -}}
{{- end -}}
{{- if .Values.queryTokens -}}
{{- include "weftplane-lens.validateTokenList" (dict "name" "queryTokens" "raw" .Values.queryTokens) -}}
{{- end -}}
{{- if and $otlpEnabled .Values.otlpBindings -}}
{{- fail "otlpBindings and telemetry.otlp.enabled are mutually exclusive" -}}
{{- end -}}
{{- if and $queryEnabled .Values.queryTokens -}}
{{- fail "queryTokens and telemetry.query.enabled are mutually exclusive" -}}
{{- end -}}
{{- if and .Values.cursorKey (not .Values.queryTokens) (not $queryEnabled) -}}
{{- fail "queryTokens or telemetry.query.enabled required when cursorKey is set" -}}
{{- end -}}
{{- if $otlpEnabled -}}
{{- if not $otlp.cluster -}}
{{- fail "telemetry.otlp.cluster is required when telemetry.otlp.enabled=true" -}}
{{- end -}}
{{- if not $otlp.workspaceId -}}
{{- fail "telemetry.otlp.workspaceId is required when telemetry.otlp.enabled=true" -}}
{{- end -}}
{{- if not (regexMatch "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" (toString $otlp.workspaceId)) -}}
{{- fail "telemetry.otlp.workspaceId must be a UUID" -}}
{{- end -}}
{{- end -}}
{{- if $queryEnabled -}}
{{- $cls := $query.class | default "human" -}}
{{- if not (or (eq $cls "human") (eq $cls "internal")) -}}
{{- fail "telemetry.query.class must be human or internal" -}}
{{- end -}}
{{- if not $query.scopes -}}
{{- fail "telemetry.query.scopes must not be empty" -}}
{{- end -}}
{{- range $s := $query.scopes -}}
{{- $sv := toString $s -}}
{{- $uuid := "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" -}}
{{- $ok := or (eq $sv "platform") (eq $sv "telemetry.admin") (and (hasPrefix "workspace:" $sv) (regexMatch $uuid (trimPrefix "workspace:" $sv))) (and (hasPrefix "project:" $sv) (regexMatch $uuid (trimPrefix "project:" $sv))) -}}
{{- if not $ok -}}
{{- fail (printf "telemetry.query.scope %q is invalid" $sv) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/* Deterministic input for the pod-template checksum: explicit telemetry
     config plus the live Secret data (when present) so pods roll whenever
     the effective secret content or configuration changes. Generated random
     values are excluded so template rendering stays deterministic. */}}
{{- define "weftplane-lens.telemetryChecksum" -}}
{{- $existing := dict -}}
{{- $name := include "weftplane-lens.secretName" . -}}
{{- if $name -}}
{{- $s := lookup "v1" "Secret" .Release.Namespace $name -}}
{{- if $s -}}
{{- range $k, $v := ($s.data | default dict) -}}
{{- if $v -}}
{{- $_ := set $existing $k ($v | b64dec) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $cfg := dict
      "telemetry" (.Values.telemetry | default dict)
      "otlpBindings" (.Values.otlpBindings | default "")
      "queryTokens" (.Values.queryTokens | default "")
      "cursorKey" (.Values.cursorKey | default "")
      "ingestToken" (dict
        "create" .Values.ingestToken.create
        "name" .Values.ingestToken.name
        "token" (.Values.ingestToken.token | default "")
        "tokens" (.Values.ingestToken.tokens | default "")) -}}
{{- toJson (dict "config" $cfg "stored" $existing) -}}
{{- end }}

{{/* Preserve fractional numeric values and integers without truncation. */}}
{{- define "weftplane-lens.scalar" -}}
{{- if kindIs "string" . -}}
{{- . -}}
{{- else -}}
{{- toJson . -}}
{{- end -}}
{{- end }}
