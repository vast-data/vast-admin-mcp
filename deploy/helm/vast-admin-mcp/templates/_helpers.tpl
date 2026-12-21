{{- define "vast-admin-mcp.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "vast-admin-mcp.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "vast-admin-mcp.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "vast-admin-mcp.selectorLabels" -}}
app.kubernetes.io/name: {{ include "vast-admin-mcp.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "vast-admin-mcp.labels" -}}
helm.sh/chart: {{ include "vast-admin-mcp.chart" . }}
{{ include "vast-admin-mcp.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "vast-admin-mcp.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "vast-admin-mcp.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* Secret holding the bearer token, and its key. */}}
{{- define "vast-admin-mcp.authSecretName" -}}
{{- .Values.auth.bearer.existingSecret | default (printf "%s-auth" (include "vast-admin-mcp.fullname" .)) }}
{{- end }}
{{- define "vast-admin-mcp.authSecretKey" -}}
{{- if .Values.auth.bearer.existingSecret }}{{ .Values.auth.bearer.existingSecretKey }}{{ else }}token{{ end }}
{{- end }}

{{/* Secret whose keys become env vars for env:VAR references, or empty. */}}
{{- define "vast-admin-mcp.credentialsSecretName" -}}
{{- if .Values.credentials.existingSecret }}
{{- .Values.credentials.existingSecret }}
{{- else if .Values.credentials.values }}
{{- printf "%s-credentials" (include "vast-admin-mcp.fullname" .) }}
{{- end }}
{{- end }}

{{- define "vast-admin-mcp.scheme" -}}
{{- if .Values.tls.enabled }}HTTPS{{ else }}HTTP{{ end }}
{{- end }}

{{/* config.json. The server reads auth from VAST_ADMIN_MCP_AUTH_TOKEN for bearer. */}}
{{- define "vast-admin-mcp.config" -}}
{{- if not .Values.clusters }}{{ fail "clusters: set at least one VAST cluster" }}{{ end }}
{{- $auth := dict "type" "none" }}
{{- if eq .Values.auth.type "oauth" }}
{{- if not .Values.auth.oauth }}{{ fail "auth.oauth: required when auth.type is oauth" }}{{ end }}
{{- $auth = merge (dict "type" "oauth") (deepCopy .Values.auth.oauth) }}
{{- else if not (has .Values.auth.type (list "bearer" "none")) }}
{{- fail (printf "auth.type: %q is not one of bearer, oauth, none" .Values.auth.type) }}
{{- end }}
{{- $http := dict "enabled" true "host" "0.0.0.0" "port" (int .Values.port) "path" .Values.path "auth" $auth "disable_output_auth" .Values.graphs.disableAuth }}
{{- $cfg := merge (dict "clusters" .Values.clusters "http_server" $http) (deepCopy .Values.extraConfig) }}
{{- toPrettyJson $cfg }}
{{- end }}
