{{- define "lodia.selectorLabels" -}}
app.kubernetes.io/name: lodia
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "lodia.releaseLabels" -}}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "lodia.labels" -}}
{{ include "lodia.selectorLabels" . }}
{{ include "lodia.releaseLabels" . }}
{{- end }}

{{- define "lodia.image" -}}
{{- if .image.digest -}}
{{ .image.repository }}@{{ .image.digest }}
{{- else -}}
{{ .image.repository }}:{{ .image.tag | default .appVersion }}
{{- end -}}
{{- end }}

{{- define "lodia.discoverySelectorLabels" -}}
app.kubernetes.io/name: lodia-discovery
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "lodia.discoveryLabels" -}}
{{ include "lodia.discoverySelectorLabels" . }}
{{ include "lodia.releaseLabels" . }}
{{- end }}
