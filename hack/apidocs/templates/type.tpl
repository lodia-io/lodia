{{- define "type" }}
{{ if .GVK }}##{{ else }}###{{ end }} {{ .Name }}

{{ template "text" .Doc }}
{{ if .EnumValues }}
| Value | |
| --- | --- |
{{ range .EnumValues -}}
| `{{ .Name }}` | {{ template "cell" (regexReplaceAll "^[A-Z][A-Za-z0-9]*\\s+" .Doc "" | trim) }} |
{{ end -}}
{{ end -}}
{{ if .Members }}
| Field | Type | |
| --- | --- | --- |
{{ range .Members -}}
{{ if not (has .Name (list "apiVersion" "kind" "metadata")) -}}
| `{{ .Name }}`{{ if has "Required: {}" .Validation }} **required**{{ end }} | {{ template "of" .Type }} | {{ template "said" . }}{{ template "limits" . }} |
{{ end -}}
{{ end -}}
{{ end -}}
{{ end -}}

{{- /* 3 is a map and 5 a slice. */ -}}
{{- define "of" -}}
{{- if eq (int .Kind) 3 }}map of {{ markdownRenderTypeLink .KeyType }} to {{ markdownRenderTypeLink .ValueType -}}
{{- else if and (eq (int .Kind) 5) (eq .UnderlyingType.Name "byte") }}string, in base64
{{- else if eq (int .Kind) 5 }}list of {{ markdownRenderTypeLink .UnderlyingType -}}
{{- else }}{{ markdownRenderType . }}{{ end -}}
{{- end -}}

{{- define "text" }}{{ . | replace "<" "&lt;" | replace ">" "&gt;" }}{{ end -}}

{{- /* A field's comment begins with the field's name, which the first column holds. */ -}}
{{- define "said" -}}
{{- $text := regexReplaceAll (printf "^%s\\s+(is|are)\\s+" .Name) .Doc "" -}}
{{- $text = regexReplaceAll (printf "^%s\\s+([a-z]+s\\s)" .Name) $text "${1}" -}}
{{- if eq $text .Doc }}{{ template "escaped" .Doc }}{{ else }}{{ template "cell" $text }}{{ end -}}
{{- end -}}

{{- define "cell" }}{{ if . }}{{ substr 0 1 . | upper }}{{ template "escaped" (substr 1 -1 .) }}{{ end }}{{ end -}}

{{- define "escaped" }}{{ . | replace "\n" " " | replace "|" "\\|" | replace "<" "&lt;" | replace ">" "&gt;" }}{{ end -}}

{{- define "limits" -}}
{{- if .Default }} Default: `{{ .Default }}`.{{ end -}}
{{- range .Validation }}{{ if hasPrefix "Enum: " . }} One of {{ trimPrefix "Enum: " . | trimPrefix "[" | trimSuffix "]" | splitList " " | join ", " }}.{{ end }}{{ end -}}
{{- range .Validation }}{{ if hasPrefix "Minimum: " . }} At least {{ trimPrefix "Minimum: " . }}.{{ end }}{{ end -}}
{{- range .Validation }}{{ if hasPrefix "Maximum: " . }} At most {{ trimPrefix "Maximum: " . }}.{{ end }}{{ end -}}
{{- end -}}
