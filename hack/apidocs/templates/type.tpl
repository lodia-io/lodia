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
{{- else if eq .Name "ResourceList" }}map of string to {{ markdownRenderTypeLink .UnderlyingType.ValueType | replace "#quantity-resource-api" "#quantity-resource-core" -}}
{{- else if and (eq (int .Kind) 5) (eq .UnderlyingType.Name "byte") }}string, in base64
{{- else if eq (int .Kind) 5 }}list of {{ markdownRenderTypeLink .UnderlyingType -}}
{{- /* The page of Kubernetes has no place for these four, and one for Quantity under another group. */ -}}
{{- else if has .Name (list "UID" "TolerationOperator" "TaintEffect" "ServiceExternalTrafficPolicy") }}string
{{- else }}{{ markdownRenderType . | replace "#quantity-resource-api" "#quantity-resource-core" }}{{ end -}}
{{- end -}}

{{- define "text" }}{{ . | replace "<" "&lt;" | replace ">" "&gt;" }}{{ end -}}

{{- /* A field's comment begins with the field's name, which the first column holds.
What follows gets a capital, unless it is one of the field's values. */ -}}
{{- define "said" -}}
{{- $text := regexReplaceAll (printf "^%s\\s+(is|are)\\s+" .Name) .Doc "" -}}
{{- $text = regexReplaceAll (printf "^%s\\s+([a-z]+s\\s)" .Name) $text "${1}" -}}
{{- $value := false -}}
{{- range .Validation }}{{ if regexMatch (printf "^Enum: .*[[ ]%s[] ]" (regexFind "^[a-z]+" $text)) . }}{{ $value = true }}{{ end }}{{ end -}}
{{- if or $value (eq $text .Doc) }}{{ template "escaped" $text }}{{ else }}{{ template "cell" $text }}{{ end -}}
{{- end -}}

{{- define "cell" }}{{ if . }}{{ substr 0 1 . | upper }}{{ template "escaped" (substr 1 -1 .) }}{{ end }}{{ end -}}

{{- define "escaped" }}{{ . | replace "\n" " " | replace "|" "\\|" | replace "<" "&lt;" | replace ">" "&gt;" }}{{ end -}}

{{- define "limits" -}}
{{- /* A default of objects would print as a Go map, so its field's comment says it. */ -}}
{{- if and .Default (not (contains "map[" .Default)) }} Default: `{{ .Default }}`.{{ end -}}
{{- range .Validation }}{{ if hasPrefix "Enum: " . }} One of {{ range $i, $v := trimPrefix "Enum: " . | trimPrefix "[" | trimSuffix "]" | splitList " " }}{{ if $i }}, {{ end }}{{ default "\"\"" $v }}{{ end }}.{{ end }}{{ end -}}
{{- range .Validation }}{{ if hasPrefix "Minimum: " . }} At least {{ trimPrefix "Minimum: " . }}.{{ end }}{{ end -}}
{{- range .Validation }}{{ if hasPrefix "Maximum: " . }} At most {{ trimPrefix "Maximum: " . | float64 | int64 }}.{{ end }}{{ end -}}
{{- end -}}
