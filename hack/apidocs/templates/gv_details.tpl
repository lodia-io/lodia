{{- /* Each kind, and under it the types of its fields in the fields' order, each type once. */ -}}
{{- define "gvDetails" -}}
{{- $gv := . -}}
{{- $seen := dict -}}
{{- range list "ControlPlane" "DatastoreClass" "KubeconfigRequest" "ComponentCredential" "Backup" "CredentialRotation" -}}
{{ template "walk" (dict "type" ($gv.TypeForKind .) "seen" $seen) }}
{{- end -}}
{{- end -}}

{{- define "walk" -}}
{{- $type := .type -}}
{{- $seen := .seen -}}
{{- /* 3 is a map, 4 a pointer and 5 a slice: what they hold is the type to show. */ -}}
{{- range until 2 -}}
{{- if and $type (eq (int $type.Kind) 3) }}{{ $type = $type.ValueType }}{{ end -}}
{{- if and $type (has (int $type.Kind) (list 4 5)) }}{{ $type = $type.UnderlyingType }}{{ end -}}
{{- end -}}
{{- if and $type (hasPrefix "go.lodia.io/" $type.Package) (not (hasKey $seen $type.Name)) -}}
{{- $_ := set $seen $type.Name true -}}
{{ template "type" $type }}
{{- range $type.Members }}{{ template "walk" (dict "type" .Type "seen" $seen) }}{{ end -}}
{{- end -}}
{{- end -}}
