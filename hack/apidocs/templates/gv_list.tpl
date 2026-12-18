{{- define "gvList" -}}
---
description: "Every field of Lodia's objects: ControlPlane, DatastoreClass, Backup, CredentialRotation, KubeconfigRequest and ComponentCredential."
---

# API

The fields of Lodia's objects, as `kubectl explain` prints them.
A field is optional unless it is marked **required**.
Here and in Lodia's messages, a cluster that Lodia runs is a tenant.

<!-- Written by `make generate` from the comments in api/v1alpha1. -->

{{ range . -}}
{{ template "gvDetails" . }}
{{- end -}}
{{- end -}}
