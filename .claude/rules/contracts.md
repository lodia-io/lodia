---
paths:
  - "api/**"
  - "internal/**"
---

# Where shared names live

- A name, a key or a value that more than one controller shares has one shape and one writer, in one of two homes ([decision](../../docs/decisions/independent-controllers.md)).
- `api/v1alpha1` holds what an importer may rely on: the types, the conditions and their reasons, the labels and annotations, the Secrets of a tenant namespace with their keys, the API server's Service, the ServiceAccount and the binding of a component in the tenant, the groups of Lodia's certificates that a platform binds, and the objects a platform handles.
- `internal/contract` holds what only Lodia's controllers share; a name moves to `api/v1alpha1` only when an importer needs it, and from then on it is API.
- A name only its writer uses stays in the writer's package.
- Workloads and Services are named `<cp>-<component>`, Secrets `<cp>-<purpose>`, or `<object>.<purpose>` for a `Backup`'s and a `ComponentCredential`'s, and labels, annotations and finalizers `lodia.io/*`.
- A field that refers to another object is named `<x>Ref`: by name in the namespace, which its reader follows (`backupRef`, `secretRef`, `parentRef`), or by name and UID, which says which object a fact is about and is not followed, since the object may be gone (`sourceRef`, `classRef`).
- Every reconcile is idempotent, objects are applied server-side and a status is patched (`statuswrite.Write`), and no controller reads an object it did not render except through status, or by a name in `api/v1alpha1/names.go` or `internal/contract`.
