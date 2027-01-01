---
paths:
  - "api/**"
  - "internal/**"
---

# Where shared names live

- A name, a key or a value that more than one package uses has one shape and one writer, in one of three homes ([decision](../../docs/decisions/independent-controllers.md)).
- `api/v1alpha1` holds what an importer may rely on: the types, the conditions and their reasons, the labels and annotations, the Secrets of a tenant namespace with their keys, the API server's Service, the ServiceAccount and the binding of a component in the tenant, the groups of Lodia's certificates that a platform binds, and the objects a platform handles.
- `internal/contract` holds what only Lodia's own packages share; a name moves to `api/v1alpha1` only when an importer needs it, and from then on it is API.
- `internal/etcdpage` holds what the operator shares with the programs of an etcd pod, and imports the standard library alone, since those programs link none of the operator's packages.
- A name only its writer uses stays in the writer's package.
- Workloads and Services are named `<cp>-<component>`, Secrets `<cp>-<purpose>`, or `<object>.<purpose>` for a `Backup`'s and a `ComponentCredential`'s, and labels, annotations and finalizers `lodia.io/*`.
- A field that refers to another object is named `<x>Ref`: by name in the namespace, which its reader follows (`backupRef`, `secretRef`, `parentRef`), or by name and UID, which says which object a fact is about and is not followed, since the object may be gone (`sourceRef`, `classRef`).
- Every reconcile is idempotent, an object that is kept as rendered is applied server-side, but for PKI's Secrets, and a status is patched (`statuswrite.Write`).
  What the builder and the rehearsal render for a tenant goes through `internal/objectwrite`: `Pass.Apply` leaves alone what another owner keeps, by the cached copy, and past one object that is refused, foreign or fails it writes every other but the Deployment that mounts it ([decision](../../docs/decisions/a-pass-starts-from-the-cache.md)).
  Of that Deployment, and of one whose own write is refused, it sends the `Repair` alone, unless a file that the stored one mounts is missing or another owner's.
  `Pass.Repair` sends nothing but that, for a pass that waits for a lost key, and a refusal of it has a verdict of its own (`Object.Apart`).
  It sends nothing that would change nothing, so a caller asks `Result.Applied` whether an object stands as rendered, never whether a request went out.
  PKI's Secrets do not go through it, since a write that fails holds back every one after it, and each is a create or a patch locked on the version that the run has read (`applySecret`, `internal/controller/pki/secrets.go`, [decision](../../docs/decisions/lost-keys-are-put-back.md)).
  Of `managedFields` the cache holds only digests of what Lodia applied: who needs another manager's reads live.
  An object that an apply would take over from another, etcd's StatefulSet or a TLSRoute, its caller looks for live where the cache shows none.
- No controller reads an object it did not render except through status, or by a name in `api/v1alpha1/names.go` or `internal/contract`.
