# One `ControlPlane` is a whole tenant, and an operation on it is an object of its own

Decided 2026-10-25.

## Decision

- **One `ControlPlane` holds all that a platform decides for one tenant:** version, availability, endpoint, networks, components, addons and maintenance.
- **What has an owner and a life of its own is a kind of its own.**
  A `DatastoreClass` says how an etcd is built, a `Backup` is a snapshot, a `KubeconfigRequest` is a kubeconfig that expires, and a `ComponentCredential` is the access of one component.
- **An operation that is no desired state is an object, too.**
  There is a kind for each family of operations, with a closed list of what it may ask for.
  A `CredentialRotation` names its credential, and an operation of another shape gets another kind.
- **Lodia never writes a `ControlPlane`'s `spec`.**
  What it did is in `status`.

## Why

- A platform that creates a cluster for a customer wants to write one object and watch one condition, `Ready`.
- An administrator writes a `DatastoreClass` once, like a `StorageClass`, and a `ControlPlane` only names it.
  People ask for kubeconfigs many times, and a snapshot outlives its tenant.
- An operation that is an object has a right of its own in RBAC, a schema that checks it, and a status that says how it went.

## Rejected

- **An object for each component:** every caller would have to put them in order.
- **The settings of etcd in each `ControlPlane`:** copies of one setting drift apart, and a class is edited once.
- **An annotation that starts an operation:** whoever may edit the `ControlPlane` could start any of them.
  No schema can check an annotation, and a server-side apply removes one that its owner leaves out.
  `lodia.io/maintain-requested-at` is one all the same, since it only hurries what waits anyway.
- **A kind for join tokens:** `kubeadm token create` makes them in the tenant.

## Consequences

- Deleting a `ControlPlane` deletes what Lodia made for it.
  [What has to keep an order](api-servers-end-before-etcd.md) goes step by step, and the rest by owner references.
  Its class decides on [volumes and snapshots](../guides/delete.md#what-happens-to-the-data), and a `Backup` stays.
- `v1alpha1` may still change in ways that break a manifest ([check 11](../review-checklist.md)).
  Once the maintainers freeze it, it only grows, and a later version keeps its shape ([no-admission-webhooks](no-admission-webhooks.md)).
- Who asked for a rotation stands in `spec.requestedBy`, since a status cannot be written while its object is created.
  An admission policy keeps it true.

## Code

- `api/v1alpha1/controlplane_types.go`, `datastore_types.go`, `access_types.go` — the six kinds, from which `make generate` writes the CRDs and [the reference](../reference/api.md).
- `validation_test.go`, `credentialrotation_test.go` and `componentcredential_test.go` in `test/api` — what each kind takes and refuses.
