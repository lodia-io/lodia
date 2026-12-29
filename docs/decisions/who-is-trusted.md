# The platform is trusted, and a tenant's administrator is not

Decided 2026-11-12.

## Decision

- **The management cluster is the platform's.**
  No tenant has credentials for it, and nobody gives tenants Lodia's objects: a platform that offers self-service puts an API of its own in front.
- **Whoever changes Lodia's own objects in the management cluster against its docs answers for what follows.**
  Lodia applies what it renders again, and what else other software or a person makes of them is no reason for code.
  The exception is what cannot be undone: a deletion asks for a confirmation, and one in the bucket [checks its prefix](one-client-for-a-store.md) first.
- **A tenant's administrator is untrusted inside the tenant.**
  Lodia reads what a tenant serves as if an adversary had written it: bounded in bytes, items and time.
- **Deleting a `ControlPlane`, a `Backup` that a restore could use, or the CRD of either needs a confirmation:** the annotation `lodia.io/deletion-confirmed: "true"`.
  A deletion of the whole namespace passes.
- **A `ControlPlane` is never deleted with `--cascade=orphan`,** confirmed or not, since [nothing can take over what it would leave](etcd-data-belongs-to-a-uid.md).
- **Besides the operator, only the chart's installer and the owner of the route write in [the discovery namespace](public-discovery.md).**
  Whoever writes there can sign in to the clouds as any published tenant.

## Why

- A tenant namespace holds the tenant's CA keys and the credentials of its class's bucket, which read and delete the snapshots of every tenant on that class.
  Whoever writes a `ControlPlane` reaches all of it.
- `cluster-admin` inside a tenant is enough for an attack.
  It writes the Nodes and Leases that Health counts, and an `APIService` can put a server of its own [in the place of a built-in group](https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/apiserver/aggregator.go#L355-L381).
- There is no end to what somebody can do to an object, and code for it is never exercised.
- A wrong selector or a GitOps prune deletes a tenant without anybody meaning it.
- Deleting a CRD removes its objects straight from storage, with no admission ([crd_finalizer.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiextensions-apiserver/pkg/controller/finalizer/crd_finalizer.go#L182-L184)), so the CRDs need policies of their own.
- The namespace controller deletes everything else in a namespace anyway: refusing the `ControlPlane` there would only leave it without its objects.
  It never [asks to orphan](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/namespace/deletion/namespaced_resources_deleter.go#L319-L324), so that is refused there, too.

## Rejected

- **Tenants that write `ControlPlane`s in namespaces of their own:** they would reach the bucket's credentials and every field that acts outside their cluster.
- **A guard on namespaces:** a policy cannot tell which of them hold tenants, and Lodia has no webhook that could ([no-admission-webhooks](no-admission-webhooks.md)).
  A platform that can tell them guards them [itself](../guides/delete.md#delete-a-namespace).

## Consequences

- The platform's RBAC on the management cluster is the boundary that counts.
- The confirmation stops an accident, not a person who annotates first, and an administrator of the management cluster can take the policies away.
- `helm uninstall` takes the policies with it: until the chart is back, nothing refuses a delete.
- The discovery server is the one pod that both faces the internet and reads the management API.

## Code

- `internal/tenantclient` — every read of a tenant, with its bounds.
- `api/policies/controlplanes.yaml`, `api/policies/backups.yaml` — the confirmations and the refusal to orphan, held by `test/api/policy_test.go`.
- `charts/lodia/templates/discovery.yaml`, `internal/discovery` — the documents, and who may write them.
