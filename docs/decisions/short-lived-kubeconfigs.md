# People get kubeconfigs that expire

Decided 2026-10-30.

## Decision

- A person makes a key, keeps it, and creates a `KubeconfigRequest` with a certificate request for it.
  Lodia answers in the object's status with a kubeconfig without a key, good for ten minutes to a day ([the guide](../guides/access.md)).
- Its user is `lodia:user:<username>`, or `lodia:viewer:<username>` with `access: View`.
- An admission policy of the chart decides who may ask for `ClusterAdmin`, for `View`, and in another user's name, as a platform's backend does.
- A CA that signs nothing else signs these certificates ([a-ca-for-each-purpose](a-ca-for-each-purpose.md)).

## Why

- A key that Lodia made would have to be in a Secret or in the status.
  Nobody but the platform's administrators may read the Secrets of a tenant's namespace, since the CA keys are there.
  A key in a status ends up in etcd and in its backups.
- Only an admission policy sees who asks: a schema sees the object alone ([no-admission-webhooks](no-admission-webhooks.md)).
- The prefixes keep every name apart from Kubernetes' own and Lodia's, so no list of forbidden names is needed.
- An intermediate of the client CA would not do.
  To take it out of the bundle ends nothing while its root stays, since a client may send it along ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L149-L154)).

## Rejected

- **Kubernetes' CertificateSigningRequests with a signer of Lodia's:** they belong to no namespace ([strategy.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/pkg/registry/certificates/certificates/strategy.go#L49-L52)), so everybody who may ask reads everybody's requests.
- **An aggregated API server**, as [Gardener](https://github.com/gardener/gardener/blob/v1.154.1/pkg/apiserver/registry/core/shoot/storage/kubeconfig.go#L164-L165) has: while it is down, no namespace of the management cluster finishes deleting ([namespaced_resources_deleter.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/pkg/controller/namespace/deletion/namespaced_resources_deleter.go#L136-L145)).
- **Groups that the requester chooses:** a list of forbidden ones is never complete, and the tenant's own RBAC can give the user more.
- **The requester's groups in the management cluster:** they mean nothing in the tenant, but for `system:masters`, which would mean the same.
- **OIDC alone:** a cluster has to be reachable before an identity provider is wired to it.
- **A standing admin kubeconfig in a Secret:** everybody would share one user, and only a rotation of the client CA would end a copy.
  A component gets [a credential of its own](a-credential-per-component.md).

## Consequences

- **Without the policy, whoever may create a request could ask for anything.**
  Helm installs it after the operator ([kind_sorter.go](https://github.com/helm/helm/blob/v4.3.1/pkg/release/v1/util/kind_sorter.go#L31-L70)), and somebody can delete it.
  So Lodia answers only a request that was created ten seconds after the policy and its binding.
- Whoever may ask in others' names acts as any `lodia:user:…` of that tenant, with all that its RBAC gives them.
- Deleting a request revokes nothing.
  A [rotation](../guides/rotate-credentials.md) of the request CA with a grace of 0 ends every such kubeconfig of the tenant.
  Left out, the grace is 25 hours, and each has expired by then.
- While the operator is down nobody answers a request, so a person [signs one by hand](../runbooks/ca-key.md#when-the-operator-is-down) with the request CA's key.
- Lodia logs the SHA-256 of each certificate, which the tenant's audit log has as the user's `credential-id` ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L285-L299)).
- What `View` reads is written out, never aggregated, so that only the tenant's administrator can widen it.
- A kubectl plugin for these steps is not built.

## Code

- `internal/controller/pki/kubeconfigrequest.go` — the answer, held by `kubeconfigrequest_test.go`.
- `api/policies/kubeconfigrequests.yaml` — who may ask, held by `TestKubeconfigRequestPolicy` in `test/api`.
- `internal/controller/tenant/manifests/viewer.yaml` — what `View` reads, and why not more, held by `TestTheViewerRoleReadsAndChangesNothing`.
