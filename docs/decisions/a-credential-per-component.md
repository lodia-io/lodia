# A component hosted beside a cluster gets a credential of its own

Decided 2026-12-18.

## Decision

- **Each component gets a `ComponentCredential`:** a ServiceAccount of its own in the tenant, whose token Lodia keeps in a Secret ([the guide](../guides/access.md#for-a-component)).
- **Its name is the `ControlPlane`'s, a dot and the component's,** such as `prod-eu.ccm`.
  In the tenant the identity is `kube-system/lodia-<component>`, so a cluster restored under another name keeps it.
- **Two levels:** `access: ClusterAdmin` binds the ServiceAccount to `cluster-admin` as `lodia:component:<component>`.
  Without `access` Lodia binds nothing, and deletes a binding of that name.
- **The Secret `<name>.kubeconfig`, which the `ControlPlane` controls,** holds `kubeconfig`, which reads the files `token` and `ca.crt` beside it, and `value`, with both inline.
- **Lodia asks for seven days, and replaces the token at half its life,** at least 30 minutes and at most a day after it asked.
  A TokenReview decides whether a stored token is kept.
- **A restored `ControlPlane` gets no token until its [release](restore-replaces-the-source.md).**
  One that signs in through `spec.apiServer.authentication.jwt` is not held back: [the guide](../guides/replace.md) stops it first.
- **Deletion deletes the ServiceAccount first,** then the binding, then the Secret.
- **The ServiceAccount and the binding are Lodia's names in every tenant,** applied over whatever holds them, unlike the rest of a tenant ([independent-controllers](independent-controllers.md)).
  A Secret of the name that nobody controls is adopted once its token has been reviewed, a restored tenant's too.

## Why

- Deleting a ServiceAccount ends its tokens ([claims.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/serviceaccount/claims.go#L183-L205)), once the API server's ten-second cache has run out ([authentication.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubeapiserver/options/authentication.go#L164)).
  So one deletion revokes one component, and a binding refused meanwhile leaves no working token.
- Gardener keeps its components' tokens this way, with a TokenReview before it skips a renewal ([reconciler.go](https://github.com/gardener/gardener/blob/v1.156.0/pkg/controller/tokenrequestor/reconciler.go#L222-L272)).
- One operator renews for the whole fleet, so the life left on a token is the time to mend the operator.
  Gardener renews at 80% of at most a day ([reconciler.go](https://github.com/gardener/gardener/blob/v1.156.0/pkg/controller/tokenrequestor/reconciler.go#L289-L293)).
- A `ControlPlane`'s name is at most 32 characters with no dot, so what stands before the dot is the cluster.
  Gardener names a shoot's Secrets `<shoot>.<suffix>` ([shoot.go](https://github.com/gardener/gardener/blob/v1.156.0/pkg/utils/gardener/shoot.go#L274-L295)).
- A pod that mounts `kubeconfig` follows a renewal, since client-go reads a token file again each minute ([token_source.go](https://github.com/kubernetes/client-go/blob/v0.37.4/transport/token_source.go#L69-L81)).
  Cluster API reads its Secret again on a 401 ([cluster_cache.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controllers/clustercache/cluster_cache.go#L538-L551)), so it takes `value`.
- A component beside a copy would act on the source's cloud before the owner releases it.
- `get` on one Secret by name grants a credential of one cluster.

## Rejected

- **A certificate for each component:** the API server checks only its chain, until it expires ([x509.go](https://github.com/kubernetes/apiserver/blob/v0.37.4/pkg/authentication/request/x509/x509.go#L191-L214)), so one without Lodia's binding could not be ended.
- **PKI signs tokens itself:** it would copy the claims that the API server writes ([claims.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/serviceaccount/claims.go#L76-L140)) and checks ([claims.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/serviceaccount/claims.go#L154-L327)).
- **The tenant trusts the management cluster's issuer:** Cluster API reaches a cluster only through its kubeconfig Secret ([cluster_accessor_client.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controllers/clustercache/cluster_accessor_client.go#L125-L135)), and the tenant would need the management cluster's keys.
- **`KubeconfigRequest` for components:** a day at most, and no way to end one.
- **An admission policy on the kind:** RBAC and the name do it.
- **A condition on `ControlPlane`:** nothing would read it but the gate.
- **`View`:** a reader is a credential without `access` that the tenant binds.
- **A lifetime field, an audience, jitter, a metric per credential:** nothing fails without them.

## Consequences

- Whoever may write the kind and `get` its Secret is `cluster-admin` of that cluster ([security](../concepts/security.md)).
- A request open before the deletion goes on, since the API server signs a request in and authorizes it once, as it starts ([authentication.go](https://github.com/kubernetes/apiserver/blob/v0.37.4/pkg/endpoints/filters/authentication.go#L62-L80), [authorization.go](https://github.com/kubernetes/apiserver/blob/v0.37.4/pkg/endpoints/filters/authorization.go#L61-L70)).
  A watch lasts until the server ends it ([get.go](https://github.com/kubernetes/apiserver/blob/v0.37.4/pkg/endpoints/handlers/get.go#L272-L278)), an exec until it ends; lowering `access` ends none either.
- A leaked `ClusterAdmin` token is a compromised cluster, since what it did outlives it.
- A stopped operator ends no component for six days, or at least half a tenant's cap.
- The reconciler wakes on a change of generation alone, so a tenant whose `AccessReady` alternates sets nothing.
  A credential made before `AccessReady` is True gets its token up to a minute after it.
- Each renewal costs a pass of PKI, which every Secret its `ControlPlane` controls wakes.
- A restore that kept the source's identity would have to decide adoption again.

## Code

- `internal/controller/pki/componentcredential.go` — a pass, held by `componentcredential_test.go`.
- `internal/restore/restore.go` — `Unreleased`, the gate.
- `test/api/componentcredential_test.go` — the name.
- `test/e2e/componentcredential_test.go` — a pod that mounts the Secret, and the 401 after the deletion.
