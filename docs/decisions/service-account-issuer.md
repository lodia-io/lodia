# A tenant's ServiceAccount issuer names no endpoint, and an old one stays for a year

Decided 2026-12-06.

## Decision

- The default issuer is [kubeadm's](https://github.com/kubernetes/kubernetes/pull/93258), `https://kubernetes.default.svc.<clusterDomain>`.
  A platform may name one of its own, or let Lodia [publish one](public-discovery.md) with `discovery: Public`.
- The API's audience is always that default, whatever the issuer is, and `api-audiences` in `extraArgs` only adds to it.
- A change of issuer takes two restarts of the API server.
  After the first every replica accepts the new issuer, and with the second it signs.
  A change back to an issuer that is still accepted takes only the second.
- An issuer that no longer signs is accepted for at least 366 days.
  `status.serviceAccount.issuers` lists all that are accepted, with the one that signs first; a change of issuer adds none past ten.

## Why

- The issuer used to be the endpoint.
  When a load balancer got another address, kube-apiserver refused every token of the tenant, CoreDNS's and the konnectivity agents' among them.
- With one restart, a new replica would sign tokens that the older ones refuse ([kops#14201](https://github.com/kubernetes/kops/issues/14201)).
- A token can live for a year, since kube-apiserver extends the default token of a pod to that ([claims.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/serviceaccount/claims.go#L44-L47)).
- By default, every issuer is an audience, too ([authentication.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubeapiserver/options/authentication.go#L614-L618)).
  A change would then move the audience of every token.
  Each pod's token would name the public issuer there, which a cloud may be told to accept.

## Rejected

- **The endpoint as the issuer**, as in [Kubermatic](https://github.com/kubermatic/kubermatic/blob/v2.31.4/pkg/resources/apiserver/deployment.go#L409-L414): see above.
- **An old issuer for 24 hours**, as in [OpenShift](https://github.com/openshift/cluster-kube-apiserver-operator/blob/2338c31f527f7e15e6a90fad4e36d4aed129d7a9/pkg/operator/serviceaccountissuercontroller/serviceaccountissuer_controller.go#L22-L23): tokens that have not ended would be refused.
- **A restart to drop an old issuer:** it would come outside the window, for nothing.
  It leaves with the next release of Lodia, the next change of issuer, or a JWT authenticator that names it.
- **A comparison of the render with the stored Deployment, to find such a change:** they always differ, since the API server fills in defaults.
- **A condition of its own for a change under way:** as a part of `Ready` it would hold back releases.

## Consequences

- **Three limits belong together.**
  `lodia-signer` lets a token live for 8,760 hours at most, the schema allows no more in `service-account-max-token-expiration`, and an issuer stays for 8,784.
- The second restart waits for the last older pod, also one that is still terminating.
  A pod on a lost node can hold it up, which [`LodiaRolloutStuck`](../operate/alerts.md#lodiarolloutstuck) reports, or [`LodiaMaintenanceSlotHeldLong`](../operate/alerts.md#lodiamaintenanceslotheldlong) for a tenant that holds a slot of the fleet meanwhile.
- A release of Lodia that lands between the two restarts is [granted at once](release-by-grant.md), or the second would wait for the window.
- kube-apiserver takes no token of another cluster whose issuer it accepts as its own ([structured-authentication](structured-authentication.md)).
  So clusters on the default issuer and the same `clusterDomain` cannot trust each other, and an old issuer cannot become a JWT issuer for a year.
- A restored tenant has a new UID, and so a new public issuer.

## Code

- `internal/controller/workloads/issuers.go` — the list, the two steps, what leaves, and `SteppingIssuers`, a change under way, by which the decision goes, too.
  `TestAChangeOfIssuerTakesTwoRolloutsAndStampsTheIssuerItReplaces` holds the steps, and `TestAnEntryThatMayLeaveLeavesTheRenderOnlyOnAWriteOfItsOwn` what leaves.
