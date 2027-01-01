# Decisions

Why Lodia is built the way it is.
What it does is in [the docs](../README.md).

Each file holds one decision.
A change of mind changes the file, and git keeps the old text.

## The API

- [one-controlplane-per-cluster](one-controlplane-per-cluster.md) — one `ControlPlane` is a whole tenant, and each operation on it an object.
- [no-admission-webhooks](no-admission-webhooks.md) — the schema and admission policies check objects, so that an outage of Lodia blocks nothing.
- [metrics-are-part-of-the-api](metrics-are-part-of-the-api.md) — a metric changes by the API's rules.

## Controllers

- [independent-controllers](independent-controllers.md) — three controllers meet only in an object's status.
- [one-controller-builds-a-control-plane](one-controller-builds-a-control-plane.md) — one of them decides and builds.
- [api-servers-end-before-etcd](api-servers-end-before-etcd.md) — the order of a deletion.
- [a-pass-starts-from-the-cache](a-pass-starts-from-the-cache.md) — a pass waits for its cache, and sends only what changes.
- [a-controller-wakes-for-what-it-reads](a-controller-wakes-for-what-it-reads.md) — and not for every write of its `ControlPlane`.
- [conditions-report-availability](conditions-report-availability.md) — a condition says whether a tenant works, also under a refused change.
- [tenant-resources-by-inventory](tenant-resources-by-inventory.md) — objects inside a tenant are compared on a timer and pruned by an inventory.
- [one-client-for-a-tenant](one-client-for-a-tenant.md) — every request to a tenant goes through one package, with bounds on the answer.
- [tenant-clients-speak-http1](tenant-clients-speak-http1.md) — why those clients speak HTTP/1.1.

## The control plane's pods

- [component-per-deployment](component-per-deployment.md) — a Deployment for each component.
- [an-api-server-waits-for-etcd](an-api-server-waits-for-etcd.md) — at each start.
- [leave-a-lost-node-soon](leave-a-lost-node-soon.md) — after 10 seconds.
- [control-plane-pods-locked-down](control-plane-pods-locked-down.md) — Pod Security `restricted`, and egress to named destinations only.
- [control-plane-memory-limits](control-plane-memory-limits.md) — by default every container has a memory limit, and Go knows it.
- [scheduler-configuration](scheduler-configuration.md) — a configuration file of Lodia's.
- [admission-configuration](admission-configuration.md) — fields for two admission plugins, `kube-system` exempt.
- [audit](audit.md) — the policy is in the `ControlPlane`, and the events go to a container's log.
- [control-plane-logs](control-plane-logs.md) — logs under names that Lodia promises.

## etcd and backups

- [dedicated-etcd-by-default](dedicated-etcd-by-default.md) — an etcd for each tenant, run by etcd-druid.
- [free-a-full-etcd](free-a-full-etcd.md) — Lodia mends an etcd at its quota.
- [etcd-data-belongs-to-a-uid](etcd-data-belongs-to-a-uid.md) — a name that is used again never brings old data back.
- [etcd-druid-behind-a-seam](etcd-druid-behind-a-seam.md) — only `internal/etcddruid` knows etcd-druid.
- [etcd-druid-assumptions](etcd-druid-assumptions.md) — what to read again before raising etcd-druid's version.
- [backups-are-sealed](backups-are-sealed.md) — a key in etcd proves whose a copy is.
- [rehearse-a-restore](rehearse-a-restore.md) — a Job restores every `Backup`, and every cluster's snapshots once a day.
- [restore-replaces-the-source](restore-replaces-the-source.md) — a restored `ControlPlane` replaces the `Backup`'s source.
- [one-client-for-a-store](one-client-for-a-store.md) — only `internal/objectstore` deletes in a bucket, under an object's own prefix.

## Networking

- [api-exposure](api-exposure.md) — tenants share a Gateway, told apart by hostname.
- [apiserver-proxy](apiserver-proxy.md) — pods dial a proxy on their node, at a fixed address.
- [a-session-of-the-tunnel-is-bounded](a-session-of-the-tunnel-is-bounded.md) — what strangers take.
- [dns-forward-zones](dns-forward-zones.md) — zones forwarded inside the cluster's block.
- [konnectivity](konnectivity.md) — the API server reaches nodes through agents, for which its rollout waits.
- [nodes-join-with-kubeadm](nodes-join-with-kubeadm.md) — nodes join with plain `kubeadm`.

## Credentials

- [who-is-trusted](who-is-trusted.md) — the platform is trusted, and a tenant's administrator is not.
- [a-ca-for-each-purpose](a-ca-for-each-purpose.md) — so that a routine rotation touches no node.
- [a-new-ca-signs-at-once](a-new-ca-signs-at-once.md) — how a CA is replaced in two writes, and a kubelet signer in three.
- [the-cluster-ca-waits-for-no-node](the-cluster-ca-waits-for-no-node.md) — how nodes go on under a new one.
- [etcds-certificates-are-generations](etcds-certificates-are-generations.md) — each is one roll.
- [trust-ends-with-a-restart](trust-ends-with-a-restart.md) — how a changed Secret restarts a component.
- [rotations-run-from-secrets](rotations-run-from-secrets.md) — deleting a `CredentialRotation` stops nothing.
- [lost-keys-are-put-back](lost-keys-are-put-back.md) — a lost key is reported and put back, not made again.
- [tokens-signed-by-a-sidecar](tokens-signed-by-a-sidecar.md) — `lodia-signer` signs ServiceAccount tokens.
- [the-serviceaccount-key-in-three-steps](the-serviceaccount-key-in-three-steps.md) — how it is replaced.
- [no-encryption-key-ever-leaves](no-encryption-key-ever-leaves.md) — how the encryption key and its provider change.
- [short-lived-kubeconfigs](short-lived-kubeconfigs.md) — people get kubeconfigs that expire.
- [a-credential-per-component](a-credential-per-component.md) — a token of its own for each component.
- [no-system-masters](no-system-masters.md) — Lodia's own rights in a tenant are ordinary role bindings.
- [structured-authentication](structured-authentication.md) — OIDC through upstream's own `JWTAuthenticator`.
- [kubelet-client-certificates](kubelet-client-certificates.md) — a platform may approve kubelets' certificates itself.
- [service-account-issuer](service-account-issuer.md) — the issuer names no endpoint, so an address can change.
- [public-discovery](public-discovery.md) — how a cloud can trust a tenant's ServiceAccount tokens.

## Upgrades and outages

- [upgrade-order](upgrade-order.md) — one minor at a time, and each part follows what already runs.
- [upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md) — what waits for a window, and what rolls at once.
- [rehearse-a-minor-step](rehearse-a-minor-step.md) — a minor upgrade is tried on a copy first.
- [release-by-grant](release-by-grant.md) — a new release of Lodia reaches the tenants a few at a time.
- [held-writes-by-dry-run](held-writes-by-dry-run.md) — how a waiting tenant learns that a refusal has ended.
- [controller-manager-hold](controller-manager-hold.md) — a broken link to the nodes of a cluster of two or more evicts nothing.

## The project

- [project-home](project-home.md) — the name, the license, the module and the API group.
- [releases-and-support](releases-and-support.md) — how a release is cut, signed and verified.
- [kubernetes-versions](kubernetes-versions.md) — which Kubernetes minors Lodia runs, and when one leaves.
- [e2e-on-a-named-cluster](e2e-on-a-named-cluster.md) — end-to-end tests never run on the current kube context.
- [documentation-site](documentation-site.md) — docs.lodia.io is built from `docs/`.
- [comments-say-what-code-cannot](comments-say-what-code-cannot.md) — what a comment is for, and its length.
- [messages-say-what-to-do](messages-say-what-to-do.md) — what a message says.
- [a-test-is-for-a-fault](a-test-is-for-a-fault.md) — which tests Lodia has, and which it does without.
- [todo-holds-what-waits](todo-holds-what-waits.md) — `todo.md` holds only what waits on a condition.
