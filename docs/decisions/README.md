# Decisions

Why Lodia is built the way it is, for those who work on it.
What it does is in [the docs](../README.md).

## The API

- [one-controlplane-per-cluster](one-controlplane-per-cluster.md) — one `ControlPlane` is a whole cluster; operations are small objects beside it.
- [no-admission-webhooks](no-admission-webhooks.md) — the schema and admission policies check objects, so that an outage of Lodia blocks nothing.
- [metrics-are-part-of-the-api](metrics-are-part-of-the-api.md) — metrics are built from `status`, and change by the API's rules.

## Controllers

- [independent-controllers](independent-controllers.md) — six controllers share one object and meet only through its conditions.
- [tenant-resources-by-inventory](tenant-resources-by-inventory.md) — objects inside a tenant are applied with an inventory and pruned.
- [one-client-for-a-tenant](one-client-for-a-tenant.md) — every request to a tenant goes through `internal/tenantclient`.
- [tenant-clients-speak-http1](tenant-clients-speak-http1.md) — those clients speak HTTP/1.1 with few connections.
- [one-client-for-a-store](one-client-for-a-store.md) — only `internal/objectstore` deletes in a bucket, and only under an object's own prefix.

## The control plane's pods

- [component-per-deployment](component-per-deployment.md) — each component runs in a Deployment of its own.
- [control-plane-pods-locked-down](control-plane-pods-locked-down.md) — Pod Security `restricted`, and egress to named destinations only.
- [scheduler-configuration](scheduler-configuration.md) — kube-scheduler runs with a configuration file of Lodia's.
- [audit](audit.md) — a tenant's audit policy is in its `ControlPlane`, and its events go to a container's log.
- [control-plane-logs](control-plane-logs.md) — the platform's collector ships the logs, by names that Lodia promises.

## etcd and backups

- [dedicated-etcd-by-default](dedicated-etcd-by-default.md) — an etcd for each tenant, run by etcd-druid.
- [etcd-druid-behind-a-seam](etcd-druid-behind-a-seam.md) — only `internal/etcddruid` knows etcd-druid.
- [restore-replaces-the-source](restore-replaces-the-source.md) — a restored `ControlPlane` replaces the `Backup`'s source.

## Networking

- [api-exposure](api-exposure.md) — a shared Gateway by SNI is the default, and pods reach their API through a proxy on each node.
- [nodes-join-with-kubeadm](nodes-join-with-kubeadm.md) — nodes join with plain `kubeadm`.

## Credentials

- [who-is-trusted](who-is-trusted.md) — the platform is trusted, and a tenant's administrator is not.
- [staged-credential-rotation](staged-credential-rotation.md) — a CA for each purpose, so that a routine rotation touches no node.
- [short-lived-kubeconfigs](short-lived-kubeconfigs.md) — people get kubeconfigs that expire.
- [structured-authentication](structured-authentication.md) — OIDC through upstream's own `JWTAuthenticator`.
- [kubelet-client-certificates](kubelet-client-certificates.md) — a platform may approve kubelets' certificates itself.
- [service-account-issuer](service-account-issuer.md) — the issuer names no endpoint, so an address can change.
- [public-discovery](public-discovery.md) — how a cloud can trust a tenant's ServiceAccount tokens.

## Upgrades and outages

- [upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md) — the order of an upgrade, and who waits for a window.
- [rehearse-a-minor-step](rehearse-a-minor-step.md) — a minor upgrade is tried on a copy first.
- [controller-manager-hold](controller-manager-hold.md) — a broken link to the nodes evicts nothing.

## The project

- [project-home](project-home.md) — the name, the license, the module and the API group.
- [releases-and-support](releases-and-support.md) — how a release is built and signed, and what is supported.
- [e2e-on-a-named-cluster](e2e-on-a-named-cluster.md) — end-to-end tests never run on the current kube context.
- [documentation-site](documentation-site.md) — docs.lodia.io is built from `docs/`.
- [todo-holds-what-waits](todo-holds-what-waits.md) — `todo.md` holds only what waits on a condition.
