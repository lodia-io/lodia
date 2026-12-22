# Lodia publishes a tenant's ServiceAccount keys, so that clouds can trust its tokens

Decided 2026-12-06.

## Decision

- A tenant with `serviceAccount.discovery: Public` signs as `<discovery.url>/<its UID>` ([service-account-issuer](service-account-issuer.md)).
  The UID keeps the issuer of a deleted tenant, which a cloud may still trust, from a new one of the same name.
- [The builder](one-controller-builds-a-control-plane.md) writes the two OIDC documents of that issuer into a ConfigMap, in a namespace of their own.
- `lodia-exec discovery` runs there, can read nothing but them and the policy below, and serves them over plain HTTP behind the platform's own proxy.
- An admission policy lets nobody but the operator write those ConfigMaps.
  The server trusts only one that was made at least ten seconds after the policy and its binding.

## Why

- A cloud such as [AWS](https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateOpenIDConnectProvider.html) fetches the keys from the issuer's URL, without any credentials.
  A tenant's API server shows them, by default, only to [the tenant's own ServiceAccounts](https://kubernetes.io/docs/tasks/configure-pod-container/configure-service-account/#service-account-issuer-discovery), and under a CA that no cloud knows.
- Whoever writes a document there can sign in to the clouds as that tenant.
  RBAC alone is too weak for that, since many may write ConfigMaps in every namespace.
- A cloud may keep a document for an hour.
  So not even for a second may the server show one that the policy has not seen.

## Rejected

- **The tenant's API server as the public address:** it would take anonymous requests from the internet.
- **A bucket:** the operator would hold credentials of the cloud, and know one provider's API.
- **The documents in the tenant's namespace:** the server that faces the internet would read ConfigMaps in every namespace.
- **PKI as the writer of the documents, since it has the keys:** the builder chooses the issuer, and a running tenant moves to it only once its documents are served.
- **TLS in the server:** a certificate to load again and a load balancer of its own, where the platform has a proxy.
- **Metrics of the server:** only the operator writes documents, so one that stays refused is a defect of Lodia's, and the log names it.
- **A refusal that holds releases while the documents are not served:** it matters to nobody but the clouds.

## Consequences

- The URL is a part of every published tenant's identity, so it should never change.
  If it does, the server moves at once and each tenant in its own window, and in between the clouds refuse its tokens.
- The documents are written on every pass, also for a tenant that waits for its window: they follow PKI's keys, and restart nothing.
- A tenant changes to its public issuer only once the server has its documents.
  When a quota or a policy that kept them out goes, all tenants that waited restart at once, outside their windows, but for those that also wait for a release.
- The server goes by the age of the policy and its binding, which an edit does not change.
  So either is deleted and made again, never edited.
- A new ServiceAccount key has to be published for an hour before it signs ([tokens-signed-by-a-sidecar](tokens-signed-by-a-sidecar.md)).

## Code

- `internal/controller/workloads/documents.go` — what is written, and when.
- `internal/discovery` — the documents, and which of them may be served, for the builder and the server alike.
- `internal/discoveryserver`, `charts/lodia/templates/discovery.yaml` — the server and the policy.
  `TestTheDiscoveryWritePolicyLeavesTheDocumentsToTheOperator` and `TestADocumentCreatedWithinTheGraceIsNeverServed` hold them.
