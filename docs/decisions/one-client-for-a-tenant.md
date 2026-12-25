# Every request to a tenant goes through one package, which bounds what the answer can do

Decided 2026-11-18.

## Decision

- **Only `internal/tenantclient` builds a client of a tenant's API server.**
  It ends a dial in time, cuts an answer at a size, and sends a request once.
  Health's probes alone stand outside: they look at the status code and read no body.
- **The operator refuses a tenant's kubeconfig that names a file or a program**, so it opens and runs neither.
- **A caller gives each request a deadline, and reads the answer into the fields that it keeps**, never into an API type or `unstructured`.
- **Each controller keeps a client of its own for each tenant**, until the kubeconfig changes or the tenant is gone.
- **Tenant finds the path of a kind in a table, not by discovery.**
- **The Secrets that give access to a tenant are read from memory while their `resourceVersion` stays**, through `internal/secretcache`.

## Why

- [A tenant's administrator is untrusted](who-is-trusted.md), and can put a server of their own in the place of a built-in API group, discovery included.
  Before, three controllers built their clients in three ways: one had no timeout, and two decoded and logged whatever came back.
- client-go sends a request up to ten times more when the answer carries `Retry-After` ([request.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L167)), and the server says how long it waits each time.
  The next pass is retry enough.
- Whoever may write a Secret in a tenant's namespace can change its kubeconfig.
  client-go would read the `tokenFile` in it from the operator's own disk, and send the token to the `server` beside it ([client_config.go](https://github.com/kubernetes/client-go/blob/v0.37.4/tools/clientcmd/client_config.go#L278-L286)).
  The operator's own token reads every Secret of the management cluster.
- Health looks at every tenant every five seconds.
  For 1,000 tenants the operator read Secrets from the management API 833 times a second.
  At rest two Secrets are still read: that of each `ComponentCredential`, every ten minutes, and for each tenant the credentials of its class's bucket, every hour.

## Rejected

- **One client for all controllers:** a tenant that hangs in one of them would hold the connections that the others wait for.
- **Discovery within bounds:** the tenant's server would have a say in the version at which Lodia writes.
- **An informer that holds these Secrets whole:** they would need a label of their own, and every cached read of a Secret would see those alone.

## Consequences

- A pass of Tenant has a minute for all its requests, at rest 44 to 48 reads and no write.
  A tenant behind a Gateway that takes more than about 1.2 seconds for each never gets a whole one.
  Every pass then ends before the last objects, a change of theirs is never applied, and `AddonsApplied` stays True if it was.
  Each object added to the render lowers that bound.
- Tenant's deadlines go by the kind of request: 10 seconds for a read, 40 for a write.
  One webhook may take [30 at most](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/admissionregistration/validation/validation.go#L443-L445), so the API server's verdict on it comes first.
  Those that change an object are called [one after another](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/mutating/dispatcher.go#L127), so several can take longer than [the API server waits](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go#L98-L100).
  Such a write ends without a verdict, and [goes last](tenant-resources-by-inventory.md) in the next pass.
- A copy of a Secret can be as old as the cache.
  That is harmless only for what its writer still honours after replacing it, as the builder does with a certificate, which it renews long before the end.

## Code

- `internal/tenantclient`, `internal/jsonscan` — the client with its bounds, and how an answer is read.
- `internal/secretcache` — the copies.
  A test in `internal/operator` finds every reader of these Secrets behind it.
- `internal/controller/tenant/table.go` — the kinds that Tenant writes.
  `TestAPassSendsTheRequestsTheTimeoutsAreSizedFor` holds the number of requests.
