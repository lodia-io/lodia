# A tenant's OIDC is Kubernetes' own `JWTAuthenticator`

Decided 2026-11-19.

## Decision

- `spec.apiServer.authentication.jwt` is kube-apiserver's `JWTAuthenticator`, field for field, with bounds on its lists and strings.
- The API server reaches an issuer [through the tenant's nodes](konnectivity.md), or, with `egressSelectorType: controlplane`, from its own pod.
- Lodia adds a rule to each authenticator: a token that maps to a user or a group whose name starts with `system:` or `lodia:` is refused.
- Workloads writes the file only if kube-apiserver of the newest minor that Lodia runs would load it.
  Otherwise `APIServerReady` says `AuthenticationInvalid`, and the file stays as it was.
  If that one would not load either, the API server gets one without any authenticator.
- An edit restarts nothing, since kube-apiserver loads the file again by itself.
  Only an authenticator that names [an issuer left more than a year ago](service-account-issuer.md) restarts the API server, which has to drop that issuer first.

## Why

- Users know upstream's fields, and upstream documents them.
  They are copied and not imported, so that whoever imports Lodia's API module gets neither `k8s.io/apiserver` nor another client-go with it.
- The tenant's administrator, who is [not trusted](who-is-trusted.md), writes the URL that the API server fetches and the expressions that it runs.
  Through the nodes the API server reaches only what that person's pods reach anyway.
  From its own pod it reaches only what [its egress policy](control-plane-pods-locked-down.md) allows.
- An expression can turn a token into any name, `system:masters` included.
- kube-apiserver refuses a bad file while it runs, but does not start on one ([authentication.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubeapiserver/options/authentication.go#L787-L806)).
  So a bad file would strike much later, at the next restart.
  No rule of a schema can compile CEL or read a certificate.

## Rejected

- **kube-apiserver's own flags, or a ConfigMap of the tenant's:** nothing would check the file before it is used.
- **Fields of Lodia's own:** one more dialect for the same file, which always lacks something that upstream has.
- **A copy that a generator writes:** its bounds would still be chosen by hand, and a new field would come in unseen with an update.
- **A check for each minor:** upstream's CEL compiler knows the functions of its own release alone ([compile.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/authentication/cel/compile.go#L75)), so each minor would need a checker of its own.
- **A `controlplane` entry in the egress configuration:** kube-apiserver would send every webhook that has a URL through it, too ([authentication.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/util/webhook/authentication.go#L62-L71)).

## Consequences

- Before its first node a tenant has no way to an issuer through the nodes, but the admin kubeconfig and `KubeconfigRequest`s work.
- One issuer that does not answer holds back every edit of the whole list ([the guide](../guides/oidc.md#when-an-edit-does-not-take-effect)).
- On an older minor, a file that only the newest one understands passes the check, and the API server does not start on it.
  Whoever writes the field answers for that.
- On 1.38 the check is still that of 1.37, until controller-runtime has a release for `k8s.io/apiserver` 0.38.
  What it passes 1.38 loads, since the rules are the same ([v0.37.4](https://github.com/kubernetes/apiserver/blob/v0.37.4/pkg/apis/apiserver/validation/validation.go#L47-L600), [v0.38.0](https://github.com/kubernetes/apiserver/blob/v0.38.0/pkg/apis/apiserver/validation/validation.go#L49-L602)) and 1.38 refuses no expression that 1.37 compiles.
  When an expression runs, 1.38's `cidr()` and `isCIDR()` also take an address with a prefix, such as `192.168.0.1/16`, which 1.37's refuse ([cidr.go](https://github.com/kubernetes/apiserver/blob/v0.38.0/pkg/cel/library/cidr.go#L41-L70)).
  It refuses the one that 1.38 adds, `isMask()` of a CIDR ([base.go](https://github.com/kubernetes/apiserver/blob/v0.38.0/pkg/cel/environment/base.go#L208-L214)).
  What only an older minor understands is refused for every tenant.
- kube-apiserver refuses an authenticator that names one of its own ServiceAccount issuers ([validation.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/apis/apiserver/validation/validation.go#L151-L156)).
  So none can name an issuer that [the tenant signed with in the last year](service-account-issuer.md).
- A new version of `k8s.io/apiserver` that changes the type fails a test until the copy has the field ([the rule](../../.claude/rules/upstream-types.md)).

## Code

- `api/v1alpha1/authentication_types.go` — the copy, held to upstream's type by `internal/authnconfig/drift_test.go`.
- `internal/authnconfig/validate.go` — the check.
- `internal/controller/workloads` — `jwtAuthenticators` in `render.go`, and `refusal` and `validated` in `workloads.go`.
  `TestAJWTEditReloadsAndAnInvalidOneIsNeverWritten` holds them, and `TestStructuredAuthenticationOnKind` the whole way.
