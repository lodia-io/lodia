# Lodia runs no admission webhooks: validation and defaults live in the CRD schema, and the requester's check in an admission policy

Decided 2026-10-25.
The schema rules, the defaults, the controllers' conditions and the chart's admission policies for `KubeconfigRequest`s, for `CredentialRotation`s, for the delete of a `ControlPlane`, of a `Backup` a restore could use, and of their CRDs, and for the writes of the public discovery's documents are built; the tenant write lock is not, and phase 3 does not build it ([roadmap](../roadmap.md)).

## Decision

- Every validation of a Lodia object is a CEL rule (`x-kubernetes-validations`) or an OpenAPI constraint in the CRD schema: formats, enums, unions ("exactly one of `gateway`, `loadBalancer` and `nodePort`"), immutability (`self == oldSelf`), and transitions such as "the Kubernetes minor never decreases".
- Defaults are schema defaults.
- What a schema cannot check (a `DatastoreClass` that does not exist, a Gateway that lacks a listener) is reported as a condition on the object with a reason, not rejected at admission.
- What a schema cannot see, the requester, is checked in the management cluster by an admission policy the API server evaluates, shipped with the chart: the `ValidatingAdmissionPolicy` `kubeconfigrequests.lodia.io` ([short-lived-kubeconfigs](short-lived-kubeconfigs.md)), and `credentialrotations.lodia.io`, which makes a `CredentialRotation`'s `spec.requestedBy` the requester, who must hold `create` on `controlplanes/credentialrotation` of the `ControlPlane` it names, and refuses a change of its `spec` to anyone who does not hold `update` on it ([field reference](../api/controlplane.md#credentialrotation)).
  So is the delete itself, which a schema cannot see since `object` is null on `DELETE` ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/api/admissionregistration/v1/types.go#L318)): `controlplanes.lodia.io` and `controlplanes-crd.lodia.io` read the confirmation, an annotation, from the stored object ([who-is-trusted](who-is-trusted.md)).
  So are the writes of the public discovery's documents: `discovery-documents.lodia.io-<namespace>` refuses anyone but the operator's ServiceAccount a document in the discovery namespace ([public-discovery](public-discovery.md)).
- Inside a tenant cluster, a write lock (for migration or maintenance) is a `ValidatingAdmissionPolicy` the Tenant controller applies, not a webhook that calls back into the operator.
- `v1alpha1` is the only served and stored version; a later version is added only with a schema that converts with `strategy: None`, or with a conversion webhook as a deliberate, separately decided exception.

## Why

- A webhook with `failurePolicy: Fail` turns an operator outage into an API outage for its objects: nobody can change a cluster while the operator is down, which is exactly when they need to.
  `Ignore` is not better: it silently skips validation.
- CEL in the schema is evaluated by the API server itself, versioned with the CRD and testable with envtest; transition rules and ratcheting cover the cases that used to need a webhook ([Validation rules](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#validation-rules)).
- An admission policy is CEL too, evaluated by the API server with the requester and an `authorizer` at hand ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/staging/src/k8s.io/api/admissionregistration/v1/types.go#L309-L324)); it calls nothing in the operator, so an operator outage stays out of the API path.
- An operator without webhooks needs no serving certificate, no `MutatingWebhookConfiguration` and no special install order; the Helm chart stays plain.

## Rejected

- Validating and mutating webhooks for "richer" checks — the richer checks are cross-object lookups, and a condition explains them better than an admission error.
- A webhook only for defaulting — schema defaults cover it.

## Consequences

- Some invalid states are accepted and then reported: `Ready=False`, reason `DatastoreClassNotFound`.
  Documentation and the CLI show conditions first.
- The CEL cost budget bounds rule complexity; rules are kept per field.
- A later version that converts with `strategy: None` has the schema of `v1alpha1`, since that conversion changes only `apiVersion` ([versioning](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definition-versioning.md#L44-L50)).
  So once `v1alpha1` is frozen its shape is permanent but for additions, unless a conversion webhook is decided as the exception ([one-controlplane-per-cluster](one-controlplane-per-cluster.md#consequences)).
- A management cluster administrator can delete or weaken any policy of the chart, which no policy created through the API, as the chart's are, can protect ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/api/admissionregistration/v1/types.go#L224-L228)); only a policy the API server loads from a manifest can, which 1.37 turns on as a beta ([kube_features.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/features/kube_features.go#L415-L418), [plugin.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/generic/plugin.go#L317-L327)); such an administrator reads every tenant's CA keys anyway.
- An admission policy without its binding, or a binding without its policy, admits everything ([policy_source.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/generic/policy_source.go#L296-L322)), so the controller that relies on one refuses to act while it is not in place ([short-lived-kubeconfigs](short-lived-kubeconfigs.md)).

## Code

- `api/v1alpha1/*_types.go` — every rule and default as a `+kubebuilder:validation` or `+kubebuilder:default` marker; `api/crds/` is generated from them.
- `test/api/validation_test.go` — the envtest table of accepted and rejected manifests.
- `api/policies/` — the admission policies and their bindings, in the API module so that an importer tests against them, and copied into `charts/lodia/files/policies/` by `make generate`; `test/api/policy_test.go` and `test/api/credentialrotationpolicy_test.go` hold them in envtest.
- `charts/lodia/templates/discovery.yaml` — the write policy of the public discovery's documents and its binding, a template since it names the operator's ServiceAccount and the discovery namespace; `test/api/discovery_test.go` renders the chart and holds the policy in envtest clause by clause.
