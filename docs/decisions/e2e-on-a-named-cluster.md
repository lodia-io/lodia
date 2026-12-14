# End-to-end tests run only on a cluster named on the command line, never on the current kube context

Decided 2026-10-25.

## Decision

- The suite takes its cluster from `E2E_KUBECONFIG` alone.
  It refuses a kubeconfig with several contexts, and one whose only context has a name that does not start with `kind-lodia-e2e`.
- `make e2e` without that variable makes such a kind cluster and deletes it afterwards.
- The suite also refuses a shell with a `HELM_KUBE*` variable, since Helm [takes those](https://github.com/helm/helm/blob/v4.3.1/pkg/cli/environment.go#L102-L109) over the kubeconfig it is given.
- Once it has its cluster, the suite points `KUBECONFIG` at no file.
  A command that is not given the cluster's kubeconfig then fails, where it would take the current context.
- An envtest sets `UseExistingCluster` to false.
  Where it is unset, [`USE_EXISTING_CLUSTER=true`](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/envtest/server.go#L439-L444) in a shell sends the tests to the current context.
- Controllers and the rules of the schema are tested with envtest.
  What needs a kubelet is tested on kind, with nodes that join with `kubeadm`.
- A nightly test has a workflow of its own.
  On a pull request it runs only when that workflow or the test itself changes.
- The [conformance suite](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/conformance-tests.md) runs every night, and a small part of it on every pull request, in a restored tenant.

## Why

- On 2026-10-20 the tests of an upstream project ran on Segla's production management cluster, because that was the current context.
  So this is a check and not advice.
- A hosted control plane works only if a real kubelet joins it and `logs` and `exec` reach that node.
  No fake shows that.
- Conformance is what the ecosystem itself calls a working Kubernetes.
- A nightly test that ran whenever its code changed would hold up nearly every pull request, and `paths` [decides for the whole workflow](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onpushpull_requestpull_request_targetpathspaths-ignore).

## Rejected

- **A warning in place of the refusal:** a warning is advice.
- **A fake API server for the tenant in the end-to-end tests:** it would miss kubeadm, konnectivity, CoreDNS and kube-proxy, where hosted control planes break.

## Consequences

- CI needs Docker, for kind.
- A release is cut only from a commit at which every nightly has passed ([releases-and-support](releases-and-support.md)).

## Code

- `test/e2e/guard.go` — `RequireNamedCluster`, the refusal, held by `TestRequireNamedCluster`.
- `internal/testenv` — the envtest that most suites share.
- [test/e2e/README.md](../../test/e2e/README.md) — the gates and what each proves.
