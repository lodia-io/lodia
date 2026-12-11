# End-to-end tests run only against a cluster named on the command line, and never the current kube context

Decided 2026-10-25.
The refusal, `make e2e`, kubeadm workers, the nightly conformance run and the subset on every pull request are built; upgrade tests come with phase 2's wave 2.

## Decision

- `make e2e` runs against `E2E_KUBECONFIG=<path>`, or creates its own kind cluster (`lodia-e2e-local`, or the name in `E2E_CLUSTER`) and deletes it afterwards.
  The suite refuses to start when the variable is unset, when the kubeconfig has more than one context, when the context name does not start with `kind-lodia-e2e`, or when a `HELM_KUBE*` variable is set, which helm lays over `--kubeconfig` ([environment.go](https://github.com/helm/helm/blob/v4.3.1/pkg/cli/environment.go#L102-L109)).
- Unit tests use fakes; controller tests use envtest (a real API server and etcd, no kubelet, so no garbage collection) for every controller and every CEL rule; e2e uses kind with real `kubeadm join` workers, written with `sigs.k8s.io/e2e-framework`, whose configuration takes an explicit kubeconfig and context ([e2e-framework](https://github.com/kubernetes-sigs/e2e-framework)).
  The guard is ours: neither the kubebuilder scaffold nor the framework checks that the context is a kind cluster.
- Upgrades are tested by bumping `spec.version` across kind node images (1.35 → 1.36 → 1.37) with workers one minor behind, inside the skew policy; kind itself does not upgrade a cluster ([version skew policy](https://kubernetes.io/releases/version-skew-policy/)).
- The Kubernetes conformance suite runs through hydrophone: the full `--conformance` run nightly ([hydrophone flags](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/docs/flags-cli-ref.md), [conformance tests](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/conformance-tests.md)), against a tenant cluster with two joined workers; and on every pull request a focused subset, the smoke of the restore gate, against a `ControlPlane` restored from a `Backup` of another, once it is released and a node has joined ([restore-replaces-the-source](restore-replaces-the-source.md)).
  A release is cut only from a commit at which every nightly passed, not only the conformance run ([releases-and-support](releases-and-support.md)).
- `go test ./...` from the repository root runs unit and envtest tests only; e2e lives under `test/e2e` behind a build tag.
- A nightly test has a workflow of its own, which runs every night, on demand, and on a pull request only when the workflow or the test changes, since `paths` decides for a whole workflow ([workflow syntax](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onpushpull_requestpull_request_targetpathspaths-ignore)).
  Code a nightly test exercises is covered before a merge by the jobs of `ci.yml`: envtest in `verify`, the gates in `e2e` and `e2e-ha`.

## Why

- A test suite that reads the current kube context will one day run against production: Segla hit exactly this on 2026-10-20, when an upstream project's e2e suite (`UseExistingCluster`) ran against the production management cluster because it was the current context.
  The rule is a check, not advice.
- A hosted control plane is only correct if a real kubelet joins it, a pod runs, and `kubectl logs` and `exec` reach the node through the tunnel; no fake covers that.
  Conformance is the ecosystem's own definition of "a working Kubernetes".
- A nightly test that runs on every pull request touching the code it exercises is no longer nightly, and holds each such pull request up for its length.

## Rejected

- `UseExistingCluster` with a warning — a warning is advice.
- Mocking the tenant API server in e2e — misses kubeadm, konnectivity, CoreDNS and kube-proxy, which is where hosted control planes break.

## Consequences

- CI needs Docker (kind) and about 20 minutes for the e2e gate; conformance is nightly, not per change.
- The e2e harness is a product of its own: `test/e2e/README.md` documents how to run one scenario locally against a named kind cluster.

## Code

- `test/e2e/guard.go` — `RequireNamedCluster`, the refusal; `TestRequireNamedCluster` in `guard_test.go` holds it.
- `test/e2e/suite_test.go` — the suite, behind the `e2e` build tag; before any test it builds the images with ko into the kind cluster and installs the chart with them, after what another build tag sets up first.
- `test/e2e/testdata/values.yaml` — the chart values the suite installs with beyond the images: `network.storeEgress` for the S3 stores the tests run in the cluster, `network.apiServerEgress` for the OIDC issuer the structured authentication test runs in it, and `discovery.url`, so that every suite runs the operator and the chart with the public discovery on.
- `test/e2e/dump.go` — `Dump`, the cluster's objects but Secrets (credentials, and Helm's release records) and CustomResourceDefinitions, its events and the logs of its containers, and the consoles and journals of the containers the suite started; `failure_test.go` calls it at the first step or setup func of the environment that fails and, from the start of the process, four minutes before go test's `-timeout`, into the directory `E2E_DUMPS` names, which `make` puts under the artifacts every e2e job uploads.
- `test/e2e/operator_test.go` — the operator from the chart: Available, a running replica holding the leader lease, its pod admitted where Pod Security `restricted` is enforced.
- `test/e2e/gate_test.go` — the phase 1 gate: a container of kind's node image joins a `ControlPlane` with `kubeadm join`, and the suite removes the containers it started when it ends, pass or fail.
- `test/e2e/egress_test.go` — in the phase 1 gate, each kind of control plane pod dials from an ephemeral agnhost container what its NetworkPolicy admits and what it drops.
- `test/e2e/conformance_test.go` — the nightly run, behind the `conformance` build tag with `e2e`: a tenant of the gate's shape with two joined nodes, the idle control plane's CPU and memory, then the conformance suite through hydrophone, then each container's peak memory beside its idle figure.
- `.github/workflows/nightly.yml` — runs it every night, on demand, and on a pull request that changes the workflow or the test.
- `test/e2e/ha_test.go` — gate G2, behind the `ha` build tag with `e2e`: a highly available tenant on a kind cluster with three zoned workers, `testdata/kind-ha.yaml`, loses an API server pod, then the etcd leader's pod.
  The `e2e-ha` job of `.github/workflows/ci.yml` runs it on every pull request.
- `test/e2e/ha_nightly_test.go` — on the same cluster shape, `highAvailability` removed from a formed tenant and added back; `.github/workflows/nightly-ha.yml` runs it every night, on demand, and on a pull request that changes the workflow or the test.
- `test/e2e/gateway_test.go` — the gateway gate, behind the `gateway` build tag with `e2e`: the Gateway API's CRDs, Envoy Gateway and a DNS container set up before the chart, tenants behind the Gateway by SNI, a node joined by hostname, pods reaching their API through `apiserver-proxy`, one owner per hostname.
  The `e2e-gateway` job of `.github/workflows/ci.yml` runs it on every pull request.
- `test/e2e/discovery_test.go` — a running tenant's ServiceAccount issuer made public behind an `HTTPRoute` of Envoy Gateway, in the gate's build tag and its `make` target, which runs both.
- `test/e2e/gateway_nightly_test.go` — G6 and the conformance suite behind the Gateway, in the gate's build tag and `.github/workflows/nightly-gateway.yml`; `test/g6client` measures the three paths.
- `test/e2e/loadbalancer_test.go` — the loadBalancer gate, behind the `loadbalancer` build tag with `e2e`: MetalLB and a DNS container set up before the chart, four tenants behind it at an IP `host`, at a name and at a discovered host name, each with a joined node and a pod reaching its API.
  The `e2e-loadbalancer` job of `.github/workflows/ci.yml` runs it on every pull request.
- `test/e2e/hold_test.go` — gate G4, behind the `hold` build tag with `e2e`, on the same cluster shape and behind the Gateway: both nodes of a highly available tenant cut off for 10 minutes, then one of them; `.github/workflows/nightly-hold.yml` runs it every night, on demand, and on a pull request that changes the workflow or the test.
- `test/e2e/etcddruid_nightly_test.go` — in the `maintenance` build tag, etcd-druid upgraded across a patch under a tenant held outside its window; `.github/workflows/nightly-etcd-druid.yml` runs it every night, on demand, and on a pull request that changes the workflow or the test.
- `test/e2e/restore_nightly_test.go` — in the `restore` build tag, a one-member tenant that loses its volume restored from the store through delta snapshots; `.github/workflows/nightly-restore.yml` runs it every night, on demand, and on a pull request that changes the workflow or the test.
- `test/e2e/rotation_nightly_test.go` — behind the `rotation` build tag with `e2e`, a client CA rotation with no grace under a tenant with two nodes, a pod calling with its ServiceAccount token and an exec opened with the old admin kubeconfig, then in the same tenant a request CA rotation with no grace under an exec opened with a `KubeconfigRequest`'s kubeconfig; `.github/workflows/nightly-rotation.yml` runs it every night, on demand, and on a pull request that changes the workflow or the test.
- `test/e2e/compaction_test.go` — in the `restore` build tag, etcd-druid's compaction Job reaching the store and the management API server through its NetworkPolicy; the `e2e-restore` job of `.github/workflows/ci.yml` runs it on every pull request.
- `Makefile` — the `e2e`, `e2e-ha`, `e2e-restore`, `e2e-gateway`, `e2e-gateway-g6`, `e2e-loadbalancer`, `e2e-hold`, `e2e-upgrade`, `e2e-upgrade-ha`, `e2e-maintenance`, `e2e-rotation`, `conformance` and `conformance-gateway` targets.
