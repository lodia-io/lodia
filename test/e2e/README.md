# End-to-end tests

The suite runs only against a kind cluster whose kubeconfig is named on the command line, in `E2E_KUBECONFIG` ([decision](../../docs/decisions/e2e-on-a-named-cluster.md)).

`make e2e` creates the kind cluster `lodia-e2e-local` (`E2E_CLUSTER` changes the name), runs the suite against it and deletes it.
Its kubeconfig and the test's artifacts are in `work/e2e/<cluster>`, so two runs of one checkout under different `E2E_CLUSTER`s share no kubeconfig.

To keep a cluster between runs:

```sh
mkdir -p work/e2e
go tool kind create cluster --name lodia-e2e-dev --kubeconfig work/e2e/dev.kubeconfig
E2E_KUBECONFIG=work/e2e/dev.kubeconfig make e2e
E2E_KUBECONFIG=$PWD/work/e2e/dev.kubeconfig go test -tags e2e -count=1 ./test/e2e/... -run TestExamplesOnAKindCluster
go tool kind delete cluster --name lodia-e2e-dev --kubeconfig work/e2e/dev.kubeconfig
```

`--kubeconfig` makes kind write that file alone and leave `~/.kube/config` untouched.
`go test` runs in the package directory, so it needs an absolute `E2E_KUBECONFIG`; `make e2e` resolves a relative one, and runs `go test -v` so that each scenario's lines are in the log.

Before the first test, the suite installs Lodia as a user does, and needs Docker, running, and `helm` on the `PATH` for it, which `make` checks before it creates a cluster: it builds `cmd/lodia`, `cmd/lodia-signer` and `cmd/lodia-tunnel` with ko straight into the kind cluster (`KO_DOCKER_REPO=kind.local`, as the hard way does, and `VERSION` from `git describe --tags --match 'v[0-9]*' --always --dirty`), then runs `helm dependency build` and installs [`charts/lodia`](../../charts/lodia) into `lodia-system` with those three images, `metrics.service.enabled=true` and the values of [`testdata/values.yaml`](testdata/values.yaml), whose `network.storeEgress` admits etcd's pods to the S3 stores the tests run in `lodia-e2e-s3` and `lodia-e2e-s3-versioned`, on their pods' port 7070, which public networks leave out.
The chart brings the CRDs and etcd-druid v0.39.2, its dependency; the operator runs in the cluster under the chart's RBAC, and every test asserts against it.
The suite leaves the chart installed.

- `TestDatastoreOnKind`: PKI issues the etcd certificate generations, and generation 2 is the one it issues under the same CA once a member Secret of generation 1 is deleted, the roll a tenant sees in production.
- `TestOperatorFromTheChart`: the operator's Deployment is Available, a running replica holds the leader Lease `lodia.io`, and a namespace that enforces Pod Security `restricted` admits the operator's pod in a dry run.
- `TestExamplesOnAKindCluster`: the CRDs the chart installed accept every example in [`docs/examples`](../../docs/examples/), created once the admission policy of `CredentialRotation`s and its binding are older than PKI's 10 s grace, and PKI starts the example's rotation of `prod-eu`'s client CA: it reads `Preparing` within 2 minutes.
  The teardown deletes the examples; the rotation ends with its `ControlPlane`.
- `TestAPIServerOnKind`: a `ControlPlane` in `nodePort` mode reports `APIServerReady=True`: a real kube-apiserver, controller manager and scheduler on PKI's certificates and the Datastore's etcd, each as 65532 on a read-only root, and a namespace that enforces Pod Security `restricted` admits each of the three pods in a dry run.
- `TestPhase1Gate`: the per-pull-request part of the [phase 1 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-1--walking-skeleton).
  A `ControlPlane` in `nodePort` mode, at the version of kind's default node image, turns `Ready` under 90 seconds from its creation.
  The suite logs each stage on the way, one line each, in the order of the times their objects record: each condition's last transition, each control plane pod's creation and readiness, the start of the `etcd` container, and etcd-druid's `Ready` condition on the `Etcd`.
  Its `status.target.operatorRevision` is that `VERSION` and a digest.
  Then [gate G7](#gate-g7-the-leaders-metrics) reads the operator's metrics and the event of the tenant's `Ready`.
  Anonymous requests reach the health paths and `cluster-info` and nothing else: `/version`, which RBAC grants unauthenticated users ([policy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go#L383-L388), [binding](https://github.com/kubernetes/kubernetes/blob/v1.37.0/plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go#L723)), answers 401.
  The tenant's administrator, in `lodia:cluster-admins`, bound to `cluster-admin`, which admits every verb on every non-resource URL ([policy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go#L340-L343)), gets 404 for `PUT /debug/flags/v` and `GET /debug/pprof/`, so a 403 cannot stand for the 404: kube-apiserver runs with `--profiling=false`, which leaves those handlers out ([config.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/config.go#L1122-L1146)).
  A node joins (below) and turns `Ready`.
  A ServiceAccount that may only create and get `KubeconfigRequest`s gets a kubeconfig in its own name, which is refused the nodes list, and is refused another user's name, `ClusterAdmin` and `View`, each with the permission it lacks in the message; with `create` on `controlplanes/adminkubeconfig` for the `ControlPlane` it gets a `ClusterAdmin` kubeconfig that lists the node, with `controlplanes/viewerkubeconfig` a `View` one, the user `lodia:viewer:<username>`, that lists pods and the node and is refused Secrets and `pods/exec`, and with `controlplanes/userkubeconfig` one in another user's name ([short-lived-kubeconfigs](../../docs/decisions/short-lived-kubeconfigs.md)).
  Once the chart's policy binding is deleted and created again, a request created within the operator's 10 s grace of it is `PolicyNotEnforced` and holds no kubeconfig, and one created after the grace is answered.
  A pod of agnhost, pinned by digest, runs on the node, and its logs, an `exec` and a port-forward reach it through the konnectivity tunnel: before the three and after each, the suite reads konnectivity-server's dial count, the count of its `konnectivity_network_proxy_server_dial_duration_seconds` histogram, observed once per established dial ([metrics.go](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.0/pkg/server/metrics/metrics.go#L76-L85), [server.go](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.0/pkg/server/server.go#L1067)), on its health port, 8134 ([server.go](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.0/cmd/server/app/server.go#L585)), through a port-forward to the API server pod, and wants each call to add one dial.
  `exec` runs twice, over client-go's SPDY transport and over WebSocket, kubectl's default; the port-forward uses SPDY, and kubectl's WebSocket port-forward reaches the kubelet through the same transport and tunnel ([exec](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/registry/core/pod/rest/subresources.go#L208-L230), [port-forward](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/registry/core/pod/rest/subresources.go#L293-L306)), so the dial count covers it too.
  The control plane's pods then reach what their NetworkPolicies admit and nothing else, on kindnetd's policies ([control-plane-pods-locked-down](../../docs/decisions/control-plane-pods-locked-down.md)): an ephemeral container of agnhost, as 65532 under the pod's context, runs `agnhost connect`, whose `TIMEOUT` is a dial the policy dropped and whose connection or `REFUSED` one it admitted.
  The API server is refused the management cluster's node on 6443, the joined node's kubelet, the kind network's gateway on 6443, a private address that is no node, and CoreDNS's metrics port, and admitted `1.1.1.1:443` and `kube-dns.kube-system` on 53; an etcd member is admitted the management cluster's node and the gateway on 6443, a management API port, and refused the joined node's kubelet; the controller manager is refused `1.1.1.1:443` and admitted its API Service.
  An API server rollout then loses no request, from outside the tenant, from inside it, or through its tunnel: three loops of [`test/apiloop`](../apiloop) run through a rollout that a new `apiServer.extraArgs` entry starts, one in a pod in the management cluster that dials `status.endpoint.apiServer`, one in a pod on the joined node that dials `https://kubernetes.default`, and the write loop, in a second pod in the management cluster that dials `status.endpoint.apiServer`.
  The suite builds the loop with ko as it builds the operator, and copies its image from a node of the kind cluster into the joined node's containerd with `ctr`.
  The two read loops read the tenant's `kubernetes` EndpointSlice ten times a second on new connections and ten times a second on reused ones, with plain HTTP clients that give up after 5 seconds.
  The write loop sends, at the same rates, a merge patch of the ConfigMap `apiloop-write/apiloop` with the data the suite created it with, so no request changes it: kube-apiserver runs the validating webhooks on the patched object ([store.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/registry/generic/registry/store.go#L837-L843)) and its storage then writes nothing, since the object is what etcd holds ([store.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/storage/etcd3/store.go#L562-L575)).
  Every write of a ConfigMap in that namespace goes through a `failurePolicy: Fail` validating webhook: agnhost's `webhook`, pinned by digest as `web` is, on the joined node behind a Service, with a serving pair the test makes, whose `/configmaps` allows every ConfigMap but one with a key the loop does not write ([configmap.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/images/agnhost/webhook/configmap.go#L36-L74)).
  kube-apiserver reaches the Service through konnectivity's `cluster` egress, so every write needs a tunnel from the serving replica's konnectivity-server to an agent.
  They follow an answer's `Retry-After` once, as client-go does ([with_retry.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/with_retry.go#L308-L318)), which a draining API server sends ([waitgroup.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/server/filters/waitgroup.go#L79-L96)).
  They retry nothing else, since client-go would also retry a GET whose connection broke, which hides a lost request ([request.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L1066-L1078)).
  Each loop prints each failure, numbered, and, every second, its counts.
  Between the counts before the change and the first each loop reports more than 6 seconds after the old pod is gone, past the 5 seconds a request may take, the suite wants no request failed, no answer with an empty slice, and answers to at least 95% of the requests the rate sends, and it logs how many followed a `Retry-After`.
  After the rollout it reads the log of the init container `konnectivity-gate` of each new API server pod and logs the gate's exit, its reason, its counts and the seconds it held kube-apiserver; with the one node, the reason must be the agents, not the deadline.
  Disabling `addons.coreDNS` removes CoreDNS's objects from the tenant and from the inventory, and enabling it brings them back.
  Deleting the `ControlPlane` without `lodia.io/deletion-confirmed` is refused as `Forbidden`, with the `annotate` command in its message, and the tenant stays `Ready` ([who-is-trusted](../../docs/decisions/who-is-trusted.md)); every delete of a `ControlPlane` in the suite confirms first, through `deleteControlPlane`.
  Deleting the `ControlPlane` leaves in its namespace, of every namespaced kind the API server serves, Events aside, which outlive their objects, only the etcd's claim, which the class's `Retain` keeps, and what every namespace holds: the ConfigMap `kube-root-ca.crt` and the ServiceAccount `default`.

The suite reaches the tenant's API server through `status.endpoint`, as `<cp>-admin-kubeconfig`, whose server it is, and, as the platform, creates a bootstrap token Secret there ([nodes-join-with-kubeadm](../../docs/decisions/nodes-join-with-kubeadm.md)).
That address is a kind node's on the docker network `kind`, so the suite runs where that network is routable, as on GitHub's Linux runners.
It port-forwards to a pod only for what no Service serves from that pod alone: konnectivity-server's health port, the tenant's pod `web`, and each operator replica's metrics, which the Service `lodia-metrics` spreads over both.
Each connection to a forwarded address gets a port-forward of its own: client-go ends a port-forward, with every connection through it, on the first forwarding error ([portforward.go](https://github.com/kubernetes/client-go/blob/v0.37.1/tools/portforward/portforward.go#L545-L550)), and an exec's connection meets one when the API server has closed it before the client's last write (`write: broken pipe`).

The suite starts a container of kind's node image, `<cluster>-tenant-node-1`, on the docker network `kind`, waits for its entrypoint to report the boot as kind does ([cgroups.go](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/cluster/internal/providers/common/cgroups.go#L33-L47)), and runs `kubeadm join <status.endpoint.apiServer> --token … --discovery-token-ca-cert-hash sha256:…` in it.
`--patches` names [`testdata/kubeadm-patches`](testdata/kubeadm-patches), whose `kubeletconfiguration` patch, the node's own configuration over the cluster's ([patches](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/setup/production-environment/tools/kubeadm/control-plane-flags.md?plain=1#L185-L205), [--patches](https://github.com/kubernetes/kubernetes/blob/v1.37.0/cmd/kubeadm/app/cmd/options/generic.go#L104-L114)), carries the kubelet settings kind gives its nodes ([config.go](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/cluster/internal/kubeadm/config.go#L596-L615)), and the `ControlPlane` sets `addons.kubeProxy.conntrack.maxPerCore: 0`.
`--ignore-preflight-errors` names the one check a container fails, `SystemVerification`: on GitHub's runners it finds the host kernel's configuration in none of the places it looks, and `modprobe configs` fails ([kernel_validator.go](https://github.com/kubernetes/system-validators/blob/v1.12.1/validators/kernel_validator.go#L191-L245), the version kubeadm v1.37.0 uses).
Ignoring it skips kubeadm's OS and cgroups validators too, which run under the same name; a check's name is the finest grain kubeadm ignores by ([checks.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/cmd/kubeadm/app/preflight/checks.go#L573-L588), [checks_linux.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/cmd/kubeadm/app/preflight/checks_linux.go#L48-L54)).
The CNI is kindnet from the node image's manifest, with the tenant's pod range.
Each container the suite starts, a node or the DNS container, carries the label `io.lodia.e2e.cluster=<cluster>`.
The suite removes the containers of its cluster by that label when it ends, pass or fail, and each node before it starts it; every `make` target that creates a cluster removes them by the label as well, since a `go test` timeout or a panic never reaches the suite's end.

Where `E2E_DUMPS` names a directory, which every `make` target that creates a cluster sets to `work/e2e/<cluster>/_artifacts/dumps`, the suite dumps the cluster into a directory of it, each once per run and in place of the directory of the same name an earlier run left:
- `failure`, at the first step that fails, before the teardown of its feature deletes what the failure left, or at the first setup func of the environment that fails (a ko build, the chart's install, the Envoy Gateway or MetalLB install of the build tags that set them up), before the removal of the containers;
- `timeout`, four minutes before go test's `-timeout`, counted from the start of the process, so a setup that runs into it is dumped too; the timeout kills the process with no chance to dump after it.

A dump holds every object of the cluster but Secrets, which hold credentials and, by default, Helm's release records ([storage backends](https://helm.sh/docs/topics/advanced/#storage-backends)), and CustomResourceDefinitions, events included, as YAML under `objects/`; the log of every container, and the previous one of a restarted container, under `logs/<namespace>/<pod>/`; and the console and the journal of each container the suite started, under `containers/`.
Every e2e job of the workflows uploads `work/e2e/lodia-e2e-local/_artifacts/` under `if: always()`.

`make e2e` gives the suite 30 minutes.

## Structured authentication with an issuer inside the tenant and one beside the platform

`TestStructuredAuthenticationOnKind` checks the structured authentication item of the [phase 3 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-3--released-hardened-ahead) ([structured-authentication](../../docs/decisions/structured-authentication.md)).
A `ControlPlane` in `nodePort` mode, as the phase 1 gate's, names in `apiServer.authentication.jwt` the issuer `https://oidcissuer.oidcissuer.svc/first`, with a claim rule, the username, groups, `uid` and an extra key mapped by CEL, and a user rule, the issuer `…/verbatim`, whose `sub` and `groups` claims map to the username and groups as they are, and on `egressSelectorType: controlplane` the issuer `https://oidcissuer.lodia-e2e-oidc.svc/platform`, whose `sub` maps under the prefix `platform:`.
Before the tenant, [`test/oidcissuer`](../oidcissuer), built with ko into the kind cluster, serves that last issuer from a Deployment and a Service in the management cluster's namespace `lodia-e2e-oidc`, which the suite's chart values admit in `network.apiServerEgress` by its pods' labels on their port 8443, not the Service's 443, since an engine that checks a rule after kube-proxy's rewrite sees the pod's port.
Once the `ControlPlane` is `Ready`, and before any node joins, so with no agent connected, a token of it logs in as `platform:carol`: kube-apiserver dials that issuer from its own pod and resolves its name through the management cluster's DNS.
Then a node joins, and `test/oidcissuer`, copied into the node as `test/apiloop` is, serves on it the discovery documents and keys of three issuers, `first`, `second` and `verbatim`, over TLS from a CA the test makes, from a Deployment and a Service in the tenant; the keys are the test's.
kube-apiserver reaches the tenant's issuer through the `cluster` egress, konnectivity, and the agent resolves the Service's name through the tenant's CoreDNS.
A token the test signs logs in through `status.endpoint.apiServer` as the user its claims map to, by `SelfSubjectReview`, and the two rules refuse a token each.
A token of `verbatim` logs in as `bob` in `dev`, and Lodia's reserved names refuse the tokens mapped to the usernames `system:admin` and `lodia:user:alice` and to the groups `system:masters` and `lodia:cluster-admins`.
Then the spec moves to the second issuer, and the test waits, logging how long, until the second's token logs in and the first's does not.
It wants no API server pod replaced or restarted, the Deployment's `lodia.io/restart-hash` as it was, and every replica's `apiserver_authentication_config_controller_last_config_info` to carry the SHA-256 of the ConfigMap's data, read on each pod through a port-forward to its port 6443 with the admin kubeconfig's certificate.

## Audit

`TestAuditOnKind` checks a tenant's audit ([audit](../../docs/decisions/audit.md)).
A `ControlPlane` in `nodePort` mode, as the phase 1 gate's, records ConfigMaps at `Metadata` and nothing else; once it is `Ready`, a ConfigMap created through `status.endpoint.apiServer` must show as the event of its creation, at `Metadata`, in the log of the container `audit` of an API server pod, read through the management cluster's pod log API, every line of which must be an event.
Then the policy moves to `RequestResponse`, and the test waits, logging how long, until every API server pod is new and the `ControlPlane` is `Ready` at the edit's generation; the next ConfigMap's event must carry its request at `RequestResponse`, and the new pod's copier must have written no gap record.

## Gate G7: the leader's metrics

G7 checks the metrics item of the [phase 2 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production) ([metrics-are-part-of-the-api](../../docs/decisions/metrics-are-part-of-the-api.md)), as a step of `TestPhase1Gate` right after its tenant turns `Ready`.
The kind cluster runs no prometheus-operator, so G7 checks the filter, the token and the leader, and `make chart` the ServiceMonitor.

The test binds a ServiceAccount of its own to a ClusterRole with `get` on the non-resource URL `/metrics` and takes its token by TokenRequest, as a Prometheus's token is bound ([Scraping the operator](../../docs/operate/monitor.md)); it also takes a token of the namespace's `default` ServiceAccount, which holds no such rule.
Then, for up to 2 minutes, it reads the holder of the Lease `lodia.io`, port-forwards to each pod the Service `lodia-metrics` lists as ready, on the port the Service names `metrics`, and reads the Lease again.
It wants:

1. two pods, each answering 401 without a token, 403 to the `default` ServiceAccount's token and 200 to the test's own, controller-runtime's filter ([filters.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/metrics/filters/filters.go#L103-L135));
2. the same holder at both reads of the Lease, a pod among the two, whose name starts its identity ([leader_election.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/leaderelection/leader_election.go#L93-L97));
3. that pod, the leader, serving `leader_election_master_status{name="lodia.io"} 1` and, for the tenant, `lodia_controlplane_condition{type="Ready",status="True"} 1`, `lodia_controlplane_datastore_has_leader 1` and a `lodia_controlplane_datastore_db_size_bytes` above 0;
4. the other, the standby, serving no `lodia_` series and `leader_election_master_status{name="lodia.io"} 0`.

Any miss fails that attempt and the next starts 2 seconds later: a Lease handed over between the reads, a sample not served yet, a port-forward that drops, or a pod the Service does not list as ready.
The etcd's first sample is served within 65 seconds of the `Etcd` forming, which comes before `Ready`, so the step adds up to about a minute to the job.
Then, for up to 2 minutes, it wants an event regarding the tenant, by its UID, with `action` `Ready`, `reason` `Ready`, type `Normal` and `reportingController` `lodia.io/lifecycle`: the tenant's turn to `Ready` ([metrics-are-part-of-the-api](../../docs/decisions/metrics-are-part-of-the-api.md)).

## Gate G1: a minor upgrade

`TestMinorUpgradeGate` checks the minor upgrade of [gate G1](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production) under the three loops of the phase 1 gate.
It sits behind the build tag `upgrade` with `e2e`, and `make e2e-upgrade` runs it on a kind cluster of its own as `make e2e-restore` runs G3; the `e2e-upgrade` job of [`ci.yml`](../../.github/workflows/ci.yml) runs that on every pull request.
It reuses G3's versitygw store ([Gate G3](#gate-g3-a-backup-and-a-restore)) for the class `e2e-upgrade`, and needs nothing else of G3.

A `ControlPlane` at v1.36.4 with `apiServer.featureGates` `APIServerTracing: true`, a gate 1.37 removed, turns `Ready`, a container of the kind node image `v1.36.4`, by digest, joins it, and a pod runs on it.
kube-proxy's and CoreDNS's images of v1.37.1 are pulled into the node, and the three loops and two watches, of the `ControlPlane` and of the namespace's Deployments, and a watch of every key of the tenant's etcd, through etcd-druid's client certificate, start before `spec.version` moves to v1.37.1:

1. The edit stands `Failed` at `Rehearsal`, `Rehearsed` `APIServerFailed` naming the gate ([rehearse-a-minor-step](../../docs/decisions/rehearse-a-minor-step.md)), with the API server's Deployment, its pods and `status.components.apiServer.version` as they were, the target at v1.36.4, no pre-upgrade `Backup` and no copy left.
2. The gate's removal rolls the API server at v1.36.4, and each new pod's `konnectivity-gate` logs its exit on the agents, as in the phase 1 gate; `Rehearsed` turns `Passed`, and the `Backup` of 1.37 turns `Completed` with `status.kubernetesVersion` v1.36.4, no owner reference, before the target moves; no copy is left, and the tenant holds no identity Lease of kube-apiserver with the copy's host name.
3. While the API server reports v1.37.1 and the addons still the old minor, each new pod's `konnectivity-gate` logs its exit on the agents, which have reached the new konnectivity-server before its kube-apiserver started, and `logs` and `exec` reach the pod; the tenant's `konnectivity-agent` image is still v1.36's after them.
4. The upgrade ends: `status.kubernetes.version` v1.37.1, no `upgrade`, `Progressing` False, `Idle`, `Ready` True, the tenant's kube-proxy at v1.37.1, the node kept at v1.36.4 and reported as outdated.

The test wants the two watches to have seen the three Deployments and never the controller manager or the scheduler newer than the API server, in `status.components` or, in their images, than what `status.components.apiServer.version` reports, nor `status.addons` newer than the oldest component; and between the counts before the edit and counts each loop reports later than the end, no request failed, none found the `kubernetes` slice empty, and answers to at least 95% of the requests sent.
While each copy runs the tenant's etcd sees no write of a bootstrap role or an APIService, which a copy of a newer minor writes at its start, and the test logs the keys it saw written by prefix, and each copy's creation, readiness and removal.
The test does not ask `Ready` to stay `True` through the upgrade, and logs each change of it instead.

## Nightly: the chain and a highly available upgrade

[`nightly-upgrade.yml`](../../.github/workflows/nightly-upgrade.yml) runs two tests under the same tag every night, on demand, and on a pull request that changes the workflow, `test/e2e/upgrade_nightly_test.go` or `test/e2e/maintenance_nightly_test.go`, and the [fleet limit](#nightly-the-fleet-limit) beside them.
Each is a job of its own, with its own kind cluster.

`TestMinorUpgradeChain` (`make e2e-upgrade E2E_UPGRADE_TEST=TestMinorUpgradeChain`) takes a tenant from v1.35.8 to v1.37.1, the table's `Latest` of 1.36 between them: a `Backup` of each minor completes before the target moves, a kind node of v1.35.8 joins at the first minor, one of v1.36.4 after the first step, and one of v1.37.0 at the end, and the first two keep their kubelets.

`TestHighAvailabilityUpgrade` (`make e2e-upgrade-ha`, on the cluster shape of G2) is G1's edit on a tenant with `failureTolerance: Zone`, under the three loops; once the upgrade ends each new API server pod's `konnectivity-gate` logs its exit on the agents.

## Gate G5: an operator upgrade in windows

`TestOperatorUpgradeInWindows` checks the window item of the [phase 2 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production) ([upgrades-and-maintenance-windows](../../docs/decisions/upgrades-and-maintenance-windows.md)).
It sits behind the build tag `maintenance` with `e2e`, and `make e2e-maintenance` runs it on a kind cluster of its own; the `e2e-maintenance` job of [`ci.yml`](../../.github/workflows/ci.yml) runs that on every pull request.

Three `ControlPlane`s in `nodePort` mode, with windows in UTC around the time the test starts: `open` from two hours before to two hours after, `closed` from four hours after to five, and `anytime` with none, so that every edge is at least an hour away.
Once each is `Ready` and `Idle`, every part reporting the suite's operator revision A, the test records `closed`'s Deployment generations, pod UIDs, `Etcd` generation and `lodia.io/operator-revision`, revision A, and the resourceVersions of its inventory and of the ClusterRole `kubeadm:get-nodes` inside the tenant, and a watch of every `ControlPlane` records each status of the three from then on.

1. The suite builds the operator again under its `VERSION` with `-b`, from a copy of the tree with [`testdata/build-b.patch`](testdata/build-b.patch) applied, and fails if it no longer applies: B's Datastore renders the annotation `lodia.io/e2e-build` on the `Etcd`'s client Service, and B's Tenant puts it on the ClusterRole `kubeadm:get-nodes` in the tenant.
   It builds the signer under the tag `e2e-b`, since ko builds reproducibly and the same signer built again is the same image; the chart upgrades to both with `--reuse-values`, and a running replica of build B takes the Lease `lodia.io`.
2. Within 3 minutes of that, `open` and `anytime` report revision B, `B`'s `VERSION` and a digest, in every `components.*`, `addons` and `datastore`, their API server's template runs signer B, they were seen `Maintaining` and are `Idle`, and their `Etcd` and that ClusterRole carry B's annotation.
3. `closed` is `WaitingForWindow`, `target.scheduleTime` its window's start, its revision A and every part reporting revision A, from its first such status on and for 2 more minutes, and nothing recorded of it changed; no status of the three was seen with `Ready` other than True.
4. An edit of `closed`'s `addons.coreDNS.replicas` grants it revision B within 30 seconds, and its API server rolls to signer B, while it was never seen `Maintaining` by a watch that stayed unbroken.

## Nightly: the fleet limit

`TestFleetLimitInQueueOrder` (`make e2e-maintenance E2E_MAINTENANCE_TEST=TestFleetLimitInQueueOrder`), in the same build tag, runs in [`nightly-upgrade.yml`](../../.github/workflows/nightly-upgrade.yml) as a job of its own.
Four `ControlPlane`s without a window turn `Ready`; the chart upgrades to build B, as in G5, with `fleet.maxConcurrentRollouts` 1.
The test wants all four at revision B and `Idle` within 20 minutes, the watch of every `ControlPlane` unbroken, and over the statuses it delivered, in the order they were written: never two holding a slot at once, `status.maintenance.slotAcquireTime` present, none `MaintenanceFailed`, one slot granted to each, and each grant to the first, by `target.scheduleTime`, namespace and name, of the tenants then waiting, a tenant waiting while its `target.scheduleTime` is present and at or before the time the watch delivered its status.
The first grant finds none waiting: tenants without a window become eligible in their first passes, and the first to reach the semaphore takes the slot.
A later grant finds none waiting only for a tenant seen waiting before, whose `Ready` dropped while it waited: that wait has no `target.scheduleTime`, and its pass once `Ready` is back takes a slot nobody else waits for.
A `FleetLimit` status without a `target.scheduleTime` at or before its time fails the test, since every wait for a slot carries one.
The four become eligible within one second, so the order by `target.scheduleTime` across seconds is held by the envtest `TestTheQueueGoesByScheduleTimeNamespaceAndName` in `internal/controller/lifecycle`.

## Nightly: etcd-druid upgraded across a patch

`TestEtcdDruidPatchUpgradeUnderAHeldTenant` (`make e2e-maintenance E2E_MAINTENANCE_TEST=TestEtcdDruidPatchUpgradeUnderAHeldTenant`), in the build tag of G5, runs every night in [`nightly-etcd-druid.yml`](../../.github/workflows/nightly-etcd-druid.yml), on demand, and on a pull request that changes the workflow or the test.
It runs the handshake of the Datastore controller with etcd-druid, `RequestReconcile` in [`handshake.go`](../../internal/etcddruid/handshake.go), against two releases of etcd-druid, which no other test does.

The chart pins etcd-druid v0.39.2.
The test names that release and the one before it, v0.39.1 by its image index digest, each with the sidecars it renders: etcd-wrapper v0.8.3 and etcdbrctl v0.45.2 at v0.39.1 ([images.yaml](https://github.com/gardener/etcd-druid/blob/v0.39.1/internal/images/images.yaml#L8-L25)), v0.8.4 and v0.45.3 at v0.39.2 ([images.yaml](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/images/images.yaml#L8-L25)).
They are the `-next` images that the feature gate `UpgradeEtcdVersion`, which the chart turns on, selects ([values.yaml](https://github.com/gardener/etcd-druid/blob/v0.39.2/charts/values.yaml#L22-L24), [image.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/utils/image.go#L39-L44)).
The chart's templates are the same at both tags ([compare](https://github.com/gardener/etcd-druid/compare/v0.39.1...v0.39.2) lists no file under `charts/`), so the image tag alone moves etcd-druid.
The test fails when the chart pins another release than the one it names.

1. Before any tenant exists, a Helm upgrade with `--reuse-values` sets `etcdDruid.image.tag` to v0.39.1, and the operator, whose revision covers etcd-druid's version, restarts under it.
   A one-member `ControlPlane` with a window four hours away turns `Ready` and `Idle` at one operator revision, A, and its member runs the v0.39.1 sidecars.
   Watches then record the `Etcd`, its StatefulSet and member pod, etcd-druid's Deployment and the `ControlPlane`, to the end of the test.
2. etcd-druid's Deployment is paused, and a Helm upgrade sets the tag to v0.39.2.
   The Deployment then asks for v0.39.2 and still runs v0.39.1, the state a rollout passes through, held so that the wait for the rollout, and not the order of the steps, keeps the request back.
   The operator restarts with the new `--etcd-druid-version`, and the tenant is `WaitingForWindow` at revision A in every part for 2 minutes: the `Etcd` carries no `druid.gardener.cloud/operation`, its request annotation and the member pod are those of step 1, and no status of the tenant was seen with `Ready` other than True.
3. The tenant's window is edited to hold now.
   An edit of `spec` grants the pending revision, B, at once ([release-by-grant](../../docs/decisions/release-by-grant.md)), and this one changes nothing the Datastore controller renders.
   For a minute, with the Deployment still paused, etcd-druid is asked for nothing and `status.datastore.operatorRevision` stays A.
4. The Deployment is resumed.
   The tenant reports every part at B, `Ready` and `Idle`, within 10 minutes, and stays so for 30 seconds.
   Over the whole record, the `Etcd`'s request annotation took one new value, for revision B, after the Deployment ran v0.39.2 in every replica.
   `druid.gardener.cloud/operation` was set once and removed once, and one spec reconcile started under it, which ends `Reconcile` `Succeeded`.
   `status.datastore.operatorRevision` moved once, from A to B, the StatefulSet's `updateRevision` moved once, and the member pod was replaced once and runs the v0.39.2 sidecars.
   etcd-druid may run one more spec reconcile from its cache once the annotation is gone, which changes nothing; the test logs how many ran.

The test logs the record, one line for each change of what it watches, with the seconds from its start.

## Gate G2: a highly available control plane

`TestHighAvailabilityGate` checks the second item of the [phase 2 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production).
It sits behind a build tag of its own, `ha` with `e2e`, since it needs a cluster of another shape: [`testdata/kind-ha.yaml`](testdata/kind-ha.yaml), a control plane node and three workers in the zones `a`, `b` and `c`.
`make e2e-ha` runs it on such a cluster of its own as `make conformance` runs `TestConformance`, and the `e2e-ha` job of [`ci.yml`](../../.github/workflows/ci.yml) runs that on every pull request.

The tenant is the phase 1 gate's with `highAvailability.failureTolerance: Zone`, and must turn `Ready` within 5 minutes.
The test then wants each component's two pods and the three etcd members each in a zone of its own, a PodDisruptionBudget with `maxUnavailable: 1` per component and etcd-druid's with `minAvailable: 2`, all four with `unhealthyPodEvictionPolicy: AlwaysAllow`.
A node joins, the three loops of the phase 1 gate start, and a watch of the `ControlPlane` records each change of `Ready` and its inputs at the time it arrives.
Two steps follow, the second once the first has recovered:

1. One API server pod is deleted; the step ends 30 seconds after the pod is gone and two replicas are ready, and the replacement's `konnectivity-gate` logs its exit on the agents, as in the phase 1 gate.
2. The pod of the etcd leader, the member whose role `Etcd.status.members` gives as `Leader`, is deleted; the step ends 30 seconds after its replacement runs and etcd-druid reports three members ready, one of them the leader.

In each step `Ready` must not leave `True` for longer than 5 seconds, Health's period in the gate.
In the first step no loop may lose a request.
In the second each loop may lose one, answered 500 with one of the two errors the tenant API server's etcd client gives a call etcd ended without a gRPC status; any other failure, or a second in a loop, fails the step.
The test logs each recorded change and, for each condition, the longest time it was not `True`.

That bound is the system's while etcd serves gRPC on its HTTP server's listener.
Over TLS, etcd 3.5.27 serves gRPC under its HTTP server ([serve.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/embed/serve.go#L243)), and when it stops it shuts that server down and then stops gRPC ([etcd.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/embed/etcd.go#L474-L488)).
In the grpc-go and golang.org/x/net etcd-wrapper v0.8.4 builds etcd with ([go.mod](https://github.com/gardener/etcd-wrapper/blob/v0.8.4/go.mod#L68-L75)), stopping closes the transport of every call gRPC serves ([server.go](https://github.com/grpc/grpc-go/blob/v1.83.2/server.go#L1966-L1978)), after which none of them writes anything ([handler_server.go](https://github.com/grpc/grpc-go/blob/v1.83.2/internal/transport/handler_server.go#L219-L226)), and returns from every call that arrives later before it writes anything ([server.go](https://github.com/grpc/grpc-go/blob/v1.83.2/server.go#L1123-L1143)).
The HTTP/2 server then ends the stream itself, after gRPC's headers if they went out, or else with a status 200 and no content type ([server.go](https://github.com/golang/net/blob/v0.58.0/http2/server.go#L2557-L2621)).
The etcd client of Kubernetes v1.37.0, on grpc-go v1.82.1 ([go.mod](https://github.com/kubernetes/kubernetes/blob/v1.37.0/go.mod#L58-L80)), calls the first `Internal`, `server closed the stream without sending trailers` ([http2_client.go](https://github.com/grpc/grpc-go/blob/v1.82.1/internal/transport/http2_client.go#L1264-L1271)), and the second `Unknown`, `unexpected HTTP status code received from server: 200 (OK); malformed header: missing HTTP content-type` ([http2_client.go](https://github.com/grpc/grpc-go/blob/v1.82.1/internal/transport/http2_client.go#L1562-L1611)).
It retries a read only on `Unavailable` ([retry.go](https://github.com/etcd-io/etcd/blob/v3.7.0/client/v3/retry.go#L54-L75)), and the API server answers 500 to an error that is no `metav1.Status` ([status.go](https://github.com/kubernetes/apiserver/blob/v0.37.0/pkg/endpoints/handlers/responsewriters/status.go#L60-L81)).
Each loop prints a failed answer's body, and the test reads the error from it.
Zero stays the target (`todo.md`).

## Gate G3: a Backup and a restore

`TestRestoreGate` checks the backup and restore item of the [phase 2 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production).
It sits behind a build tag of its own, `restore` with `e2e`, and `make e2e-restore` runs it on a kind cluster of its own as `make e2e-ha` runs G2; the `e2e-restore` job of [`ci.yml`](../../.github/workflows/ci.yml) runs that on every pull request.

Before any class exists, the test runs versitygw v1.10.0, by digest, in the namespace `lodia-e2e-s3` with its posix backend on an emptyDir and random root keys, waits for its Deployment to be `Available`, and creates the bucket `lodia-e2e` with an `amazon/aws-cli` Job, by digest, that must be `Complete`.
The credentials go into `lodia-system` as `accessKeyID`, `secretAccessKey`, `region` and `s3ForcePathStyle`, the keys etcd-backup-restore reads for S3 ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L106-L244)), and the class `e2e-restore` stores at `http://versitygw.lodia-e2e-s3.svc:7070` under the prefix `e2e`, with a delta snapshot every 10 seconds.

1. The `ControlPlane` `a`, in `nodePort` mode, turns `Ready`, and `BackupReady` True, `BackupSucceeded`.
2. In `a`, the test writes two namespaces with three Secrets of 32 random bytes and a ConfigMap each, whose data hashes it logs, a CRD and one object, a Role and its binding, and what binds a cluster to its world: a bootstrap token, a Node `source-node` with its Lease and a CSR, a LoadBalancer Service, a PersistentVolume with the `Delete` policy and a CronJob.
   It keeps `a`'s cluster and client CAs and a token of the ServiceAccount `restore-a/default`.
3. The NetworkPolicy `a-etcd-copy` selects the pod of the `Backup`'s copy Job, and the `Backup` `a-1` turns `Ready`, `Completed`: its `status.sourceRef` is `a`'s UID, its prefix `e2e/<namespace UID>/backups/<Backup UID>`, its seal at a revision; it carries its UID in `lodia.io/sealed-uid` and the finalizer `lodia.io/restore-source`, `a-1.encryption-config` is immutable and controlled by it, and its two tasks are gone.
   An `amazon/aws-cli` Job lists the bucket under that prefix, which must hold a full snapshot whose last revision, the third field of the object name `Full-<start>-<last>-<time>` ([snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/snapstore.go#L119-L121)), is at least the seal's.
4. The test writes the ConfigMap `restore-a/after-backup` in `a`.
5. The `ControlPlane` `b`, with `a`'s namespace, class, version and network and `restoreFrom.backupRef` `a-1`, `Pending` by default, turns `DatastoreReady` True with `status.restore` naming `a-1` and `a`, and `APIServerReady` True with its controller manager held at 0 replicas; `AddonsApplied` turns True, `ControllersLeading` False, `AwaitingRelease`, naming the LoadBalancer Service, the PersistentVolume and the CronJob, and `Ready` is False.
6. `b` serves the Secrets and ConfigMaps with `a`'s hashes, and the Widget, the Role and its binding with `a`'s UIDs and contents.
   It lacks `after-backup`, `source-node`, its Lease, the CSR and the bootstrap token Secret, which `a` still holds, and its `extension-apiserver-authentication` holds its own client CA and none of `a`'s.
   `a`'s admin certificate gets 401 from `b`, and `b`'s from `a`; `a`'s bootstrap token gets 401 from `b`, not from `a`; `a-sa-keys` and `b-sa-keys` hold different signing keys, and a TokenReview authenticates `a`'s ServiceAccount token on `a`, not on `b`.
   A Secret written to `b` is read from its etcd through a port-forward to `b-etcd-0`, with the client certificate and CA the `Etcd` names: its value starts with the API server's secretbox prefix `k8s:enc:secretbox:v1:` ([config.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/config.go#L63)) and the name of the key with a colon ([config.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/config.go#L699)), the first key of `b-encryption-config`, which `a-1.encryption-config` lacks.
7. `b`, set to `release: Released`, reports `ControllersLeading` False, `SourceExists`, and `APIServerReady` held for the source alone at that generation, its controller manager still at 0 replicas.
8. Once `a` is deleted and gone, `b`'s controller manager asks for one replica, `ControllersLeading` and `Ready` turn True, and `restore-a/kube-root-ca.crt` in `b` holds `b`'s CA and none of `a`'s.
9. A node joins `b` with a token made in `b`, as in the phase 1 gate, CoreDNS turns available, and hydrophone runs the smoke subset (below) in `b`.
10. The class's `Retain` kept `a`'s claims; a new `ControlPlane` `a`, restoring `a-1` and `Released` at creation, reports `DatastoreReady` False, `VolumesExist`, naming them; the test confirms `a-1`'s delete with `lodia.io/deletion-confirmed` and deletes it there, before the new `a` can have an `Etcd`, then the claims, and the new `a` creates its `Etcd`.
11. `a-1` must not be gone before `b` and the new `a` both have `status.restore` naming it, and goes once both restores are complete.
    The new `a` turns `DatastoreReady` and `APIServerReady` True and serves `restore-a/secret-0` with `a`'s hash; `a-1.encryption-config` and the tasks `restore-<ControlPlane UID>` of `b` and the new `a` are gone, and `list-objects-v2` and `list-multipart-uploads` find nothing under `a-1`'s prefix, since its copy went with it.

The smoke subset is 16 conformance specs, each matched by one pattern `\Q<text>\E.*\[Conformance\]` that matches exactly one spec of [conformance.yaml](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/conformance/testdata/conformance.yaml) at v1.37.0.
The text `Projected secret should be consumable from pods in volume` begins four other specs, so its pattern quotes `[Conformance]` too, which the e2e framework appends to that text first, ahead of `[NodeConformance]` ([ginkgowrapper.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/e2e/framework/ginkgowrapper.go#L455-L480)).
The patterns and the conformance image, by digest, are v1.37.0's, so the test stops at its start when kind's node image is of another version.
Hydrophone runs as in the [nightly](#nightly-conformance-and-the-idle-control-plane), for at most 15 minutes, with:

- `--busybox-image`, by digest, the image of the pod's container that hands out the results ([deploy.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/deploy.go#L177-L180));
- `--focus`, the 16 patterns joined by `|`;
- `--extra-ginkgo-args=--fail-on-empty=true`, so a focus that selects nothing fails ([suite.go](https://github.com/onsi/ginkgo/blob/v2.32.0/internal/suite.go#L527-L530)).

It must exit 0, and `junit_01.xml` must hold 16 test cases `[It] <spec>` with the status `passed` ([junit_report.go](https://github.com/onsi/ginkgo/blob/v2.32.0/reporters/junit_report.go#L204-L234)), one for each pattern.
The specs pull their own images, by the tags the conformance image names ([manifest.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/utils/image/manifest.go#L211-L245)).

Every wait is bounded and waits for a condition; no duration is asserted.

## Gate G3: a deleted tenant's snapshots

`TestDeletedTenantSnapshots`, in the build tag of G3, runs after `TestRestoreGate` in `make e2e-restore` and in the `e2e-restore` job, on the same versitygw store, which each test of the store starts after the namespace `lodia-e2e-s3` of an earlier one is gone, and deletes before it ends.
It checks that a deleted tenant's snapshots and a deleted `Backup`'s copy leave the store ([deleted tenants' snapshots](../../docs/guides/delete.md)).

The class `e2e-snapshots` stores under the prefix `snapshots`, with `storage.reclaimPolicy: Delete` and a delta snapshot every 10 seconds.
The class `e2e-snapshots-versioned` stores on a second versitygw v1.10.0, in the namespace `lodia-e2e-s3-versioned`, whose posix backend versions objects in a directory of its own outside `/data` (`--versioning-dir`, [posix.go](https://github.com/versity/versitygw/blob/v1.10.0/cmd/internal/gwcli/posix.go#L88-L93)), with versioning enabled on the bucket by `put-bucket-versioning`.

1. Four `ControlPlane`s, `background` and `foreground` in the namespace `team-snapshots`, `versioned` in a namespace of its own and `namespaced` alone in its namespace, turn `BackupReady` True, `BackupSucceeded`, and record `status.snapshots`; `list-objects-v2` finds objects under each prefix on the first store.
2. The `Backup` `background-1` turns `Ready`, `Completed`, with objects under its prefix; the test confirms and deletes it, it goes, and `list-objects-v2` and `list-multipart-uploads` find nothing under its prefix.
3. The test confirms and deletes `background` in the background and `foreground` in the foreground, and deletes the namespace of `namespaced`; each goes, and `list-objects-v2` and `list-multipart-uploads` find nothing under its prefix.
4. On the versioned store, the test plants under `versioned`'s prefix an object written twice, a delete marker and an open multipart upload, and finds them listed; it confirms and deletes `versioned`, which goes, and `list-object-versions` finds no version and no delete marker and `list-multipart-uploads` no upload under its prefix, since `list-objects-v2` does not show a delete marker.

The teardown waits for the tenants' namespaces to go, then deletes the classes, the versioned store's Secret and both stores.

## Gate G3: a snapshot compaction through its NetworkPolicy

`TestSnapshotCompaction`, in the build tag of G3, runs first in `make e2e-restore` and in the `e2e-restore` job, on a versitygw store of its own as the other tests of the store do.
It checks that etcd-druid's compaction Job reaches the store and the management API server through `<cp>-etcd-compaction` ([A tenant namespace](https://github.com/lodia-io/lodia/blob/f419d9db/docs/README.md#a-tenant-namespace)), on a tenant that takes no `Backup`, so that compaction and a `Backup`'s snapshots do not race.

The class `e2e-compaction` stores under the prefix `compaction`, with a delta snapshot every 10 seconds and its daily full snapshot 12 hours ahead, so that no scheduled full snapshot comes first.

1. The `ControlPlane` `compacted`, in the namespace `team-compaction`, turns `Ready`.
2. The test sets the `Etcd`'s `spec.backup.snapshotCompaction.eventsThreshold` to 100 under a field manager of its own, which etcd-druid reads before its configuration ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/compaction/reconciler.go#L354-L358)), and writes 200 ConfigMaps in the tenant.
3. A pod of the compaction Job `compacted-etcd-compactor` comes within 5 minutes, and `<cp>-etcd-compaction`'s selector matches its labels; meanwhile the test reads the revision of the delta snapshot Lease while no Job exists.
4. The `Etcd`'s `LastSnapshotCompactionSucceeded` turns True, and the full snapshot Lease, which the Job renews through the management API server, reaches the last revision the delta Lease named before the Job.

The teardown confirms and deletes the `ControlPlane`, deletes its namespace and the class, and stops the store.

## Nightly: a one-member tenant restored through deltas

`TestOneMemberRestoredThroughDeltas` (`make e2e-restore E2E_RESTORE_TEST=TestOneMemberRestoredThroughDeltas`), in the build tag and on the store of G3, runs every night in [`nightly-restore.yml`](../../.github/workflows/nightly-restore.yml), on demand, and on a pull request that changes the workflow or the test.
It restores a full snapshot and the delta snapshots after it, the path of etcd-backup-restore's open issues [#1043](https://github.com/gardener/etcd-backup-restore/issues/1043) to [#1046](https://github.com/gardener/etcd-backup-restore/issues/1046), on the versions Lodia runs, and checks that Lodia records the restored member and rolls the API server, then the controller manager and the scheduler, so that the tenant lists nothing etcd lost and its controller manager sees the writes after the restore ([upgrades-and-maintenance-windows](../../docs/decisions/upgrades-and-maintenance-windows.md)).

The class has the default full snapshot schedule and a delta snapshot every 10 seconds, `deltaSnapshotPeriodSeconds: 10`; the API takes whole seconds from 0, and 0 takes none, since etcd-backup-restore takes no delta snapshot under a second ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/snapshotter.go#L81-L83)).
It sets no `event-ttl`, so the Event below lives on its lease for an hour ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controlplane/apiserver/options/options.go#L129)).

1. A one-member `ControlPlane` turns `Ready` with `BackupReady` True, `BackupSucceeded`, and its `Etcd` asks for one member, the class's delta period and the default schedule; the test creates a Deployment `default/e2e-busy` in the tenant.
2. The test writes an Event in the tenant and reads the tenant's etcd revision, then creates an `EtcdOpsTask` for a full snapshot and waits until the `Etcd`'s full snapshot Lease holds a revision at or past it.
   The sidecar sets that holder after it uploaded the snapshot ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/health/heartbeat/heartbeat.go#L200-L222)), and `fullSnapshotRevision` in [`backup.go`](../../internal/controller/datastore/backup.go) reads it the same way.
3. The ConfigMap `default/e2e-marker` is written at a revision past that Lease's, so no full snapshot holds it.
   The delta snapshot Lease holds the last revision of the newest delta snapshot ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/health/heartbeat/heartbeat.go#L270-L284)): the test waits until it passes the marker's revision, and then until it moves once more, so that two delta snapshots lie between the full snapshot and the loss.
   The marker is not the first event after the full snapshot: the leader election Leases of the controller manager and the scheduler write every few seconds, and the test logs how many revisions lie between them.
4. Right after that second delta snapshot, within the 10 seconds before the next, the test creates the ConfigMap `default/e2e-lost`, updates an annotation of `e2e-busy` a hundred times, and deletes the member's claim and then its pod; once the pod is gone, the delta snapshot Lease must hold a revision below `e2e-lost`'s, or the test fails as unable to lose a write.
   The hundred updates put the API server's watch of Deployments about a hundred revisions above what the restored etcd comes back at, so the next Deployment created reuses a revision that watch has seen, and is missed until the API server restarts.
   From before the loss the test polls each kube-apiserver pod every second until it is being deleted, and fails as unable to show the defect on a restart of its container, or on its deletion before `status.memberRestore` exists: a one-member tenant's API server checks etcd in its liveness probe, so an outage of about 80 seconds restarts it ([etcd.go](https://github.com/kubernetes/kubernetes/blob/v1.37.2/staging/src/k8s.io/apiserver/pkg/server/options/etcd.go#L420-L428)), which rebuilds its cache and leaves nothing for the roll to repair.
5. As soon as a create through the tenant's API server succeeds, the test creates a Deployment `default/e2e-probe`; a new member pod, on a new claim, turns Ready, and the `ControlPlane` turns `Ready`.
   The log of `backup-restore` in that pod holds, between `data directory found to be invalid, restoring it from backup-bucket` ([initializer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/initializer/initializer.go#L136)) and `Successfully restored the etcd data directory.` ([initializer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/initializer/initializer.go#L249)), a restore from a base snapshot whose last revision, in its name `Full-<start>-<last>-<time>` ([snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/snapstore.go#L118-L121)), is below the marker's, and `Attempting to apply N delta snapshots for restoration` with N at least 2 ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/restorer/restorer.go#L98)).
   A scheduled full snapshot after the marker, near the class's `0 0 * * *`, would hold the marker in the base, and the test fails then.
   The test ends the restore at the initializer's line: the restorer logs `Restoration complete.` only past the first delta snapshot ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/restorer/restorer.go#L250-L253)).
6. The tenant serves the marker and the Event with the UIDs and data they had.
   The test logs the time from the pod's start to its `Ready` and to the tenant's `Ready`, the number of delta snapshots and the span of the restore in the log.
7. A get of `e2e-lost`, which etcd answers, is NotFound; `status.memberRestore` reads `from: Snapshots` with `reportTime` set, and within five minutes of its `detectionTime` the tenant lists `e2e-lost` no more and `e2e-probe` has a ReplicaSet.
   Without the roll the API server lists `e2e-lost` from its watch cache, and the controller manager never sees `e2e-probe`.
   A `Warning` event `MemberRestored` from `lodia.io/datastore` regards the `ControlPlane`, and then `DatastoreReady` reads `Ready` with the three `status.components.*.memberRestoreDetectionTime` at `detectionTime`.
8. The member Lease's holder, `<member ID>:<cluster ID>:<role>` ([identity.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/member/identity.go#L41-L49)), names another member than before the loss, under the cluster ID of a restore from snapshots that `internal/etcddruid` holds: only a real etcd-druid shows which names its sidecar restores under.

## The gateway gate

`TestGatewayGate` checks the `gateway` mode of [api-exposure](../../docs/decisions/api-exposure.md) on every pull request: tenants behind a shared Gateway by SNI, a node that joins by hostname, pods that reach their API through `apiserver-proxy` and the tunnel, and one owner per hostname.
It sits behind a build tag of its own, `gateway` with `e2e`, since its setup runs before the chart's: the operator looks for `TLSRoute` and `Gateway` only when it starts.
`make e2e-gateway` runs it on a kind cluster of its own as `make e2e-restore` runs G3, and the `e2e-gateway` job of [`ci.yml`](../../.github/workflows/ci.yml) runs that on every pull request.

Before the chart, the suite:

- applies the Gateway API's standard CRDs from the module `go.mod` requires, `config/crd/standard/` under `go list -m -f '{{.Dir}}' sigs.k8s.io/gateway-api`, so they follow the import and `go.sum` verifies them;
- installs Envoy Gateway v1.9.3 as its docs do for Gateway API CRDs managed apart: its own CRDs rendered from `gateway-crds-helm` and applied server-side, then `gateway-helm` with `crds.enabled=false` ([install-helm.md](https://github.com/envoyproxy/gateway/blob/v1.9.3/site/content/en/v1.9/install/install-helm.md#L118-L136));
  both charts and both images come by digest through `mirror.gcr.io`, since Docker Hub limits the pulls of shared runners, and each image is pulled into the kind node, up to five times, before the chart starts;
- creates the GatewayClass `eg`;
- starts a CoreDNS container, `<cluster>-dns`, on the docker network `kind`, which answers every name under `lodia.test` with the kind node's address and forwards the rest, checks that it does, and forwards `lodia.test` to it from the management cluster's CoreDNS, which Health's probe uses.

The test, in order:

1. The `ControlPlane` `team-gw-a`, with the hostnames `api.`, `konnectivity.` and `tunnel.team-gw-a.lodia.test` on the listener `tls` of the Gateway `gateway/tenants`, which does not exist yet, reports `RoutesReady` False, `GatewayNotFound`, `APIServerReady` False, `WaitingForEndpoint`, and no `status.endpoint`.
2. The test creates the Gateway: a `TLS` listener in `Passthrough` mode on 443 for `*.lodia.test`, routes allowed from the three tenant namespaces by their `kubernetes.io/metadata.name` label, and `spec.addresses` the kind node's address, which Envoy Gateway puts in its Service's `externalIPs` ([resource_provider.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/infrastructure/kubernetes/proxy/resource_provider.go#L369-L379)), so that `<node>:443` reaches Envoy.
   Once it is `Programmed`, the `ControlPlane` turns `Ready` with `RoutesReady` True, `Accepted`, and three `TLSRoute`s in its namespace, and the operator's pods are those it had before the Gateway, none restarted.
3. The test reaches the tenant through the admin kubeconfig with the Gateway's address as its server and the API hostname as `tls-server-name`, since nothing on the runner resolves `lodia.test`; exec and port-forward ignore `rest.Config.Dial`, and every client honours `ServerName` ([spdy.go](https://github.com/kubernetes/client-go/blob/v0.37.1/transport/spdy/spdy.go#L39-L54), [roundtripper.go](https://github.com/kubernetes/client-go/blob/v0.37.1/transport/websocket/roundtripper.go#L113-L119)).
   A node joins as in the phase 1 gate, at `status.endpoint.apiServer`, a hostname, its container started with `--dns` naming the DNS container, which kind's entrypoint also passes on to pods with `dnsPolicy: Default` ([entrypoint](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/images/base/files/usr/local/bin/entrypoint#L446-L475)).
   Before `kubeadm join` the test copies the image the tenant's `apiserver-proxy` DaemonSet names into the node's containerd, since ko builds it into the kind cluster and no registry serves it.
   The `kubernetes` EndpointSlice then holds `240.0.0.1:6443`, and the node's `lo` holds `240.0.0.1/32` labelled `lo:lodia`.
4. The phase 1 gate's pod `web` runs, and its logs, an `exec` over each transport and a port-forward each add one konnectivity dial.
   The three loops of the phase 1 gate start, the read loop and the write loop in the management cluster dialing `status.endpoint.apiServer` through the Gateway, the other read loop on the node dialing `https://kubernetes.default`, and on the node `lodia-tunnel` holds the listening socket at `240.0.0.1:6443`.
5. G1: an API server rollout, as in the phase 1 gate, no loop may lose a request, and each new pod's `konnectivity-gate` logs its exit on the agents.
6. A rollout of `apiserver-proxy`, which an annotation on its pod template starts, runs a new pod on the node beside the old one, the address is on `lo` in every sample, one each half second, and once the old pod is gone both of the in-cluster loop's clients get answers again.
   The old proxy's exit cuts the connections it still holds, so the test logs the requests that failed meanwhile and asserts none.
7. A TLS session to `tunnel.team-gw-a.lodia.test` through the Gateway, whose server verifies against the cluster CA, ends at its first read with the sidecar's `certificate required` alert, since it presents no client certificate, while the in-cluster loop loses no request.
8. Health's other two paths: new connections to port 6444, then 8132, are refused on the management node with an `iptables` rule, so that the tunnel's path and then konnectivity's fail alone; `Reachable` turns False, `ExternalProbeFailed`, its message naming the path, and back to True when the rule goes.
9. One owner per hostname: `team-gw-b`, with `team-gw-a`'s three hostnames, reports `RoutesReady` False, `HostnameConflict`, naming `team-gw-a`'s `ControlPlane`, by its UID, as their owner, and holds no `TLSRoute`, and each hostname has one route in the cluster.
   `team-gw-c`, with hostnames of its own, then turns `Ready`, which Health's probe through the Gateway proves, while Envoy's `listener_manager.lds.update_rejected`, read through a port-forward from its admin interface on `127.0.0.1:19000` ([bootstrap.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/xds/bootstrap/bootstrap.go#L35-L38)), stays 0 and `update_success` rises; the test fails if either is missing.
   Deleting `team-gw-a` hands the hostnames to `team-gw-b`, whose `RoutesReady` turns True with its three routes, and which turns `Ready`.

## Public discovery

`TestPublicDiscoveryOnKind` checks a tenant's ServiceAccount issuer made public ([service-account-issuer](../../docs/decisions/service-account-issuer.md), [public-discovery](../../docs/decisions/public-discovery.md)) on every pull request, behind the `gateway` build tag beside the gateway gate, whose setup installs Envoy Gateway; `make e2e-gateway` runs both.
Every suite installs the chart with `discovery.url` `https://oidc.lodia-discovery.test/lodia` from [`testdata/values.yaml`](testdata/values.yaml), so the discovery server runs in `lodia-discovery` and the operator runs with the URL in every suite.

The test, in order:

1. It exposes the discovery server as a platform does: a Gateway of its own in `lodia-e2e-discovery-gateway` at the kind node's address, with an `HTTPS` listener on 8443 for `oidc.lodia-discovery.test`, a host outside the tenants' `*.lodia.test`, its certificate from a CA of the test's, routes allowed from `lodia-discovery` alone, and an `HTTPRoute` there to the Service `lodia-discovery` on port 80 with no rewrite.
   The test's relying party dials the Gateway's address for that host and trusts that CA, since nothing on the runner resolves it.
2. The `ControlPlane` `team-discovery`, in `nodePort` mode as the phase 1 gate's, is created.
3. A ServiceAccount `writer` in `lodia-e2e-discovery-writer`, granted `create` and `delete` on ConfigMaps in `lodia-discovery`, is refused a ConfigMap labelled `lodia.io/control-plane` there with the write policy's message, and creates and deletes an unlabelled one.
4. Once the tenant is `Ready`, the test asks a token for the tenant's ServiceAccount `default/workload` through `TokenRequest`, which names the default issuer, and calls `SelfSubjectReview` with it five times a second while it sets `serviceAccount.discovery: Public`; at each of those ticks it also asks a new token and calls `SelfSubjectReview` with that one, each call on a connection of its own, so that a token one replica signs reaches old and new replicas alike, and a change in one rollout, whose new replicas sign with an issuer the old ones do not accept, shows as a `401`.
   Once `status.serviceAccount.issuers` lists the public issuer signing and the default one stopped, and `Ready` is True at the new generation, it logs how long the two rollouts took and how the calls went, and fails on any `401`; it then reads the API server's ReplicaSets in the order of their revisions and fails unless a template that accepts both issuers with the default one signing comes before the first that signs with the public issuer.
5. Through the `HTTPRoute`, anonymously, the discovery document names the issuer and its key set and is served with `Cache-Control: public, max-age=3600`, the key set is served, and another path is 404 with `no-store`; go-oidc v3.22.0, as a relying party does, fetches both and verifies a `TokenRequest`'s token of the audience `sts.oidc.lodia-discovery.test` against the served key set, its subject the ServiceAccount's; the token asked for before the change still logs in.
6. It logs the CPU and memory of each discovery server pod, from its node's kubelet summary, before and after 1,000 fetches through the `HTTPRoute`.
7. Deleting the `ControlPlane` deletes its documents.

## The loadBalancer gate

`TestLoadBalancerGate` checks the `loadBalancer` mode of [api-exposure](../../docs/decisions/api-exposure.md) on every pull request: four tenants, one for each way a balancer's host comes about, each with a joined node and a pod that reaches its API through `kubernetes.default`.
It sits behind a build tag of its own, `loadbalancer` with `e2e`, since its setup runs before the chart's.
`make e2e-loadbalancer` runs it on a kind cluster of its own as `make e2e-gateway` runs the gateway gate, and the `e2e-loadbalancer` job of [`ci.yml`](../../.github/workflows/ci.yml) runs that on every pull request.

Before the chart, the suite:

- pulls MetalLB v0.16.2's controller and speaker into the kind node by digest, and installs its chart by digest from `oci://quay.io/metallb/chart` ([publish.yaml](https://github.com/metallb/metallb/blob/v0.16.2/.github/workflows/publish.yaml#L176)), with `frrk8s.enabled=false`, since the chart turns frr-k8s on by default ([values.yaml](https://github.com/metallb/metallb/blob/v0.16.2/charts/metallb/values.yaml#L394-L396)) and the gate needs layer 2 alone;
- starts a CoreDNS container, `<cluster>-dns`, on the docker network `kind`, as the gateway gate does, forwards `lodia.test` to it from the management cluster's CoreDNS, and gives it to each node container as `--dns`.
  It serves `lodia.test` from a zone file that the test writes again, with a higher SOA serial, for each record, since the `file` plugin reloads a zone only when its serial changes ([README](https://github.com/coredns/coredns/blob/v1.13.1/plugin/file/README.md#L34-L36)), and it answers an unknown name with NXDOMAIN.

The pool, an IPAddressPool and an L2Advertisement, is a range of the last 55 to the last 5 addresses of the IPv4 subnet of the docker network `kind`, which no container takes, and the test creates it.
The test process and the node containers reach those addresses over the docker network, as they reach a kind node's, so the suite runs where that network is routable.

The four tenants run in order, each in a feature of its own that deletes the tenant and its node before the next starts:

1. `team-lb-ip`: `host` and `konnectivity.host` are one address of the pool, which both Services' annotation `metallb.io/loadBalancerIPs` asks for ([usage](https://github.com/metallb/metallb/blob/v0.16.2/website/content/usage/_index.md?plain=1#L23-L35)) beside one key of `metallb.io/allow-shared-ip`, since MetalLB puts two Services of one key on one address only where they name it, or where the free address it picks happens to fit both ([allocator.go](https://github.com/metallb/metallb/blob/v0.16.2/internal/allocator/allocator.go#L717-L764)).
   The pool does not exist yet, so MetalLB gives the Services no address ([service.go](https://github.com/metallb/metallb/blob/v0.16.2/controller/service.go#L62-L67)).
   `status.endpoint` is `host`:443 and `host`:8132, in the cluster `host`:443; certificates, datastore, API server, access and addons are True; `LoadBalancerReady` and `Ready` are False, `WaitingForLoadBalancer`.
   Once the pool exists both Services report `host`, `LoadBalancerReady` is True, `Ready`, the tenant is `Ready`, and `status.endpoint` is as it was.
2. `team-lb-mismatch`: `host` is one address of the pool and the annotation asks for another, while konnectivity has an address of its own, a third, which `konnectivity.annotations` asks for and `konnectivity.host` names.
   The API server's Service reports the other, `LoadBalancerReady` and `Ready` are False, `AddressMismatch`, the message names both addresses, the tenant is built at `host`, and an event `AddressMismatch` of `LoadBalancerReady` names both, of type Normal, since a refusal that replaces a wait is not a Warning ([metrics-are-part-of-the-api](../../docs/decisions/metrics-are-part-of-the-api.md)).
   The annotation, changed in place on the `ControlPlane`, makes MetalLB give the Service the new address ([service.go](https://github.com/metallb/metallb/blob/v0.16.2/controller/service.go#L143-L156)): `LoadBalancerReady` is True, the tenant is `Ready`, and `status.endpoint`, the API server's pod and the admin kubeconfig are as they were.
3. `team-lb-name`: `host` and `konnectivity.host` are `api.team-lb-name.lodia.test`, and both Services pin one address of the pool beside one sharing key, as the first tenant's do.
   `status.endpoint` is the name, in the cluster `240.0.0.1:6443`, before the DNS container has a record, and `LoadBalancerReady` is True, `Ready`, since MetalLB gave the Services the address and a name is not compared, while `Reachable` and `Ready` are False, `ExternalProbeFailed`.
   Once the test points the record at the address MetalLB gave, the tenant is `Ready` and `status.endpoint` is as it was.
4. `team-lb-discovered`: no `host` and no `konnectivity.host`, and a `loadBalancerClass` no controller serves, so both Services stay without an address and no endpoint is published: `LoadBalancerReady` is False, `WaitingForLoadBalancer`, `APIServerReady` is False, `WaitingForEndpoint`.
   The test creates a Service of its own of type LoadBalancer over the API server's pods, with the ports 443 and 8132, and MetalLB gives it an address.
   It points the record `api.team-lb-discovered.lodia.test` at that address and writes the name into both of the tenant's Services' `status.loadBalancer.ingress`, as a cloud's controller would.
   `status.endpoint` is the name at 443 and at 8132, `LoadBalancerReady` is True, `Ready`, and the tenant turns `Ready`.

In each, a node joins as in the phase 1 gate, at `status.endpoint.apiServer`: the address for the first two, the name, which the node resolves through the DNS container, for the others.
`default/kubernetes` is `host`:443 and the tenant has no `apiserver-proxy` for the first two; for the others it is `240.0.0.1:6443`, the node's `lo` carries that address under `lo:lodia`, `lodia-tunnel` holds the socket, from an image the test copies into the node, and the DaemonSet's pods are available, which they are only while the proxy completes a TLS handshake with the API server through the balancer.
The three loops of the phase 1 gate then run, one in a pod on the node that dials `https://kubernetes.default`, the read loop and the write loop in the management cluster dialing `status.endpoint.apiServer`, and each must answer on new and on reused connections.
For the first two, an API server rollout, as in the phase 1 gate, follows under the loops, no loop may lose a request, and each new pod's `konnectivity-gate` logs its exit on the agents.
`make e2e-loadbalancer` gives the test 40 minutes, and the job 45.

## Nightly: G6 and conformance behind the Gateway

[`nightly-gateway.yml`](../../.github/workflows/nightly-gateway.yml) runs two tests in the same build tag and kind cluster setup as the gate, every night, on demand, and on a pull request that changes the workflow, `test/e2e/gateway_nightly_test.go` or `test/g6client`.
Each is a job of its own.

`TestGatewayOverhead` (`make e2e-gateway-g6`) is gate G6 ([roadmap](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production)): the `ControlPlane` `team-g6` behind the Gateway, one API server replica, one joined node, and a test-owned NodePort Service `dev-g6-direct` to the API server.
[`test/g6client`](../g6client) runs in a pod on the node: authenticated `GET /version` over HTTP/2 to the three paths, sequentially, interleaved with the starting path rotated, on one reused connection per path (M1, 1,000 warm-up and 20,000 requests each) and on a new connection per request (M2, 200 and 3,000).
The paths are the direct one, the management node's address and the NodePort; the Gateway, its address on 443 with the API hostname as TLS server name; and the tunnel, the `kubernetes` ClusterIP, through `apiserver-proxy`.
p99 is the nearest rank, and the difference from the direct path has a 95% bootstrap interval of the pairs, 1,000 resamples with a fixed seed.
It wants Δp99 under 5 ms for the Gateway and for the tunnel in both mixes, no error, and one dial per path in M1; the table, with the environment, goes to `g6-results.txt` in the artifacts.

`TestGatewayConformance` (`make conformance-gateway`) is the conformance suite of the [nightly](#nightly-conformance-and-the-idle-control-plane) on a tenant behind the Gateway, with the two nodes that nightly joins and hydrophone given the gate's kubeconfig (`server` the Gateway's address, `tls-server-name` the API hostname); `CONFORMANCE_FOCUS` and the artifacts are the ones of that nightly.

## Nightly: highAvailability removed and added back

`TestHighAvailabilityRemovedAndRestored`, in the same build tag and on the same cluster shape as G2, runs every night in [`nightly-ha.yml`](../../.github/workflows/nightly-ha.yml), on demand, and on a pull request that changes the workflow or the test; `make e2e-ha E2E_HA_TEST=TestHighAvailabilityRemovedAndRestored` runs it locally.
A tenant with `failureTolerance: Zone` turns `Ready` with three etcd members and two replicas of each component, and G7's check runs on it: the leader serves its etcd's leader, which a quorum of the three members names, and its size.
Removing `highAvailability` must then leave it `Ready` with one member, one replica of each component and no PodDisruptionBudget, and adding it back must bring the three members, the two replicas and the budgets back, each within 10 minutes.
A step ends once etcd-druid has completed its scale and the StatefulSet runs every member on its current revision, ready, since etcd-druid's count of ready members trails them ([A tenant namespace](https://github.com/lodia-io/lodia/blob/f419d9db/docs/README.md#a-tenant-namespace)).
The recorder of G2 watches both steps and logs every change, with the events of the control plane's objects, every change of their pods and the last lines a restarted container logged.
Removing `highAvailability` restarts the remaining etcd member ([A tenant namespace](https://github.com/lodia-io/lodia/blob/f419d9db/docs/README.md#a-tenant-namespace)), so that step only logs the restarts and wants `Ready` back `True`.
Adding it back must keep `Ready` and every condition it is built from `True` throughout; a restart of any control plane container fails it.

## Nightly: gate G4, nodes cut off from the Gateway

`TestControllerManagerHold` checks the hold item of the [phase 2 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-2--production) ([controller-manager-hold](../../docs/decisions/controller-manager-hold.md)).
It sits behind the build tag `hold` with `e2e`, on the cluster shape of G2.
[`nightly-hold.yml`](../../.github/workflows/nightly-hold.yml) runs it every night, on demand, and on a pull request that changes the workflow or the test; `make e2e-hold` runs it locally on a kind cluster of its own, without the other gates, since it creates the Gateway `gateway/tenants` as the gateway gate does.

The Gateway's address is the control plane node's, and Envoy Gateway's Service takes `externalTrafficPolicy: Local` by default ([shared_types.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/shared_types.go#L376-L381)), so a node that runs no Envoy pod forwards nothing ([virtual IPs](https://kubernetes.io/docs/reference/networking/virtual-ips/#external-traffic-policy)), and kind removes the control plane taint only from a cluster of one node ([init.go](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/cluster/internal/create/actions/kubeadminit/init.go#L124-L126)), so `kind-ha.yaml` keeps Envoy off that node.
The test gives the GatewayClass an `EnvoyProxy` with `externalTrafficPolicy: Cluster`; the gates on one node keep the default.

The tenant is `highAvailability.failureTolerance: Zone` behind the Gateway, and must turn `Ready` within 8 minutes.
Two nodes join by hostname as in the gateway gate.
The Deployment `web` (agnhost, four replicas, spread over the hostnames) runs on both, each pod with the tolerations for `not-ready` and `unreachable` of 300 seconds that admission adds ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/plugin/pkg/admission/defaulttolerationseconds/admission.go#L44-L45)).
The test records the UID of every pod in the tenant, and from then on every change of the tenant's Nodes (`Ready`, taints), of the Lease `kube-system/kube-controller-manager`, of the pods, and of the `ControlPlane`'s `Ready`, its inputs and `ControllerManagerHeld`, each with the time the test receives it.

A, both nodes cut:

1. The two nodes are cut within a second of each other, with `iptables -t raw -I PREROUTING 1 -d <ip> -j DROP` and the same on `OUTPUT` in the node's container, towards each address the three endpoint hostnames resolve to.
   A `curl` with a 2 second timeout from each node to each hostname must time out.
2. The Lease's holder is `lodia` within 30 seconds of the later cut, and `ControllerManagerHeld` is True, `NodesSilent`, within a period (5 seconds) of that, with `status.health.controllerManagerHold` counting two of two nodes silent.
3. The container of the controller manager that led has finished within 15 seconds of the holder changing, and no other identity holds the Lease until its release.
4. After 10 minutes the nodes are reconnected.
   The Lease is released, with no holder and a duration of 1 second, 2 minutes after `status.health` first counts fewer silent nodes than the fraction, and at most two periods later; a controller manager holds it within 10 seconds of that.
5. From the cut to a minute after the release no node carries `node.kubernetes.io/unreachable` or `node.kubernetes.io/not-ready` or turns `Ready=Unknown`, every pod has the UID it had, and `Ready` stays True.

B, one node cut, once the tenant has recovered:

6. The Lease is never `lodia`'s and `ControllerManagerHeld` stays False, `NotHeld`.
7. The node turns `Ready=Unknown` between 49.6 seconds and 70 seconds after the cut: the grace period of 60 seconds, less the 10.4 seconds by which the last renewal can precede the cut, and 10 seconds for the two periods of the node monitor, which sees a renewal up to a period late and marks the node on its next pass ([node_lifecycle_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/controller/nodelifecycle/node_lifecycle_controller.go#L952-L962); [the margin](../../docs/decisions/controller-manager-hold.md#why)).
   It carries `node.kubernetes.io/unreachable:NoExecute` within 10 seconds of that.
8. Its `web` pods are deleted 300 seconds, 15 either way, after the taint, and replaced by pods that run on the other node within a minute.
   The DaemonSet pods of the node and the `web` pods of the other one are not deleted.
9. Reconnected, the node turns `Ready` and the taints go within 5 minutes, and the operator's pods are those it had, none restarted.

The bounds are those of the margin, not exact times, since kubelet jitter decides them.
The test lifts the rules when a step ends, pass or fail, and once more when it ends; the node containers and the DNS container go as the gateway gate's do.

## Nightly: the client CA and request CA rotations

`TestClientCARotation` checks the client CA's and the request CA's part of the rotation item of the [phase 3 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-3--released-hardened-ahead) ([staged-credential-rotation](../../docs/decisions/staged-credential-rotation.md)): the client CA's rotation first, then the request CA's in the same tenant.
It sits behind the build tag `rotation` with `e2e`; [`nightly-rotation.yml`](../../.github/workflows/nightly-rotation.yml) runs it every night, on demand, and on a pull request that changes the workflow or the test, and `make e2e-rotation` runs it locally on a kind cluster of its own.

The tenant has the phase 1 gate's shape, and two containers of kind's node image join it as that gate's one does.
Pod `web` (agnhost) runs on the first node; on the second, [`test/apiloop`](../apiloop), given neither `--kubeconfig` nor `--server`, takes client-go's in-cluster configuration ([client_config.go](https://github.com/kubernetes/client-go/blob/v0.37.4/tools/clientcmd/client_config.go#L680-L687)) and sends its ServiceAccount's token with every request ([round_trippers.go](https://github.com/kubernetes/client-go/blob/v0.37.4/transport/round_trippers.go#L48-L57)), reading the `kubernetes` EndpointSlice through the `kubernetes` Service, which a Role lets it get.
An `exec` in `web`, opened over WebSocket, as kubectl does, with the admin kubeconfig as it was before the rotation, prints a line and then waits an hour.

A `CredentialRotation` of the client CA with `gracePeriodSeconds: 0` and no `kubeletCertificates`, so `Keep`, is created once the chart's admission policy and its binding are older than PKI's 10 s grace, and the test records the `ControlPlane`'s `Ready` and its inputs from then on, as G2's recorder does:

1. It reads `Preparing` within a minute, and `Prepared`, with `status.distrustTime`, within 10 minutes: the bundle holds the new CA for five minutes before the promotion.
   Both the old and the new admin kubeconfig are then answered, and the `exec` still runs.
2. It reads `Completing` within 25 minutes, `status.distrustTime` being when the old CA left the bundle, no sooner than fifteen minutes after the kubeconfigs were issued again.
   The `exec` ends within 10 minutes, and not before that time: the old CA's departure rolls the API server, and only it.
3. It reads `Completed` within 15 minutes.
   The old admin kubeconfig is then answered 401; the tenant's `kube-system/extension-apiserver-authentication` holds in `client-ca-file` the certificates of `<cp>-client-ca` and no other; each node is `Ready` with the last transition of its `Ready` before the object's creation, which the kubelet moves only when the status changes ([setters.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/kubelet/nodestatus/setters.go#L529-L537)), so the old kubelet signers' certificates carried both nodes through; the loop's counts from before the rotation to the first it reports after `Completed` hold no failed request, no empty slice and answers to at least 95% of what the rate sends, as the phase 1 gate's rollout wants; `CertificatesReady` was True throughout; and the logs of `web` come through the konnectivity tunnel.
4. A `KubeconfigRequest` of the test's own user with `ClusterAdmin` access is answered, the tenant answers its kubeconfig, which the request CA signed, and an `exec` in `web` opened with it, as above, runs.
   A `CredentialRotation` of `KubeconfigRequestCA` with `gracePeriodSeconds: 0` reads `Completing` within 5 minutes, `status.distrustTime` being when the old request CA left the bundle, in the write that added the new one.
   The `exec` ends within 10 minutes, and not before that time.
5. It reads `Completed` within 15 minutes.
   The kubeconfig issued before is then answered 401, a new `KubeconfigRequest`'s kubeconfig is answered, the API server's Deployment is one revision past the one it had when the `exec` opened, so the rotation rolled it once, and the tenant's `extension-apiserver-authentication` holds the bundle alone.

With no grace the client CA's rotation takes about half an hour and the request CA's about five minutes; `make e2e-rotation` gives the test 75 minutes and the workflow 90.

## Nightly: conformance and the idle control plane

`TestConformance` checks the conformance item of the [phase 1 gate](https://github.com/lodia-io/lodia/blob/f419d9db/docs/roadmap.md#phase-1--walking-skeleton), and records the idle footprint and each container's peak through the suite without asserting them.
It sits behind a build tag of its own, `conformance` with `e2e`, so the per-pull-request suite never builds it; [`nightly.yml`](../../.github/workflows/nightly.yml) runs it every night, on demand, and on a pull request that changes the workflow or the test.
`make conformance` runs it as `make e2e` runs the suite: a kind cluster of its own (`E2E_CLUSTER`), the suite's setup with the operator from the chart, `TestConformance` alone, then the node containers and the cluster removed.
`CONFORMANCE_FOCUS`, a regular expression, takes the place of the focus `\[Conformance\]` and runs the e2e tests it matches, conformance or not ([root.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/cmd/root.go#L147-L149), [deploy.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/deploy.go#L97-L100)), to check the plumbing in a quarter of an hour:

```sh
make conformance E2E_CLUSTER=lodia-e2e-conformance
make conformance E2E_CLUSTER=lodia-e2e-conformance CONFORMANCE_FOCUS='Pods should support retrieving logs from the container over websockets'
```

`go test -artifacts` keeps what the test writes in a directory under `work/e2e/<cluster>/_artifacts/`, which the log's `=== ARTIFACTS TestConformance` line names ([ArtifactDir](https://github.com/golang/go/blob/go1.27.4/src/testing/testing.go#L1470-L1487); go1.27.4 puts it under the package's path and the test's name, `test/e2e/TestConformance/`, [testing.go](https://github.com/golang/go/blob/go1.27.4/src/testing/testing.go#L1525-L1556)): the table of the idle control plane, `idle-control-plane.txt`, that of its peaks, `peak-control-plane.txt`, and hydrophone's `e2e.log` and `junit_01.xml`; the workflow uploads them.

The tenant has the gate's shape, and two containers of kind's node image, `<cluster>-tenant-node-1` and `-2`, join it as the gate's one does.
Once the `ControlPlane` is `Ready`, both nodes are `Ready` with a ready konnectivity agent and CoreDNS is available, the test leaves the tenant idle for 3 minutes, then reads the resource metrics of the management kubelets, `/metrics/resource`, through the management API server's node proxy, twice, 5 minutes apart, for every container of the control plane's pods.
CPU is the rate of `container_cpu_usage_seconds_total`, the container's cumulative CPU time in core-seconds, between the two samples' timestamps; memory is `container_memory_working_set_bytes` at the second, the working set: recently accessed, dirty and kernel memory ([resource_metrics.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/metrics/collectors/resource_metrics.go#L51-L63), [collected](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/metrics/collectors/resource_metrics.go#L228-L246), [types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/kubelet/pkg/apis/stats/v1alpha1/types.go#L234-L256), at v1.37.0, the version of kind's node image the management cluster runs).
The table, per container and summed, goes to the test log and the artifacts; [Capacity](https://github.com/lodia-io/lodia/blob/f419d9db/docs/operations.md#capacity) states it.

Then hydrophone v0.8.0, one of the two runners the CNCF names for conformance ([instructions.md](https://github.com/cncf/k8s-conformance/blob/e40cba7bf280b59739c51e314e77b2fb28c6e1d9/instructions.md#L11-L13)), runs the suite in the tenant, as `go run sigs.k8s.io/hydrophone@v0.8.0`: as a `go tool` it would raise `k8s.io/utils` and `k8s.io/kube-openapi` in `go.mod`.
Its flags:

- `--conformance`, the focus `\[Conformance\]` with no skip ([root.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/cmd/root.go#L145-L149), [deploy.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/deploy.go#L96-L104)), what a certification run takes ([instructions.md](https://github.com/cncf/k8s-conformance/blob/e40cba7bf280b59739c51e314e77b2fb28c6e1d9/instructions.md#L32)): every conformance test runs, none is skipped, retried or focused away; `CONFORMANCE_FOCUS` replaces it with `--focus`;
- no `--conformance-image`: hydrophone takes `registry.k8s.io/conformance:<the tenant's version>` from the tenant's server version ([root.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/cmd/root.go#L217-L219));
- `--extra-ginkgo-args=--fail-on-empty=true` with `CONFORMANCE_FOCUS`, so a focus that selects nothing fails ([suite.go](https://github.com/onsi/ginkgo/blob/v2.32.0/internal/suite.go#L527-L530));
- `--parallel 4`, four Ginkgo processes ([flags.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/types/flags.go#L32), [deploy.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/deploy.go#L125-L127)), with no skip added ([cmd.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/conformance/image/go-runner/cmd.go#L33-L40)): the specs marked `Serial` still run alone, on the first process once the others have finished ([ordering.go](https://github.com/onsi/ginkgo/blob/v2.32.0/internal/ordering.go#L174-L192), [suite.go](https://github.com/onsi/ginkgo/blob/v2.32.0/internal/suite.go#L505-L511), [ginkgowrapper.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/e2e/framework/ginkgowrapper.go#L396-L398); Ginkgo v2.32.0 is the version Kubernetes v1.37.0 builds the conformance image with).
  Kind's own parallel conformance jobs run 25 processes on 4 CPUs and skip the serial specs instead ([kind-presubmits.yaml](https://github.com/kubernetes/test-infra/blob/9b2551f8f32815d93a471123109af4ed36ce827a/config/jobs/kubernetes-sigs/kind/kind-presubmits.yaml#L78-L120), [e2e-k8s.sh](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/hack/ci/e2e-k8s.sh#L253-L261), [ginkgo-e2e.sh](https://github.com/kubernetes/kubernetes/blob/v1.37.0/hack/ginkgo-e2e.sh#L181-L193)).
  The suite waits far more than it computes: with one process it took 1h57m on a 16-CPU workstation, where the kind containers kept a third of a CPU busy; with four it took 44 minutes on GitHub's runner of 2 CPUs, and the nightly job 65;
- `--kubeconfig`, the admin kubeconfig, so that hydrophone reaches the tenant as the suite does; the conformance pod in the tenant uses its in-cluster configuration;
- `--output-dir`, the test's artifact directory, where it downloads `e2e.log` and `junit_01.xml` from the pod by exec ([download.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/client/download.go#L38-L50));
- `--disable-progress-status`: the progress report execs into the pod every 30 seconds and stops hydrophone when the log it reads lacks the spec count ([logs.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/client/logs.go#L218-L221), [stops](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/client/logs.go#L80-L81)); the streamed log shows the progress.

Hydrophone exits with the conformance container's exit code ([root.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/cmd/root.go#L185-L199)), which the image's runner sets to 1 when Ginkgo fails ([main.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/conformance/image/go-runner/main.go#L43-L45), [Wait](https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/conformance/image/go-runner/main.go#L84-L87)), and with 1 on an error of its own ([main.go](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/main.go#L27-L29)); the test passes only on 0.
`make conformance` gives the test 110 minutes, and the nightly job has 120.

After the suite the test lists the control plane's pods again and fails unless every container and native sidecar runs in the pod it ran in before the suite, with the restart count it had, since a container started again has a new cgroup and its peak only since then.
It then reads the cAdvisor metrics of the management kubelets, `/metrics/cadvisor`, through the node proxy once, and takes each container's `container_memory_max_usage_bytes`, its cgroup's highest memory since it started ([prometheus.go](https://github.com/google/cadvisor/blob/lib/v0.60.5/lib/metrics/prometheus.go#L521-L528)), so that no peak between two reads is missed.
The table of the peaks beside the idle working sets, per container and summed, goes to the test log and the artifacts, `peak-control-plane.txt`.
