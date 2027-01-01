# End-to-end tests

A run installs Lodia from the checkout, with its chart, on a kind cluster.
There it makes tenants, the clusters that Lodia hosts, and joins nodes with `kubeadm`.

## What each run proves

Decisions, `todo.md` and comments call some runs gates.
The minutes are the whole job's.

| `make` | CI, minutes | Test | It proves |
|---|---|---|---|
| `e2e` | PR, 19 | `TestPhase1Gate` | **The phase 1 gate.** A tenant is `Ready` within 90 seconds, a node joins, `logs`, `exec` and `port-forward` reach its pods, and an API server rollout loses no request. A renewed certificate reaches the running konnectivity-server. Network policies limit the control plane's egress. Kubeconfigs follow RBAC. A deletion needs its confirmation, and the API server ends before the `Etcd`. A component's credential works through the tenant's Service, and ends within 15 seconds of its deletion. A deleted CoreDNS comes back. Every minor's CoreDNS forwards zones, except the cluster's, and follows edits. **G7.** The operator's leader serves the tenants' metrics, to those allowed. |
| | | `TestStructuredAuthenticationOnKind` | A token of an OIDC provider, in the tenant or beside Lodia, signs a user in, and another provider needs no restart. |
| | | `TestAuditOnKind` | The audit log holds a request as its policy says, also after an edit. Core Events above a limit are refused, and no other request. Namespaces without a label are `restricted`, `kube-system` excepted. |
| | | `TestDatastoreOnKind` | etcd moves to new certificates of the same CA. With etcd down, a deletion waits for no API server. |
| | | `TestAPIServerOnKind`, `TestOperatorFromTheChart` | The operator's pods and a control plane's, all but etcd's, pass Pod Security `restricted`. |
| | | `TestExamplesOnAKindCluster` | The installed CRDs accept [the examples](../../docs/examples/). |
| `e2e-upgrade` | PR, 10 | `TestMinorUpgradeGate` | **G1.** A minor upgrade loses no request, keeps the tenant `Ready` and runs no part newer than the API server, or stops at its rehearsal with the API server untouched. |
| `e2e-ha` | PR, 12 | `TestHighAvailabilityGate` | **G2.** A highly available tenant spreads over the zones, and stays `Ready` when an API server pod or etcd's leader goes, and takes writes again within 10 seconds. Both API servers end before its `Etcd`. |
| `e2e-restore` | PR, 17 | `TestRestoreGate` | **G3.** A `Backup` is `Ready` once a Job restored its copy, and `Failed` without the seal. Another Job finds the source's data in its own snapshots. A tenant restored from it has its source's data and none of its credentials, and passes 16 conformance tests. It runs no controllers and issues no component's credential until the source is gone. |
| `e2e-restore` | PR's `e2e-snapshots`, 15 | `TestDeletedTenantSnapshots` | A deleted tenant or `Backup` leaves nothing in the bucket, old versions and unfinished uploads included. |
| | | `TestSnapshotCompaction` | etcd-druid's compaction reaches the bucket through its network policy. |
| `e2e-maintenance` | PR, 10 | `TestOperatorUpgradeInWindows` | **G5.** A release of Lodia changes a tenant only in its maintenance window, or at once with an edit by its owner. |
| `e2e-gateway` | PR, 14 | `TestGatewayGate` | **The gateway gate.** Behind a shared Gateway each hostname has one owner, nodes and pods reach the API, and its rollout loses no request. |
| | | `TestPublicDiscoveryOnKind` | A running tenant's ServiceAccount issuer becomes public without a refused token, and outsiders can verify its tokens. |
| `e2e-loadbalancer` | PR, 16 | `TestLoadBalancerGate` | **The loadBalancer gate.** Nodes and pods reach the API behind a load balancer, by address or name. A wrong address is reported. Under `Local` the audit log names the caller. A deletion takes the balancers first. |
| `e2e-hold` | `nightly-hold`, 30 | `TestControllerManagerHold` | **G4.** When both nodes lose the API for ten minutes, no pod is evicted. When one of the two does, its pods move. |
| `e2e-gateway-g6` | `nightly-gateway`, 10 | `TestGatewayOverhead` | **G6.** The Gateway adds less than 5 ms to a request's p99, and the tunnel on new connections at most 2.2 times what a direct one takes. |
| `e2e-gateway-rotation` | `nightly-gateway`, 25 | `TestGatewayClusterCARotation` | Behind a Gateway, rotating the cluster CA loses no request, and a flood leaves the tunnel up. |
| `conformance` | `nightly`, 60 | `TestConformance` | On each minor, a tenant with two nodes passes Kubernetes' whole conformance list. Its control plane's idle CPU, idle memory and peak memory are recorded. |
| `conformance-gateway` | `nightly-gateway`, 52 | `TestGatewayConformance` | The same behind the Gateway. |
| `e2e-ha` | `nightly-ha`, 13 | `TestHighAvailabilityRemovedAndRestored` | A tenant goes from three etcd members to one and back, `Ready` on the way back. |
| `e2e-upgrade` | `nightly-upgrade`, 13 | `TestMinorUpgradeChain` | An upgrade over two minors takes them in turn, each after a `Backup`, and the older nodes stay. |
| `e2e-upgrade-ha` | `nightly-upgrade`, 15 | `TestHighAvailabilityUpgrade` | A minor upgrade of a highly available tenant loses no request. Then a `Backup`, taken as its class moves to another prefix, is restored by its Job, with a full snapshot in the new place. |
| `e2e-maintenance` | `nightly-upgrade`, 11 | `TestFleetLimitInQueueOrder` | With a fleet limit of one, a release reaches four tenants one by one, in their order. |
| `e2e-maintenance` | `nightly-etcd-druid`, 11 | `TestEtcdDruidUpgradeUnderAHeldTenant` | Unless a certificate is renewed, a new etcd-druid changes a tenant's etcd only in its window, once, after the old one is gone. |
| `e2e-restore` | `nightly-restore`, 22 | `TestOneMemberRestoredThroughDeltas` | A lone etcd member that loses its volume comes back from its snapshots, and the tenant shows nothing that was lost. When a delta is missing from the bucket, `BackupReady` turns `False`, and `True` again after a `Backup`. |
| `e2e-restore` | `nightly-full-etcd`, 15 | `TestAFullEtcdTakesWritesAgain` | `Ready` names a full etcd, and Lodia frees and saves it after a deletion. |
| `e2e-last-release` | `nightly-last-release`, 15 | `TestUpgradeFromTheLastRelease` | A highly available tenant of the last release moves to the tested one, stays `Ready` and loses no request. |
| `e2e-rotation` | `nightly-rotation`, 56 | `TestCARotations` | Rotating any key or CA keeps nodes `Ready`, joins and, etcd's CA aside, requests. What the old ones signed or opened ends, [the runbook's](../../docs/runbooks/ca-key.md#when-the-operator-is-down) kubeconfig too. Only rejoined nodes outlive the kubelet signer. |
| `e2e-rotation` | `nightly-rotation`, 43 and 40 | `TestKeysLostUnderTwoNodes`, `TestTheManagementClusterFromYesterday` | The pages' commands bring back lost keys, also after the management cluster's restore. |
| `e2e-every-rotation` | `nightly-rotation`, 41 | `TestEveryRotationAtOnce` | Behind a Gateway, eight rotations at once lose no request. |

A step's name says what it proves: `grep 'Assess(' test/e2e/gate_test.go` lists the first test's.

No run proves the network policies on another engine than kind's kindnet.

## Run one yourself

You need Go, a running Docker, and Helm, no older than [CONTRIBUTING](../../CONTRIBUTING.md#build-and-test) names.
CI gives each run 4 CPUs and 16 GB.

The tests dial into docker's network `kind`, which [Docker Desktop](https://docs.docker.com/desktop/features/networking/networking-how-tos/#per-container-ip-addressing-is-not-possible) hides from a Mac.
Run `make` there in a Linux container with these tools, docker's socket and `--network host`.

```sh
make e2e                              # what CI runs of this target on a pull request
make e2e E2E_RUN=TestAuditOnKind      # one test of a target, a nightly one too
make e2e E2E_CLUSTER=lodia-e2e-two    # in a cluster of that name, not lodia-e2e-local

# only the Kubernetes tests that match, in a quarter of an hour
make conformance CONFORMANCE_FOCUS='Pods should support retrieving logs from the container over websockets'
```

The kubeconfig and the artifacts go to `work/e2e/<cluster>/`, and `make` deletes the cluster at the end.
The suite [refuses](../../docs/decisions/e2e-on-a-named-cluster.md) a cluster whose name does not begin with `lodia-e2e`.
To keep one between runs, make it yourself:

```sh
mkdir -p work/e2e
go tool kind build node-image v1.38.0 --image lodia.local/kindest-node:v1.38.0
go tool kind create cluster --name lodia-e2e-dev --image lodia.local/kindest-node:v1.38.0 --kubeconfig work/e2e/dev.kubeconfig
E2E_KUBECONFIG=$PWD/work/e2e/dev.kubeconfig E2E_NODE_IMAGE=lodia.local/kindest-node:v1.38.0 E2E_DUMPS=$PWD/work/e2e/dumps \
  go test -v -count=1 -timeout 30m -tags e2e ./test/e2e/... -run TestAuditOnKind
go tool kind delete cluster --name lodia-e2e-dev --kubeconfig work/e2e/dev.kubeconfig
```

Without `--kubeconfig` kind writes into your own.
kind has no image of Kubernetes 1.38 yet, so the second line builds one; the suite's nodes take it from `E2E_NODE_IMAGE`.
Another target's tags and time are its `E2E_TAGS` and `E2E_TIMEOUT` in the `Makefile`, and its `E2E_KIND_CONFIG` goes into kind's `--config`.
Lodia stays installed, and looks for the Gateway's kinds only when it starts, so the tags `gateway` and `hold` need a new cluster.

An interrupted run can leave its cluster and nodes behind:

```sh
go tool kind delete cluster --name lodia-e2e-local --kubeconfig work/e2e/lodia-e2e-local/kubeconfig
docker rm --force --volumes $(docker ps --all --quiet --filter label=io.lodia.e2e.cluster=lodia-e2e-local)
```

## When one fails

Each job uploads its artifacts, and `gh run download <run id>` fetches them.
`make` leaves the same in `work/e2e/<cluster>/_artifacts/`.

| Path | Holds |
|---|---|
| `dumps/failure/` | the management cluster at the first failure, before anything was cleaned up |
| `dumps/timeout/` | the same, four minutes before the time is over |
| `objects/` in a dump | every object but Secrets and CRDs, events too |
| `logs/<namespace>/<pod>/` in a dump | the log of each container, and `<container>.previous.log` if it restarted |
| `containers/` in a dump | the console and the journal of each joined node |
| `test/e2e/<test>/` | what a test writes: the tables of G6 and of conformance, hydrophone's `e2e.log` and `junit_01.xml` |

A dump does not look inside a tenant: the nodes' journals and the API server's log show that.

Where to look first:

1. The job's log, at `the dump failure is in`.
   Beside it stands what the step waited for and saw last.
2. `objects/controlplanes.lodia.io.yaml`, for the first [condition](../../docs/reference/conditions.md) that is not true.
3. `logs/lodia-system/`, for etcd-druid and the operator, of whose replicas only the leader works.
4. `containers/`, if a node is not `Ready` or a tenant's pod does not start.

A second run mostly passes:

- **An image did not come:** `objects/events.yaml` or the job's log has the registry's answer, mostly `429 Too Many Requests`.
- **`nightly-restore`, `mismatched event revision` in the log of `backup-restore`:** an open defect of etcd-backup-restore ([`todo.md`](../../todo.md#etcd-druid-and-etcd-backup-restore)).

A run may take its target's `E2E_TIMEOUT`, and the job 5 to 15 minutes more, to upload the dump.

## What it allows, and why

A loop is a client that sends 20 requests a second through a step, from outside the tenant or from a pod in it.
Half of them take a new connection each, and half share one.

For now:

- **G2, `nightly-last-release` and `TestEveryRotationAtOnce`: each loop may lose one request on each kind of connection when a member of etcd goes.**
  It is answered 500, since etcd ends calls without a status when it stops ([`loops.go`](loops.go)).
  This ends once etcd-druid gives etcd's gRPC a listener of its own ([`todo.md`](../../todo.md#etcd-druid-and-etcd-backup-restore)).
- **`nightly-ha`: `Ready` may drop while high availability is taken away.**
  etcd-druid then restarts the last member ([`todo.md`](../../todo.md#asks-of-other-projects)).
- **`nightly-last-release`: it skips itself while the newest release is the one that the test names as broken on purpose.**
  Until the API is frozen a change [may break](../../docs/reference/versions.md#the-api) tenants, but a release waits until the test runs again.

For good:

- **Every loop: an answer may come on the second try**, after a `Retry-After`: Lodia promises [no more](../../docs/decisions/konnectivity.md#consequences).
- **G2 and `nightly-last-release`: `Ready` may be away for five seconds**, the time between two of Lodia's probes.
- **G2: the loop that writes into etcd may lose requests for ten seconds when the leader goes**, until the members have another.
  Every other loop changes nothing.
- **The gateway gate: requests may fail while `apiserver-proxy` is replaced**, since the old proxy takes its open connections along.
- **`TestPublicDiscoveryOnKind`: a call may get no answer.**
  Only a refused token fails the test.
- **`nightly-etcd-druid`: etcd-druid may reconcile once more than asked**, from its cache, and change nothing.
- **The fleet limit: a tenant may take a slot that nobody waits for**, if it is the first, or lost `Ready` while it waited.
- **G4: the times have a margin.**
  A node turns `Unknown` after 60 seconds without a renewal.
  Its last one can be [10.4 seconds](../../internal/operator/config.go) older than the cut, and the controller manager looks every five, so the test takes 49.6 to 70.
  The pods go within 15 seconds of the 300 that they tolerate.

## Why it is done this way

- **`kubeadm join` ignores `SystemVerification`**, which finds [no configuration of the kernel](https://github.com/kubernetes/system-validators/blob/v1.12.1/validators/kernel_validator.go#L191-L245) on GitHub's runners.
  [The OS and the cgroups](https://github.com/kubernetes/kubernetes/blob/v1.37.0/cmd/kubeadm/app/preflight/checks_linux.go#L48-L54) are checked under that name, too, so what they refuse is only a warning.
- **`forward` makes a port-forward for each connection**, since client-go ends one, with all that goes through it, at [the first error](https://github.com/kubernetes/client-go/blob/v0.37.1/tools/portforward/portforward.go#L543-L551).
- **A tenant behind the Gateway is dialed by address, with its hostname as the TLS server name.**
  Nothing on a runner resolves `lodia.test`, and `exec` and `port-forward` [ignore](https://github.com/kubernetes/client-go/blob/v0.37.1/transport/spdy/spdy.go#L39-L54) a configured `Dial`.
- **Envoy, the S3 store and `busybox` come from `mirror.gcr.io`:** Docker Hub [counts pulls by address](https://docs.docker.com/docker-hub/usage/pulls/), and runners share theirs.
- **G4 gives Envoy's Service `externalTrafficPolicy: Cluster`.**
  The Gateway has the control plane node's address, and [with more nodes](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/cluster/internal/create/actions/kubeadminit/init.go#L124-L126) a taint keeps Envoy off it.
  With Envoy Gateway's default, [`Local`](https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/shared_types.go#L376-L381), nothing would answer there.
- **G5 tags the second signer `e2e-b`:** ko builds the same image from the same source, and only another name rolls the API server.
- **`nightly-etcd-druid` pauses etcd-druid's Deployment**, as if mid-rollout, so that only Lodia's wait can hold its request back.
  It moves the image's tag alone, since both releases' charts have [the same templates](https://github.com/gardener/etcd-druid/compare/v0.39.2...v0.40.1): look again when the version moves.
- **`nightly-restore` updates a Deployment a hundred times before it deletes the volume.**
  So the API server has seen revisions that the restored etcd gives out again, and misses what comes at them until it restarts.
  That has to be Lodia's doing: when it restarts by itself, the test gives up.
- **`TestSnapshotCompaction` takes no `Backup`, and the daily snapshot comes 12 hours later:** either would race with the compaction.
- **`TestPublicDiscoveryOnKind` makes a connection for each call**, so that every replica meets tokens that another one signed.
- **hydrophone runs with `--disable-progress-status`:** its report [ends the run](https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/conformance/client/logs.go#L218-L221) when the log has no number of tests yet.
