# The API server reaches the nodes through konnectivity, and its rollout waits for the agents

Decided 2026-10-25.

## Decision

- **Nodes open every connection, and nothing dials into one.**
  Their agents keep a tunnel to the konnectivity-server beside each API server.
  What the API server sends to kubelets, aggregated APIs and webhooks that name a Service goes back through it.
  A webhook that names a URL is dialed from the API server's own pod, as far as its egress policy allows.
  Traffic for a kubelet takes the agent on its own node, so nodes need not reach each other.
  With `agent.mode: Deployment` any agent takes it, so every kubelet has to be reachable from an agent's node.
- **konnectivity has a Service of its own, which publishes a pod before it is ready and while it stops.**
  The API server's Service follows readiness.
- **A gate, an init container, holds the start of kube-apiserver** until the konnectivity-server beside it has the tenant's ready agents, for at most a minute.
- **A replica that is told to stop serves for 15 seconds more**, in a `preStop` sleep.

## Why

- konnectivity is Kubernetes' own way to nodes that cannot be dialed ([setup](https://kubernetes.io/docs/tasks/extend-kubernetes/setup-konnectivity/)).
- A new API server would otherwise serve before any agent has reached it, and fail every call to a tenant's webhook.
  The agents can reach it in time only because its Service publishes it early.
- kube-apiserver closes its connection to the token signer on SIGTERM ([kubernetes#142980](https://github.com/kubernetes/kubernetes/issues/142980)).
  With `--shutdown-delay-duration` in place of the sleep every request for a token failed meanwhile, and a controller manager that became leader then exited.

## Rejected

- **A VPN between the control plane and the nodes:** konnectivity does it, with no open port on a node.
- **`--shutdown-send-retry-after`:** while a replica drains it answers every request with 429 ([with_retry_after.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/server/filters/with_retry_after.go#L55-L105)), and without it no request is lost either.
- **Agents with `--sync-forever`:** each would dial again every second for as long as it runs ([clientset.go](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.0/pkg/agent/clientset.go#L227-L236)).

## Consequences

- A rollout of the API server loses no request, neither from outside the tenant, nor from its pods, nor to its webhooks.
  That holds for a client that follows `Retry-After`, as client-go does: a replica that drains can answer 503 with it.
  Under `externalTrafficPolicy: Local` it also takes [a load balancer that is quick enough](../install/endpoints.md#the-callers-address).
- **What carries the agents' connections has to route on an endpoint's `ready`**, which that Service sets on every pod.
  Envoy Gateway drains a pod that is not serving, whatever `ready` says ([route.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/route.go#L3374-L3383)).
  So Lodia writes a `BackendTrafficPolicy` that sends them to the Service's own address, until Envoy Gateway goes by `ready` (`todo.md`).
  Before 1.8 Envoy Gateway does nothing with the policy's `routingType` ([v1.8.0.yaml](https://github.com/envoyproxy/gateway/blob/v1.8.0/release-notes/v1.8.0.yaml#L23)), hence the version that [the installation](../install/endpoints.md#gateway) asks for.
- Only the tenant's API says which agents there are, so the gate passes after three seconds without an answer.
  It passes after one second when every try was refused, which is what a Service without an endpoint does ([proxier.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/proxy/iptables/proxier.go#L893-L901)).
  So does a replica whose API server has just exited, until its endpoint is gone.
  A timeout, a reset or any answer puts the three seconds back for good.
  A tenant whose only replica was lost therefore serves again before its agents are back.
- The gate guards this rollout alone.
  A konnectivity-server that restarts, or an agent that stops, fails what is under way through it.
  Before konnectivity v0.37, the one for Kubernetes 1.37, an agent that stops does not tell its servers at once ([client.go](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.2/pkg/agent/client.go#L575-L592)), and loses new calls, too.
- A pod on a lost management node stays in the Service until it is deleted, and an agent that dials it waits in vain.
  So somebody has to [let the node go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost).

## Code

- `internal/konnectivitygate` — when the gate opens, held by `gate_test.go`.
- `internal/controller/workloads/render.go` — the two Services, the sidecars, the `preStop` sleep and the pod's grace.
- `internal/controller/tenant/manifests/konnectivity.yaml` — the agents.
- `test/e2e` — `TestPhase1Gate`, `TestGatewayGate` and `TestLoadBalancerGate` roll the API server under constant requests and want none lost.
