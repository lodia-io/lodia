# Nodes join with plain `kubeadm join`

Decided 2026-10-25.

## Decision

- A machine joins a tenant with the standard `kubeadm join` and a bootstrap token.
  Lodia installs nothing on it, and creates no machines.
- Lodia writes what kubeadm reads in the tenant, such as `cluster-info` and `kubeadm-config`, with the RBAC around it, from templates of its own.
- The tenant's owner makes the tokens, with `kubeadm token create`.
  Lodia makes none.

## Why

- cloud-init, Ansible, Cluster API and every tutorial speak `kubeadm join`, so any Linux machine that can run a kubelet can be a node.
- [kubeadm's types](https://github.com/kubernetes/kubernetes/tree/v1.37.4/cmd/kubeadm/app/apis/kubeadm) live in `k8s.io/kubernetes`.
  That module would tie the operator to one Kubernetes minor and bring all its dependencies, for a few small documents that have versions of their own.

## Rejected

- **An agent of Lodia's on the nodes:** one more thing to install and to trust, where the kubelet's TLS bootstrap already gives a node its identity.
- **Ignition or ready-made images:** they tie the nodes to one family of operating systems.

## Consequences

- Two controllers of the controller manager are off by default, and have to run here.
  `bootstrap-signer-controller` signs `cluster-info` for each token, and `token-cleaner-controller` deletes the expired ones ([bootstrap tokens](https://kubernetes.io/docs/reference/access-authn-authz/bootstrap-tokens/)).
- `kubeadm join` reads `cluster-info` before it has any credentials.
  So that ConfigMap, beside the health paths, is all that the API server shows to anybody.
- Nodes are upgraded after the control plane, and may be up to three minors older ([upgrade-order](upgrade-order.md)).
- Machines come from the owner or from Cluster API, for which [Lodia's provider](https://github.com/lodia-io/cluster-api-provider-lodia) makes the control plane and no machines.

## Code

- `internal/controller/tenant/manifests/bootstrap.yaml` — what kubeadm reads, under [kubeadm's own names](https://github.com/kubernetes/kubernetes/tree/v1.35.0/cmd/kubeadm/app/phases).
- `internal/controller/workloads/render.go` — the two controllers, and the paths that are open to anybody.
- `test/e2e/gate_test.go` — `TestPhase1Gate` joins a real node on every pull request.
