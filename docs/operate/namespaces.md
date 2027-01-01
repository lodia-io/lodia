---
description: "Prepare the namespace of a hosted control plane: Pod Security, quotas and limits, network access, and names behind a shared Gateway."
---

# Prepare a namespace

The pods of a control plane run in the namespace of its `ControlPlane`.
If that namespace refuses a pod during a change, the change stops, and a cluster with a single etcd is down until you lift the refusal.

## Pod Security

Enforce `baseline`, not `restricted`: etcd's pods do not meet that yet.
If you pin its version, pin `v1.32` or newer.

On OpenShift, let the pods run as their own user:

```sh
oc -n team-a create rolebinding lodia-nonroot \
  --clusterrole=system:openshift:scc:nonroot-v2 --group=system:serviceaccounts:team-a
```

## Quotas and limits

Count the pods of a cluster that is changing, not of one at rest:

| | Single | Highly available |
|---|---|---|
| `pods` | 9 | 17 |
| `persistentvolumeclaims` | 1 | 3 |
| `services.loadbalancers`, with that endpoint | 2 | 2 |

Add one pod for the daily [trial restore](../concepts/rehearsed-restores.md), one for every `Backup` in progress, and two for every API server beyond the default.
Volumes that stayed after a deleted cluster count, too, and so do the pods of [components](../guides/access.md#for-a-component) that you run there.

A quota on CPU or memory refuses pods that name no request or limit, and etcd-druid's jobs leave some out.
Put a LimitRange beside it, with a default memory limit of at least 3 GiB:

```yaml
apiVersion: v1
kind: LimitRange
metadata:
  name: defaults
  namespace: team-a
spec:
  limits:
  - type: Container
    default: {memory: 3Gi}
    defaultRequest: {cpu: 50m, memory: 256Mi}
```

If the quota is on `limits.cpu`, add a default for `cpu` of at least 600m, which then slows every container down to it.

A LimitRange of your own has to let through 8 GiB for a container and 17 GiB for a pod, and requests as small as 10m and 16 MiB.
Its memory ratio has to be 64 or more.

A `priorityClassName` in `placement` has to exist, and on GKE a critical one needs [a quota](../install/README.md#on-gke).

With the admission plugins `PodNodeSelector` or `PodTolerationRestriction`, the namespace's annotations have to admit the cluster's `placement`.

## What the pods may reach

By default a control plane's pods reach each other, every public address, and any address at the DNS ports.
etcd's pods also reach any address, a private one too, at the ports of the management cluster's API.
The pods that copy a `Backup` and rehearse a restore reach the bucket as etcd's do, and only the latter reach the cluster's etcd.
Nothing else that is private is open.
Private are `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10`, `169.254.0.0/16`, `240.0.0.0/4`, `fc00::/7` and `fe80::/10`.
The IPv4 ranges are also closed in the IPv6 form that NAT64 gives them, under `64:ff9b::/96`.
Lodia limits no pod of yours: give each component that you run there a policy like [the example's](../examples/componentcredential.yaml).
To allow more, set it in the chart's values.
It holds for all clusters, whoever edits them, so keep it narrow:

```yaml
network:
  storeEgress:             # a bucket on a private address
  - to:
    - ipBlock: {cidr: 10.0.5.0/24}
    ports:
    - {port: 443}
  apiServerEgress:         # a webhook or an identity provider on a private address
  - to:
    - ipBlock: {cidr: 10.0.7.10/32}
    ports:
    - {port: 443}
```

For something that runs in the management cluster, name its pods by label instead of an address, and use the pod's port.

- `network.dnsPorts` is `[53]`.
  On OpenShift it is `[5353]`.
- `network.managementAPIPorts` is `[443, 6443]`, the ports at which etcd's pods find the management cluster's API.
  If yours moves to another port, add the new one first.
- `network.blockCIDRs` takes away addresses outside the private ranges that are yours, such as the nodes' global IPv6 ranges or a VPC on `198.18.0.0/15`.
  Without it, an API server can reach every pod and node there.
  With a NAT64 prefix of your own, list the private IPv4 ranges as they look under it.
  On Azure outside AKS, add `168.63.129.16/32`: the platform serves each machine's own settings there.

A change reaches each cluster in its maintenance window.
A single etcd whose [snapshots fail](alerts.md#lodiabackupnotready) takes its rules at once.

The network policies of EKS itself always let a pod reach its own node, and they filter only the IP family of the cluster.
If that matters to you, run Calico or Cilium.

## Names behind a shared Gateway

A name belongs to the cluster that took it first.
If your tenants do not trust each other, allow each namespace only names of its own, here `*.<namespace>.k8s.example.com`:

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: controlplane-hostnames
spec:
  failurePolicy: Fail
  paramKind:
    apiVersion: v1
    kind: ConfigMap
  matchConstraints:
    resourceRules:
    - apiGroups: [lodia.io]
      apiVersions: [v1alpha1]
      operations: [CREATE]
      resources: [controlplanes]
  variables:
  - name: hostnames
    expression: >-
      has(object.spec.endpoint.gateway) ? [
        object.spec.endpoint.gateway.hostnames.apiServer,
        object.spec.endpoint.gateway.hostnames.konnectivity,
        object.spec.endpoint.gateway.hostnames.tunnel] : []
  validations:
  - expression: "variables.hostnames.all(h, h.endsWith('.' + object.metadata.namespace + '.' + params.data.zone))"
    messageExpression: "'every hostname of endpoint.gateway must end in .' + object.metadata.namespace + '.' + params.data.zone"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: controlplane-hostnames
spec:
  policyName: controlplane-hostnames
  validationActions: [Deny]
  paramRef:
    name: controlplane-hostnames
    namespace: lodia-system
    parameterNotFoundAction: Deny
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: controlplane-hostnames
  namespace: lodia-system
data:
  zone: k8s.example.com
```
