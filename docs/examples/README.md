---
description: "Example ControlPlane manifests for hosted Kubernetes clusters: a single one, high availability, a Gateway, load balancers, OIDC and backups."
---

# Examples

Manifests to start from.
The test suite applies every one of them.

| Manifest | What it shows |
|---|---|
| [`controlplane-single.yaml`](controlplane-single.yaml) | the smallest `ControlPlane`, behind a load balancer |
| [`controlplane-ha.yaml`](controlplane-ha.yaml) | a highly available one behind a shared Gateway, with a maintenance window |
| [`controlplane-loadbalancer-ip.yaml`](controlplane-loadbalancer-ip.yaml) | a load balancer at an address you reserved |
| [`controlplane-loadbalancer-name.yaml`](controlplane-loadbalancer-name.yaml) | a load balancer at a name you keep |
| [`controlplane-oidc.yaml`](controlplane-oidc.yaml) | sign-in through an OIDC provider |
| [`datastoreclass.yaml`](datastoreclass.yaml) | how etcd is stored and backed up |
| [`backup.yaml`](backup.yaml) | a sealed copy of a cluster |
| [`kubeconfigrequest.yaml`](kubeconfigrequest.yaml) | an hour of access for a person |
| [`componentcredential.yaml`](componentcredential.yaml) | a credential of its own for a component beside the cluster, and what its pods may reach |
| [`credentialrotation.yaml`](credentialrotation.yaml) | a new kubelet signer, when nothing has leaked and the old one has to be gone within a week |
