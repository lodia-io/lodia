# Examples

Each file is a manifest the CRDs accept; the e2e suite applies every one of them ([`TestExamplesOnAKindCluster`](../../../test/e2e/README.md)).

- [`controlplane-single.yaml`](controlplane-single.yaml): the smallest `ControlPlane`, one replica of everything and a dedicated etcd, behind a LoadBalancer Service.
- [`controlplane-ha.yaml`](controlplane-ha.yaml): a highly available `ControlPlane` behind a shared Gateway.
- [`controlplane-loadbalancer-ip.yaml`](controlplane-loadbalancer-ip.yaml): a `ControlPlane` behind its own load balancers at an address the platform reserved.
- [`controlplane-loadbalancer-name.yaml`](controlplane-loadbalancer-name.yaml): a `ControlPlane` behind its own load balancers at names the platform keeps.
- [`controlplane-oidc.yaml`](controlplane-oidc.yaml): a `ControlPlane` whose people log in with an OIDC provider's tokens.
- [`datastoreclass.yaml`](datastoreclass.yaml): a `DatastoreClass`, what a dedicated etcd looks like.
- [`backup.yaml`](backup.yaml): a `Backup`, a sealed copy of a tenant's etcd in its class's store.
- [`kubeconfigrequest.yaml`](kubeconfigrequest.yaml): a `KubeconfigRequest`, an hour of access with a key of the requester's own.
- [`credentialrotation.yaml`](credentialrotation.yaml): a `CredentialRotation`, the client CA of a tenant replaced.
