---
description: "Delete a hosted Kubernetes cluster safely: the confirmation it needs, what goes with it, and what stays."
---

# Delete a cluster

Lodia takes no last snapshot.
If you may want the cluster back, [take a `Backup`](backup.md) first, and see that [a cluster starts from it](replace.md).
It stays when the cluster goes.

The disks, load balancers and DNS records that the cluster made in a cloud stay, too.
A cluster that [replaces](replace.md) this one needs them.
If you do not need them, delete inside the cluster first, while its nodes run: claims with their workloads, Services of type `LoadBalancer`, Ingresses and Gateways.

Confirm, then delete:

```sh
kubectl -n team-a annotate controlplane prod-eu --overwrite lodia.io/deletion-confirmed=true
kubectl -n team-a delete controlplane prod-eu
```

Without the annotation the API server refuses, so that a wrong selector or a GitOps tool cannot delete a cluster by accident.
Nothing takes the annotation away again, so keep it out of your templates.

If another object owns the cluster, deleting that object deletes the cluster only once it carries the annotation.

The API servers and the load balancers go first.
etcd follows once the API servers have ended, or after two minutes.
With `--cascade=foreground`, or with [the namespace](#delete-a-namespace), everything goes at once, and the API servers take the 90 seconds of their grace period.
With `--cascade=orphan` the API server refuses, confirmed or not: nothing can take over what such a deletion would leave.

The machines are yours, and the cluster's pods go on running on them.
Run `kubeadm reset` on each, or switch it off.

The cluster's [`ComponentCredential`s](access.md#for-a-component) and [`CredentialRotation`s](rotate-credentials.md) stay.
Delete them, too, or a new cluster of the same name gives the same components access, and an unfinished rotation [rings](../operate/alerts.md#lodiarotationstalled).

## What happens to the data

The `DatastoreClass` decides, by `storage.reclaimPolicy`:

| | `Retain`, the default | `Delete` |
|---|---|---|
| etcd's volumes | stay | are deleted |
| the snapshots in the bucket | stay | are deleted |
| a [`Backup`](backup.md) | stays | stays |

What counts is the policy when the volumes and the snapshots go, after etcd.
Lodia deletes snapshots on S3 and compatible stores only; on others they stay.
To keep the snapshots of one cluster under `Delete`, say so before you delete it:

```sh
kubectl -n team-a annotate controlplane prod-eu lodia.io/keep-snapshots=true
```

Only the cluster's own key can read the Secrets in those snapshots, and it goes with the cluster.
Copy it first, from the Secret `<cluster>-encryption-config`.

Volumes that stayed go on counting against the namespace's quota.
A new cluster of the same name waits until you delete them.
These list every claim with the UID of its cluster, and then the clusters that exist.
A claim whose UID no cluster has is left over, unless the management cluster was restored with new UIDs: then it holds a cluster's data.

```sh
kubectl -n team-a get pvc -L lodia.io/control-plane-uid
kubectl -n team-a get controlplanes -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
```

## When the deletion hangs

The message of `Ready` says what it waits for.

- **A paused cluster** is not deleted until you set `spec.paused: false`.
- **The bucket refuses**, because of its credentials, its permissions or an object lock.
  Mend that, or annotate the cluster with `lodia.io/keep-snapshots=true`, and the deletion goes on within a minute.
- **A pod on a lost node** stays `Terminating`: `kubectl -n team-a get pods -o wide` shows it with its node.
  Once that node is really gone, delete the pod with `--grace-period=0 --force`.
  In an ordinary deletion this is the pod that the message names, while one of the API server holds it up for two minutes at most.
  With `--cascade=foreground` it is every such pod of the cluster, the API server's too, and with the namespace every one in it, named or not.
- **A `ComponentCredential`** goes once the cluster's API takes the deletion of its ServiceAccount and its binding, or the cluster is gone.

Never remove the finalizer `lodia.io/datastore` yourself.
The volumes and snapshots would stay for good, whatever the class says.

## Delete a namespace

Deleting a namespace deletes the clusters and the `Backup`s in it without any confirmation, and on S3 the copies in the bucket, too.
etcd's volumes go with it, whatever `reclaimPolicy` says.
If your tenant namespaces carry a label, guard them with a policy of your own, here for `example.com/tenant`:

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: tenant-namespaces.example.com
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups: [""]
      apiVersions: [v1]
      operations: [DELETE]
      resources: [namespaces]
  validations:
  - expression: "oldObject.metadata.?annotations['lodia.io/deletion-confirmed'].orValue('') == 'true'"
    messageExpression: >-
      'namespace ' + oldObject.metadata.name + ' holds tenants: kubectl annotate namespace ' +
      oldObject.metadata.name + ' --overwrite lodia.io/deletion-confirmed=true'
    reason: Forbidden
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: tenant-namespaces.example.com
spec:
  policyName: tenant-namespaces.example.com
  validationActions: [Deny]
  matchResources:
    objectSelector:
      matchExpressions:
      - key: example.com/tenant
        operator: Exists
```

## Delete Lodia's CRDs

Do this before you uninstall the chart, which keeps the CRDs and every cluster.
Without Lodia no deletion ends, and nothing asks for a confirmation.

Deleting the CRD of `ControlPlane`s deletes all of them at once, so it needs the same confirmation, on the CRD:

```sh
kubectl annotate crd controlplanes.lodia.io --overwrite lodia.io/deletion-confirmed=true
kubectl delete crd controlplanes.lodia.io
```

The CRD `backups.lodia.io` is guarded the same way: with it go all `Backup`s and, on S3, their copies in the bucket.
