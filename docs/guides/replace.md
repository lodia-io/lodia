---
description: "Restore a Kubernetes cluster from a Backup: a new control plane starts from it and takes the place of the old one."
---

# Replace a cluster

A running cluster cannot go back in time.
Instead, a new one starts from a [`Backup`](backup.md) and takes the place of the old one, with the same objects, volumes and load balancers.
Two such clusters must never work at once.
So the new one answers requests, but its controllers wait until the old one is gone and you release it.

1. Create it in the same namespace, with the same minor version, address ranges and cluster domain.
   Its `DatastoreClass` needs the same bucket and a quota that is not smaller:

    ```yaml
    spec:
      restoreFrom:
        backupRef: {name: prod-eu-before-migration}
    ```

    If external-dns writes the endpoint's names, give them as `host`, but leave its annotations out until step 3 is done.
    With them, the running cluster's names would lead to both.

    Leave `spec.apiServer.authentication.jwt` out until the release, since the release does not hold back the components that sign in through it.
    Or stop them before the new cluster holds the endpoint.

2. Get a [kubeconfig](access.md#a-kubeconfig-for-an-hour) with `cluster=prod-eu-2`, and with `expirationSeconds: 86400`, since it has to last until the end.
   Its last command fails while the old cluster holds the endpoint, so look at the new one through a port-forward:

    ```sh
    kubectl -n team-a port-forward service/prod-eu-2-kube-apiserver 6443:443 &
    new() { kubectl --kubeconfig prod-eu-2.kubeconfig --server https://127.0.0.1:6443 "$@"; }
    new get namespaces
    ```

3. If the old cluster still answers, save its Nodes, since the new one starts without them, and so without your labels and taints:

    ```sh
    kubectl --kubeconfig prod-eu.kubeconfig get nodes -o yaml > nodes.yaml
    ```

    If you kept `authentication.jwt`, stop the components that sign in through it.
    Then [delete](delete.md) the old cluster, and add the annotations that you left out.
    If it runs on another management cluster, stop it there: Lodia does not see it.

4. [Make it safe](#before-you-release-it) to let the controllers go.
5. Release it:

    ```sh
    kubectl -n team-a patch controlplane prod-eu-2 --type merge \
      -p '{"spec":{"restoreFrom":{"release":"Released"}}}'
    ```

6. Run `kubeadm reset` on every old node, or switch it off: until then its pods run on and write to the same volumes.
   Then [join the nodes](join-nodes.md), give them their labels and taints back, and hand out new kubeconfigs: the new cluster has new CAs.

If the `ControlPlane` of the old cluster is already gone, only step 3 falls away, so leave no annotations out in step 1.
Its disks, load balancers and DNS records are still there.

If you only wanted to see that the `Backup` restores, delete the new cluster after step 2, and never release it.

## Before you release it

The moment the controllers start, they tidy up what the old cluster left, and some of that lives outside: disks, load balancers, DNS records.
The message of `ControllersLeading` counts what they will act on.

First save what you will bring back at the end, with the `new` from above.
Do it only once: a second run would save what the steps below have changed.

```sh
new get pvc,deployments,daemonsets,statefulsets,validatingwebhookconfigurations,mutatingwebhookconfigurations \
  -A -o yaml > before.yaml
new get pv --no-headers -o custom-columns=:.metadata.name,:.spec.persistentVolumeReclaimPolicy > volumes.txt
new get volumesnapshotcontents --no-headers -o custom-columns=:.metadata.name,:.spec.deletionPolicy > contents.txt
new get cronjobs -A --no-headers -o custom-columns=:.metadata.namespace,:.metadata.name,:.spec.suspend > cronjobs.txt
```

Then, in this order:

1. Delete the webhooks that call a URL, and those that fail closed: without nodes they refuse the next steps.

    ```sh
    new get validatingwebhookconfigurations,mutatingwebhookconfigurations -o jsonpath=\
    '{range .items[*]}{.kind}/{.metadata.name}:{range .webhooks[*]} [{.failurePolicy} {.clientConfig.url}]{end}{"\n"}{end}'
    ```

2. Delete the controllers that act on your cloud with credentials of their own, such as a cloud controller manager, CSI drivers and external-dns.
   The message does not count them.
   Scale those hosted beside the cluster to zero until the nodes are back, but not Cluster API, which makes the nodes.
   Give each a [credential](access.md#for-a-component) of the new cluster, such as `prod-eu-2.ccm`, which gets its token at the release, and delete the old cluster's.
3. Keep every disk and snapshot, and stop the CronJobs:

    ```sh
    new get pv -o name | while read -r pv; do
      new patch "$pv" --type merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'; done
    new get volumesnapshotcontents -o name | while read -r content; do
      new patch "$content" --type merge -p '{"spec":{"deletionPolicy":"Retain"}}'; done
    new get cronjobs -A --no-headers | while read -r ns name rest; do
      new -n "$ns" patch cronjob "$name" --type merge -p '{"spec":{"suspend":true}}'; done
    ```

4. Delete the claims that still wait for a disk, or they may get one of the old cluster:

    ```sh
    new get pvc -A --no-headers | awk '$3 == "Pending" {print $1, $2}' | while read -r ns name; do
      new -n "$ns" delete pvc "$name" --wait=false; done
    ```

Until the release, delete no namespace and no Service of type `LoadBalancer`.
Once the nodes are back, look at `new get pv`.
A volume that is `Released` has lost its claim, and under `Delete` its disk goes, too: if you need it, take its line out of `volumes.txt`.
Then put back what the steps changed and deleted:

```sh
while read -r pv policy; do
  new patch pv "$pv" --type merge -p '{"spec":{"persistentVolumeReclaimPolicy":"'"$policy"'"}}'; done < volumes.txt
while read -r content policy; do
  new patch volumesnapshotcontent "$content" --type merge -p '{"spec":{"deletionPolicy":"'"$policy"'"}}'; done < contents.txt
while read -r ns name suspend; do
  new -n "$ns" patch cronjob "$name" --type merge -p '{"spec":{"suspend":'"$suspend"'}}'; done < cronjobs.txt
kubectl patch --local -f before.yaml --type merge -o json \
  -p '{"metadata":{"resourceVersion":null,"uid":null,"annotations":{"kubectl.kubernetes.io/last-applied-configuration":null}}}' |
  new create -f -
```

A CronJob that missed a run starts one at once.
The last command makes only what is gone, and says `AlreadyExists` of the rest.

Never use `kubectl replace --force` for it: that makes the claims and volumes anew, and Kubernetes then deletes the disks.

Then start the components beside the cluster with the Secrets of their new credentials, and let their NetworkPolicies reach the new cluster.
