---
description: "Copy the workloads and volumes of a hosted Kubernetes cluster into a second one with Velero."
---

# Clone a cluster

To run a copy beside the original, use [Velero](https://velero.io/), and not a [`Backup`](backup.md), from which only a [replacement](replace.md) can start.

1. [Create](create.md) an ordinary cluster and join its nodes.
2. Install Velero in both, with its node agent and the same bucket, read-only in the copy.
3. Back up the original while running pods mount all its volumes.
   Of any other the copy gets an empty one or, under `Retain`, the original's own disk:

    ```sh
    velero backup create prod-eu --include-cluster-resources=true --default-volumes-to-fs-backup \
      --exclude-namespaces kube-system,kube-public,kube-node-lease \
      --exclude-resources certificatesigningrequests.certificates.k8s.io,podcertificaterequests.certificates.k8s.io
    ```

4. Restore it in the copy, but leave out what acts outside the cluster, such as external-dns.
   In the copy it would start at once and change the original's records:

    ```sh
    velero restore create --from-backup prod-eu --exclude-namespaces external-dns
    ```

5. Install those controllers anew, with credentials and an owner ID of their own.
