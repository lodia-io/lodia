---
description: "Replace the cluster CA of a hosted Kubernetes cluster after its key leaked, find the nodes that still trust the old one, and replace them."
---

# Rotate the cluster CA

The cluster CA proves the API server to the nodes and to every kubeconfig.
Whoever has its key can pass for the API server, and run commands in every pod.

Rotate it when that key has leaked.
If the key is lost, start with [the runbook](../runbooks/ca-key.md#cakey-cluster).

```yaml
apiVersion: lodia.io/v1alpha1
kind: CredentialRotation
metadata:
  name: prod-eu-cluster-ca-2026-12
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
  credential: ClusterCA
  requestedBy: alice
```

```sh
kubectl -n team-a wait credentialrotation/prod-eu-cluster-ca-2026-12 --for=condition=Ready --timeout=1h
```

It takes some 20 minutes, and nobody is cut off.
Nodes, pods and kubeconfigs go on with the old CA, which leads them to the new one.

Then [copy the CA keys](../operate/ca-keys.md) again.

## After the rotation

If nothing leaked, you are done.
If the key leaked, whoever still trusts the old CA can still be deceived, so replace:

1. **Every node that joined before the end of the rotation**, or in the quarter of an hour after it:

    ```sh
    kubectl -n team-a get credentialrotation prod-eu-cluster-ca-2026-12 -o jsonpath='{.status.completionTime}{"\n"}'
    kubectl --kubeconfig prod-eu.kubeconfig get nodes --sort-by=.metadata.creationTimestamp
    ```

    [Join](join-nodes.md) a new machine, or run `kubeadm reset` on the old one, delete its Node, and join it again.

2. **Every kubeconfig from before it**, also those that CI or a dashboard holds.
3. **Every join command and bootstrap configuration that you keep.**
   One that names the hash of the old CA joins nothing any more.
4. **What runs beside the cluster** with a [`ComponentCredential`](access.md#for-a-component) and reads its CA only once: restart it.

## Which nodes still trust the old CA

A node can be younger than what it trusts, as when it joined by a file of your own or its Node was deleted while it was off.
Each kubelet says which CAs it trusts, to whoever can reach its port:

```sh
for ip in $(kubectl --kubeconfig prod-eu.kubeconfig get nodes \
  -o jsonpath='{.items[*].status.addresses[?(@.type=="InternalIP")].address}'); do
  echo "$ip" $(openssl s_client -tls1_2 -connect "$ip:10250" < /dev/null 2> /dev/null | grep 'CN *= *cluster-ca')
done
```

This is the new one:

```sh
kubectl -n team-a get secret prod-eu-ca-bundle -o jsonpath='{.data.ca\.crt}' | base64 -d | openssl x509 -noout -subject
```

On Kubernetes 1.35 a kubelet names those that it read when it last started.

## A machine that cannot be replaced

Run this on it as root, in bash:

```sh
conf=/etc/kubernetes/kubelet.conf
server=$(sed -n 's/^ *server: //p' $conf)
ca=$(curl -sf --cacert /etc/kubernetes/pki/ca.crt $server/api/v1/namespaces/kube-public/configmaps/cluster-info |
  grep -o 'certificate-authority-data: [A-Za-z0-9+/=]*' | cut -d' ' -f2)
[ -n "$ca" ] &&
  sed -i "s|certificate-authority-data: .*|certificate-authority-data: $ca|" $conf &&
  base64 -d <<< $ca > /etc/kubernetes/pki/ca.crt &&
  systemctl restart kubelet
```

After a leak, compare `openssl x509 -noout -fingerprint -in /etc/kubernetes/pki/ca.crt` with that of `prod-eu-ca-bundle`: a thief could have answered this request, too.
Then delete the pods of the node, since some read the CA only when they start.

## After several rotations

The new CA leads back to the four before it.
So the fifth rotation cuts off a node or a kubeconfig that has followed none of the four before.

A client built on GnuTLS that trusts only the newest CA refuses the cluster from the second rotation on.
