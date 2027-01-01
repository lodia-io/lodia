---
description: "Replace the cluster CA of a hosted Kubernetes cluster after its key leaked, find the nodes that still trust the old one, and replace them."
---

# Rotate the cluster CA

The cluster CA proves the API server to the nodes and to every kubeconfig.
Whoever has its key can pass for the API server, and run commands in every pod.

Rotate it when that key has leaked, or a certificate of this CA, such as `<cluster>-apiserver-serving`.
If somebody may have used it, [that is not enough](rotate-credentials.md#if-it-may-have-been-used).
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

It takes some 20 minutes, and nobody is cut off but [who has followed none of the four before it](#after-several-rotations).

Then [copy the CA keys](../operate/ca-keys.md) again.

## After the rotation

If nothing leaked, only 3 is left.
Otherwise whoever still trusts the old CA can still be deceived, so replace:

1. **Every kubeconfig from before it**, also those that CI or a dashboard holds.
   Begin with these: with an old one, `kubeadm` prints a join command that joins nothing.
2. **Every node that joined before the end of the rotation**, or in the quarter of an hour after it:

    ```sh
    kubectl -n team-a get credentialrotation prod-eu-cluster-ca-2026-12 -o jsonpath='{.status.completionTime}{"\n"}'
    kubectl --kubeconfig prod-eu.kubeconfig get nodes --sort-by=.metadata.creationTimestamp \
      -o custom-columns=NAME:.metadata.name,JOINED:.metadata.creationTimestamp
    ```

    [Join](join-nodes.md) a new machine, or run `kubeadm reset` on the old one, delete its Node, and join it again.

3. **Every join command and bootstrap configuration that you keep**, also that of a MachinePool.
   One that names the hash of the old CA joins nothing any more.
4. **What runs beside the cluster** with a [`ComponentCredential`](access.md#for-a-component) and reads its CA only once: restart it.

On Kubernetes 1.38 restart the DaemonSet `kube-proxy`, too, or it may [wait on a dead connection](https://github.com/kubernetes/kubernetes/issues/145265) for many minutes.

Kubernetes writes the new CA into each namespace, but a webhook or a policy of yours may refuse that.
This names those where the pods still trust the old one:

```sh
kubectl --kubeconfig prod-eu.kubeconfig get configmaps -A --field-selector metadata.name=kube-root-ca.crt \
  -o go-template='{{range .items}}{{.metadata.namespace}} {{index .data "ca.crt" | printf "%q"}}{{"\n"}}{{end}}' |
  awk '{name = $1; $1 = ""; ca[name] = $0} END {for (name in ca) if (ca[name] != ca["kube-system"]) print name}'
```

## When the key is lost

[The runbook](../runbooks/ca-key.md#cakey-cluster) says what comes first.
Nodes and kubeconfigs then learn of the new CA only as you replace them, and you have up to 30 days for that:

1. Create the object above with [`ifLost: Replace`](../runbooks/ca-key.md#without-a-copy) in its `spec`.
   Do not wait for `Ready`: it is `Prepared` after some 20 minutes.
2. Set `spec.health.holdControllerManager: false`, and replace what its message names, kubeconfigs first.
   For a node, [the script below](#a-machine-that-cannot-be-replaced) does as well.
   Restart what runs beside the cluster with a [`ComponentCredential`](access.md#for-a-component) and reads its CA only once.
3. See [which nodes](#which-nodes-still-trust-the-old-ca) do not name the new CA yet.
4. Once all is replaced, lower `gracePeriodSeconds` to 0, or wait for the end of the grace.
5. Once the object is `Completed`, set `holdControllerManager` back.

At the end of the grace a node that you missed is cut off, and has to [join](join-nodes.md) again.
Join commands and bootstrap configurations from before the rotation join nothing any more, also those of a MachinePool.

If the key turns up meanwhile, put it and `holdControllerManager` back.

## Which nodes still trust the old CA

A node can be younger than what it trusts, as when it joined by a file of your own or its Node was deleted while it was off.
Each kubelet says which CAs it trusts, to whoever can reach its port:

```sh
for ip in $(kubectl --kubeconfig prod-eu.kubeconfig get nodes \
  -o jsonpath='{.items[*].status.addresses[?(@.type=="InternalIP")].address}'); do
  echo "$ip" $(openssl s_client -tls1_2 -host "$ip" -port 10250 < /dev/null 2> /dev/null | grep 'CN *= *cluster-ca')
done
```

An address with nothing behind it did not answer, or takes TLS 1.3 alone: ask again without `-tls1_2`, by OpenSSL and not macOS's own `openssl`.
`kubectl port-forward` to port 10250 of a pod in that node's own network, such as its `kube-proxy`, leads there all the same.

This is the new one:

```sh
kubectl -n team-a get secret prod-eu-cakey-cluster -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -subject
```

After a leak, replace each node that names another.
After a loss, replace each that does not name this one.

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

After a leak, compare the file with Lodia's own, since a thief could have answered this request, too:

```sh
openssl sha256 < /etc/kubernetes/pki/ca.crt  # on the machine
kubectl -n team-a get secret prod-eu-ca-bundle -o jsonpath='{.data.ca\.crt}' | base64 -d | openssl sha256
```

Then delete the pods of the node, since some read the CA only when they start.

## After several rotations

The new CA leads back to the four before it.
So the fifth rotation cuts off a node or a kubeconfig that has followed none of the four before: `Completed` of the fourth names them.

A client built on GnuTLS that trusts only the newest CA refuses the cluster from the second rotation on.
One with the C# client before 8.0.6 refuses it from the first: update it before you rotate.
