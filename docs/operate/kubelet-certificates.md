---
description: "Approve the certificates of joining kubelets yourself, for machines that outlive their place in a cluster, instead of by default."
---

# Approve kubelet certificates

By default a cluster approves the certificate of every node that joins, and every renewal.
A certificate lives for 30 days.

That is fine where a machine goes away together with its node.
Where machines outlive their place in a cluster, it is not: a kubelet that keeps running renews for ever, and after a restart its deleted Node is back.

## Decide it yourself

```yaml
spec:
  controllerManager:
    extraArgs:
    - name: controllers
      value: -csrapproving
    - name: cluster-signing-duration
      value: 24h
```

The first flag turns the automatic approval off.
The second sets how long a certificate lives, from `10m` to `720h`.

Then run an approver of your own against the cluster's API, with these rights:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kubelet-client-approver
rules:
- apiGroups: [certificates.k8s.io]
  resources: [certificatesigningrequests]
  verbs: [get, list, watch]
- apiGroups: [certificates.k8s.io]
  resources: [certificatesigningrequests/approval]
  verbs: [update]
- apiGroups: [certificates.k8s.io]
  resources: [signers]
  resourceNames: [kubernetes.io/kube-apiserver-client-kubelet]
  verbs: [approve]
```

It looks at the requests of the signer `kubernetes.io/kube-apiserver-client-kubelet`:

- **A new node** asks with its join token, and may ask for any node's name.
  Checking the name is up to you.
- **A renewal** comes from the node itself, and only for its own name.

An approval cannot be taken back, so never leave the automatic one on beside yours.
An administrator of the cluster can approve requests, too.

## While your approver is down

No node can join.
A running node asks for a renewal when 10 to 30% of its certificate's life is left: with 24 hours, between 7 and 2 hours before the end.
After the end it has to join again.

If 60% of the nodes fall out together, Lodia takes it for [a broken link](../concepts/silent-nodes.md) and stops the controller manager, which is what signs certificates.
Set `spec.health.holdControllerManager: false` to let it go on, and back to `true` once the nodes have joined.

## Remove a node

Stop approving its requests, delete its Node, and delete every join token that the machine may still hold.
Its access ends with its certificate.
If its Node came back meanwhile, delete it again then: until its pods are gone, their tokens work, for up to a year.

To cut it off at once, refuse it inside the cluster:

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: removed-nodes
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups: ["*"]
      apiVersions: ["*"]
      operations: ["*"]
      resources: ["*/*"]
  validations:
  - expression: "!(request.userInfo.username in ['system:node:n1'])"
    message: this node was removed from the cluster
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: removed-nodes
spec:
  policyName: removed-nodes
  validationActions: [Deny]
```

The node can then change nothing.
Until its certificate ends, it can still read what any node may read, such as the list of Services.

Keep the policy until the last certificate of that name has ended, after 30 days or your `cluster-signing-duration`.
Until then a machine in its place needs another name: `kubeadm join --node-name`.

An administrator of the cluster can delete this policy.
What they cannot undo is a [rotation of the kubelet signer](../guides/rotate-kubelet-signer.md#when-the-nodes-have-to-join-again) with a grace period of 0, after which every node has to join again.
