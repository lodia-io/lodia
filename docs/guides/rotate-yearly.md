---
description: "Rotate the CAs and keys of a hosted Kubernetes cluster once a year with a CronJob, and see which two of them need your hand."
---

# Rotate once a year

Age breaks nothing: Lodia's CAs live for thirty years.
But whoever has an old [copy of the keys](../operate/ca-keys.md) has the cluster, and a rotation once a year ends each copy that you have lost sight of.

It locks nobody out who can read the Secrets today.
If you suspect that, go by [Everything leaked](rotate-credentials.md#everything-leaked).

## What a CronJob can do

Nodes, pods and people notice nothing of these six.
Only a single etcd restarts, twice, and takes the API with it for about 20 seconds each time.

```yaml
apiVersion: v1
kind: ServiceAccount
metadata: {name: prod-eu-yearly, namespace: team-a}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: prod-eu-yearly, namespace: team-a}
rules:
- {apiGroups: [lodia.io], resources: [credentialrotations], verbs: [create]}
- {apiGroups: [lodia.io], resources: [controlplanes/credentialrotation], resourceNames: [prod-eu], verbs: [create]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: prod-eu-yearly, namespace: team-a}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: prod-eu-yearly}
subjects:
- {kind: ServiceAccount, name: prod-eu-yearly, namespace: team-a}
---
apiVersion: v1
kind: ConfigMap
metadata: {name: prod-eu-yearly, namespace: team-a}
data:
  rotations.yaml: |
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {generateName: yearly-kubelet-signer-, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: "system:serviceaccount:team-a:prod-eu-yearly", credential: KubeletSigner}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {generateName: yearly-client-ca-, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: "system:serviceaccount:team-a:prod-eu-yearly", credential: ClientCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {generateName: yearly-etcd-ca-, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: "system:serviceaccount:team-a:prod-eu-yearly", credential: EtcdCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {generateName: yearly-front-proxy-ca-, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: "system:serviceaccount:team-a:prod-eu-yearly", credential: FrontProxyCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {generateName: yearly-request-ca-, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: "system:serviceaccount:team-a:prod-eu-yearly", credential: KubeconfigRequestCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {generateName: yearly-encryption-key-, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: "system:serviceaccount:team-a:prod-eu-yearly", credential: EncryptionKey}
---
apiVersion: batch/v1
kind: CronJob
metadata: {name: prod-eu-yearly, namespace: team-a}
spec:
  schedule: "0 3 15 1 *"
  jobTemplate:
    spec:
      backoffLimit: 0
      template:
        spec:
          serviceAccountName: prod-eu-yearly
          restartPolicy: Never
          securityContext: {runAsNonRoot: true, runAsUser: 65532, seccompProfile: {type: RuntimeDefault}}
          containers:
          - name: kubectl
            image: registry.k8s.io/kubectl:v1.38.0
            args: [create, -f, /yearly/rotations.yaml]
            securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
            volumeMounts:
            - {name: rotations, mountPath: /yearly}
          volumes:
          - name: rotations
            configMap: {name: prod-eu-yearly}
```

Its ServiceAccount can ask for rotations of this cluster, and nothing else.
To begin the first round now:

```sh
kubectl -n team-a create job prod-eu-yearly-first --from=cronjob/prod-eu-yearly
```

The daily copy has to go on meanwhile, since each round makes new keys.
The last rotation, of the kubelet signer, is `Completed` after 30 days.

## From Git, and for many clusters

Created again, the same manifest rotates again.
So if it came from Git, take it out there once it is `Completed`.
Its `requestedBy` is then the name of the tool, such as `system:serviceaccount:flux-system:kustomize-controller`.

A rotation waits for no [maintenance window](upgrade-kubernetes.md#maintenance-windows) and for no other cluster.
What it restarts runs beside what it replaces, so leave [room for that](../operate/sizing.md#leave-room) and create the objects for a few clusters at a time.
Give each cluster's CronJob a day of its own.

## What needs your hand

An old copy opens the cluster until these two are rotated as well:

- [`ServiceAccountKey`](rotate-serviceaccount-key.md).
  The old key leaves after 25 hours: meanwhile restart the pods whose program reads its token only when it starts.
  It ends every token that was made for longer, too.
- [`ClusterCA`](rotate-cluster-ca.md), just before you replace all nodes.
  A node from before it goes on trusting the old CA, and a join command from before it joins nothing.
