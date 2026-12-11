# Operations

How Lodia is run once installed.
Installation is in [`README.md`](README.md#installation).

## Everyday tasks

| task | how |
|---|---|
| Get access as a person | create a `KubeconfigRequest` for a key of your own ([steps](#access-as-a-person)); its `status.kubeconfig` works with that key until `status.expirationTime`, unless a [rotation of the request CA](#forced-ca-rotation) ends it sooner |
| Get access for automation | grant `get` on the Secret `<cp>-admin-kubeconfig` by `resourceNames`, never on the namespace's Secrets, which hold the class's backup credentials in `<cp>-etcd-backup`; read it; every copy is revoked by a rotation of the client CA ([Forced CA rotation](#forced-ca-rotation)), not by deleting the ClusterRoleBinding `lodia:cluster-admins` in the tenant, which PKI applies again on its next pass |
| Let people log in with an OIDC provider's tokens | set `spec.apiServer.authentication.jwt` ([example](api/examples/controlplane-oidc.yaml)) and bind the users and groups it maps inside the tenant ([steps](#logging-in-with-an-oidc-provider)); an edit reloads without a restart |
| Join a node | with an admin kubeconfig: `kubeadm token create --print-join-command --kubeconfig admin.kubeconfig`; run the printed `kubeadm join …` on the machine; it needs outbound 443 to the endpoint and nothing inbound |
| Approve kubelet client certificates with the platform's own approver, or shorten their lifetime | in `spec.controllerManager.extraArgs`, `controllers` with `-csrapproving` turns the controller manager's approval off and `cluster-signing-duration`, from 10 minutes to 720 hours, sets the lifetime; the platform then runs an approver in the tenant ([steps](#approving-kubelet-client-certificates), [kubelet-client-certificates](decisions/kubelet-client-certificates.md)) |
| Upgrade Kubernetes | set `spec.version`; watch `status.kubernetes.upgrade` and `Progressing`; nodes follow at the owner's pace, at most three minors behind; Lodia goes one minor at a time, through a preflight and a `Backup` ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md)) |
| Get patch updates automatically | `spec.maintenance.autoUpdate.kubernetesVersion: true` and a `maintenance.timeWindow` ([the field](api/controlplane.md#spec)) |
| Roll pending maintenance now | `kubectl annotate controlplane <cp> lodia.io/maintain-requested-at="$(date -u +%FT%TZ)" --overwrite`; `status.maintenance.lastHandled` shows the value handled ([the annotation](api/controlplane.md#spec)) |
| Rotate client identities (yearly, or after a leaked kubeconfig) | create a `CredentialRotation` of the client CA ([example](api/examples/credentialrotation.yaml)); it completes on its own once the grace it asks for has passed, no sooner than fifteen minutes after Lodia's own kubeconfigs move, nodes untouched with `Keep`; a leaked kubeconfig of a `KubeconfigRequest` is signed by the request CA, which a rotation of the client CA keeps trusted, so it takes a `CredentialRotation` of the request CA, `credential: KubeconfigRequestCA`, which touches no node ([Forced CA rotation](#forced-ca-rotation)) |
| Rotate the etcd encryption key, the etcd CA, the front-proxy CA, the tunnel CA in `gateway` mode | phase 3, not built: start each; each completes on its own |
| Hibernate and wake | phase 3, not built: `spec.hibernation.enabled: true` / `false`, or `spec.hibernation.schedules` |
| Keep a copy of the CA keys | copy the Secrets [the list](#keep-a-copy-of-the-ca-keys) names outside the management cluster, the client CA bundle and the request CA on a schedule; a `Backup` holds none of them but the encryption configuration |
| Take a sealed copy | create a `Backup` ([example](api/examples/backup.yaml)); it is `Ready`, `Completed`, once sealed, and `status.snapshots` says where the copy is |
| Replace a cluster from a `Backup` | create a new `ControlPlane` with `spec.restoreFrom.backupRef`; go through the [replace checklist](#replace-a-cluster-from-a-backup), or create the new one `Released` if the source is gone already; nodes join it anew with a new token ([restore-replaces-the-source](decisions/restore-replaces-the-source.md)) |
| Clone a cluster beside its source | through the API with Velero ([recipe](#clone-a-cluster-beside-its-source)), not with `restoreFrom`, which replaces its source |
| Stop Lodia touching a cluster | `spec.paused: true`; everything keeps running, nothing is reconciled but `KubeconfigRequest`s, which write nothing to the `ControlPlane`; a `CredentialRotation` of it reads `Paused` and its rotation waits where it stands; deleting a paused `ControlPlane` waits until it is unpaused, which `Ready`'s message says; its public discovery documents are not written either, so documents deleted or edited, or no longer served once the documents' write policy is made again, are written again only once it is unpaused; in `gateway` mode [the tunnel's client certificate limits how long](#operator-down) |
| Turn the controller manager hold off for a cluster | `spec.health.holdControllerManager: false`; a hold in progress is released at once |
| Change a `DatastoreClass` | edit it; [what the class refuses and what an edit rolls](README.md#a-tenant-namespace); the edit reaches each tenant's `Etcd` in its window, within the fleet limit, or at once on `lodia.io/maintain-requested-at`, and `Progressing` says when; the storage fields, the reclaim policy, the credentials' `secretRef` and the region roll nothing ([dedicated-etcd-by-default](decisions/dedicated-etcd-by-default.md#consequences)); after an edit that moves the store, start no `Backup`, and no minor step, which takes one, until that tenant's sidecar has saved a snapshot to the new store: a `Backup` started earlier can complete over a copy without its seal, which the restore refuses. <!-- @todo: goes once a Backup completes only over a copy it shows holds its seal. --> An edit of `provider`, `bucket`, `prefix` or `endpoint` rolls the `Etcd`'s pods; a new sidecar on a store without a full snapshot takes one at its start ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/snapshotter/snapshotter.go#L769-L772)), and one on a store that holds a full snapshot of the tenant taken since the last scheduled one, such as another `endpoint` of the same bucket or a store the tenant left that day, starts with a delta snapshot ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/snapshotter/snapshotter.go#L769-L799), [backuprestoreserver.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/server/backuprestoreserver.go#L425-L453)): `Successfully saved full snapshot`, or `Successfully saved delta snapshot` on such a store, in the `backup-restore` container of a `<cp>-etcd` pod started after the edit reached the `Etcd`, with three members the leader's ([backuprestoreserver.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/server/backuprestoreserver.go#L214-L221)), says so. A move through the credentials copy, such as the region's, rolls nothing, and the next row shows how to see it |
| Rotate a backup store's credentials | create a new Secret with the new keys and point the class's `backup.store.secretRef` at it: the new keys reach every tenant on the class at once, and the class edit, which rolls nothing, reaches each `Etcd` in its window; the keys that name the store ([which](api/controlplane.md#backup)) stay as they were, since a `Backup` taken meanwhile fails on a change of them; an application credential of another Swift project, or keys of another tenant of the store, are a store move that no `Backup` sees ([the two cases](api/controlplane.md#backup)), so make that change while no `Backup` is in progress, and start the next one only once that tenant's sidecar has uploaded with the new keys, as below, since a `Backup`'s full snapshot then goes to the store its copy reads; a change of the keys that name the store moves it too, and a `Backup` started after it, the pre-upgrade one included, waits the same, or it can complete over a copy without its seal <!-- @todo: goes once a Backup completes only over a copy it shows holds its seal. -->; revoke the old keys only once every tenant's sidecar has uploaded with the new ones, since the kubelet updates its files some time after `<cp>-etcd-backup` changes ([secrets](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/configuration/secret.md#L549-L553)): in the `backup-restore` container of a `<cp>-etcd` pod, `Updated the snapstore object with new credentials` is followed by `Successfully saved delta snapshot` or `Successfully saved full snapshot` ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/snapshotter/snapshotter.go#L313-L326), [the copy](README.md#a-tenant-namespace)); a deletion of a tenant has no sidecar left, and one the store holds takes the new keys from the class's Secret while that Secret names the same store ([Deletion](README.md#deletion)), which keys of another tenant of an S3-compatible store whose bucket names are per tenant also do ([the two cases](api/controlplane.md#backup)), and with them the deletion lists that tenant's bucket, finds nothing and leaves the snapshots: while a deletion is held, rotate to keys of the same account only, and move to another account only once no deletion holds |
| Keep a namespace that holds tenants from being deleted by accident | refuse its deletion without a confirmation with [a policy](#deleting-a-namespace-that-holds-tenants) |
| Keep tenants off each other's hostnames on a shared Gateway | bind each `ControlPlane`'s hostnames to its namespace with [a policy](#hostnames-on-a-shared-gateway) |
| Give a tenant an address known in advance | reserve it with the provider, name it in `spec.endpoint.loadBalancer.host` and ask the load balancer for it in `annotations`, and konnectivity's in `endpoint.loadBalancer.konnectivity.host` and its `annotations`, the same address where the provider shares one: [a recipe per provider](#an-address-known-in-advance); for a name, [make the record first](#a-name) |
| Narrow who may connect to a tenant's load balancer | edit `endpoint.loadBalancer.loadBalancerSourceRanges`, which a living tenant takes, and keep [the management cluster among them](#who-may-connect) |
| Delete a cluster | confirm the `ControlPlane`, then delete it ([steps](#delete-a-cluster), [what deletion does](README.md#deletion)); under a class whose `storage.reclaimPolicy` is `Delete` its continuous snapshots go with it on S3, unless it carries `lodia.io/keep-snapshots: "true"`; `kubectl get pvc -L lodia.io/control-plane-uid` shows whose each claim is |
| Delete a `Backup` and its copy in the store | confirm a `Backup` a restore could use, then delete it ([steps](#delete-a-backup)); set `lodia.io/keep-snapshots: "true"` on it first to keep the copy |
| Delete the `ControlPlane` CRD, which deletes every `ControlPlane` | confirm the CRD, then delete it ([steps](#deleting-the-controlplane-crd)) |

### Hostnames on a shared Gateway

Only Lodia writes `TLSRoute`s in the namespaces a tenant listener admits: another route there can take a tenant's hostname, and on Envoy Gateway two routes with one hostname stop the shared listener taking any tenant's change ([api-exposure](decisions/api-exposure.md)).
A hostname belongs to the `ControlPlane` that named it first on its Gateway, so a stranger's `ControlPlane` that names a running tenant's hostname gets no route, but takes the name once that tenant is deleted or recreated, and holds the replacement at `HostnameConflict`.
Where namespaces have owners who do not trust each other, bind every hostname to `*.<namespace>.<zone>` with this policy, the zone in its ConfigMap:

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

It checks creation alone: `endpoint.gateway` is immutable, and a refused update would also refuse the removal of a finalizer.

### Delete a cluster

The API server admits a delete of a `ControlPlane` only while it carries the annotation `lodia.io/deletion-confirmed: "true"`, or while its namespace is being deleted ([who-is-trusted](decisions/who-is-trusted.md)); [the CRD](#deleting-the-controlplane-crd) has a confirmation of its own:

```sh
kubectl -n team-a annotate controlplane prod-eu --overwrite lodia.io/deletion-confirmed=true
kubectl -n team-a delete controlplane prod-eu
```

Without it the delete answers `Forbidden`, with the `annotate` command in its message.
`--overwrite` lets it replace a value the annotation holds already, which `kubectl annotate` refuses without it ([annotate.go](https://github.com/kubernetes/kubectl/blob/v0.37.1/pkg/cmd/annotate/annotate.go#L395-L403)).
Any other value, `--dry-run=server` and each object of a deleted collection are refused alike, since the API server admits a collection's objects one by one ([store.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go#L1353)).
One set when the `ControlPlane` is created confirms every delete of it, since nothing clears it.

Under a class whose `storage.reclaimPolicy` is `Delete`, the deletion deletes the `ControlPlane`'s continuous snapshots on S3 and S3-compatible stores once nothing writes into their prefix, and its claims ([Deletion](README.md#deletion)); under `Retain`, with the class gone, on another provider, or with the annotation `lodia.io/keep-snapshots: "true"` on the `ControlPlane`, it keeps them, and `DatastoreReady`'s message, which `Ready`'s carries, and Lodia's log name the location kept.
Set the annotation before the delete to keep a tenant's snapshots on purpose:

```sh
kubectl -n team-a annotate controlplane prod-eu --overwrite lodia.io/keep-snapshots=true
```

A deletion the store holds says why in `DatastoreReady`'s message, which `Ready`'s carries, the refusal's code included: credentials the store rejects, a delete it does not permit, an object it locks or retains, a bucket in another region, an answer that is neither the listing asked nor an error answer, as an endpoint that is no store gives, or the copy `<cp>-etcd-backup` gone because someone removed its finalizer.
A store that fails is quoted by its code and message, those of the first when some keys of one answer failed, or by its HTTP status from 300 up when its answer names no code, or by its network error without the addresses of the connection when it never answered or its answer broke off, or by the cause of an answer with a 2xx status whose body failed, or by the validity of its certificate when that is not valid, and a call that has deleted nothing within its 30 s is a failure too, quoted as that, retried with the controller's backoff; the message changes only when the step or the cause does: how many objects each call deleted, how many keys failed, and the IDs of a failed or a refused request, are in Lodia's log (`controller="datastore"`), not in the message, which leaves out the current time of a certificate check too.
Set the store or its credentials right, and the next pass, at most a minute later, goes on; or set the annotation to give up on the snapshots, and the deletion finishes and leaves them in the store.
A member that cannot end, on a node that is lost and stuck terminating, holds the deletion of the snapshots too, and the message names it: delete that pod with `--grace-period=0 --force` once the node is gone, or keep the snapshots.

The garbage collector's delete of a `ControlPlane` whose owner is gone is refused like anyone's.
The `ControlPlane` stays, and the garbage collector retries for as long as it does: the kube-controller-manager logs `error syncing item` and requeues it ([garbagecollector.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/garbagecollector/garbagecollector.go#L354-L368)), after a delay that doubles from 5 ms to 1000 s ([default_rate_limiters.go](https://github.com/kubernetes/client-go/blob/v0.37.1/util/workqueue/default_rate_limiters.go#L50-L56)).
It records no event: the one it records is `OwnerRefInvalidNamespace` ([graph_builder.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/garbagecollector/graph_builder.go#L534)).
A new annotation wakes nothing in it, since only a deletion that has begun does ([graph_builder.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/garbagecollector/graph_builder.go#L667-L681)), so a confirmed `ControlPlane` goes at its next retry, within 1000 seconds.

### Credentials of a store

The operator itself calls the store of every class whose tenants it deletes, with the keys of each tenant's copy `<cp>-etcd-backup` ([one-client-for-a-store](decisions/one-client-for-a-store.md)), so the operator's pods need a way out to every class's endpoint.
Beside what the backup sidecar needs, those keys need, on S3, `s3:GetBucketVersioning`, `s3:ListBucket`, `s3:ListBucketVersions`, `s3:DeleteObject`, `s3:DeleteObjectVersion`, `s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload` on the bucket and the class's prefix ([actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html)); without them a deletion holds and says which the store refused.
The operator reads the keys the way the sidecar does and nothing else: no environment, no file and no instance metadata of its own pod reaches a call, and keys that need a token file of the sidecar's pod, a web identity without `accessKeyID`, hold the deletion.
An S3 Object Lock in Compliance mode, a retention or a legal hold refuses the delete, and the deletion holds until the snapshots are kept with `lodia.io/keep-snapshots: "true"`.
A prefix that a store move left behind, after an edit of a class's `provider`, `bucket`, `prefix` or `endpoint` or of the keys that name the store, holds no tenant's current snapshots and nothing records it: a lifecycle rule of the bucket expires such prefixes, but never `<prefix>/<namespace UID>/backups/<Backup UID>` while that `Backup` exists, since a restore of an emptied copy fails its seal check.

### Deleting the ControlPlane CRD

Deleting the CustomResourceDefinition `controlplanes.lodia.io` deletes every `ControlPlane`, none of them confirmed: the API server's finalizer of a CRD deletes its objects straight from storage, with no admission ([crd_finalizer.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiextensions-apiserver/pkg/controller/finalizer/crd_finalizer.go#L182-L184), [#L220](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiextensions-apiserver/pkg/controller/finalizer/crd_finalizer.go#L220)).
A collection's delete of CRDs removes the CRD at once instead, past the finalizer that only the CRD's own delete adds ([etcd.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresourcedefinition/etcd.go#L83-L84), [store.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go#L1353)), and its `ControlPlane`s stay in etcd, unserved, until a CRD of that name is created again.
The policy `controlplanes-crd.lodia.io` refuses the delete of that CRD unless it carries the same annotation, which stands for every `ControlPlane`'s own:

```sh
kubectl annotate customresourcedefinition controlplanes.lodia.io --overwrite lodia.io/deletion-confirmed=true
kubectl delete customresourcedefinition controlplanes.lodia.io
```

The CRD `backups.lodia.io` is guarded the same way by the policy `backups-crd.lodia.io`, since deleting it deletes every `Backup` past the policy `backups.lodia.io`, and each `Backup`'s release then deletes its copy in the store ([Delete a Backup](#delete-a-backup)):

```sh
kubectl annotate customresourcedefinition backups.lodia.io --overwrite lodia.io/deletion-confirmed=true
kubectl delete customresourcedefinition backups.lodia.io
```

No other CRD is guarded, and nothing clears the annotation.
No uninstall or upgrade of the chart deletes a CRD ([the chart](README.md#installation)).

### Delete a Backup

A `Backup`'s copy in the store goes with it ([Backup](api/controlplane.md#backup)), so the API server admits the delete of a `Backup` a restore could use, `Ready` True `Completed` and `lodia.io/sealed-uid` absent or its own UID, only while it carries `lodia.io/deletion-confirmed: "true"`, or while its namespace is being deleted; the policy `backups.lodia.io` refuses it otherwise ([who-is-trusted](decisions/who-is-trusted.md)):

```sh
kubectl -n team-a annotate backup prod-eu-before-migration --overwrite lodia.io/deletion-confirmed=true
kubectl -n team-a delete backup prod-eu-before-migration
```

A `Failed`, `SealLost`, unfinished or storeless `Backup` is deleted without it, as Lifecycle tells a person to delete a failed pre-upgrade `Backup`.
Set `lodia.io/keep-snapshots: "true"` on the `Backup` before its delete to keep its copy in the store.
A sealed `Backup` being deleted still restores for every `ControlPlane` that existed when its deletion began, and goes with its copy once they no longer need it; `CopyDeleted` says what it waits for.

### Deleting a namespace that holds tenants

Deleting a namespace deletes everything in it ([namespaces](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/tasks/administer-cluster/namespaces.md#L127-L137)), its `ControlPlane`s with their CA keys, and the chart's policy lets those deletes through ([why](decisions/who-is-trusted.md)).
A platform that labels its tenant namespaces refuses the deletion of a labelled one unless it carries the same annotation:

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

`example.com/tenant` is the label the platform sets on its tenant namespaces.

### Access as a person

The key stays on your machine; the request carries only its public half.
For `prod-eu` in `team-a`, as cluster admin for an hour:

```sh
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out prod-eu.key
openssl req -new -key prod-eu.key -subj /CN=prod-eu -out prod-eu.csr
user=$(kubectl auth whoami -o jsonpath='{.status.userInfo.username}')
request=$(kubectl create -n team-a -o name -f - <<EOF
apiVersion: lodia.io/v1alpha1
kind: KubeconfigRequest
metadata: {generateName: prod-eu-}
spec:
  controlPlaneRef: {name: prod-eu}
  username: "$user"
  access: ClusterAdmin
  request: $(base64 < prod-eu.csr | tr -d '\n')
EOF
)
kubectl wait -n team-a "$request" --for=condition=Ready --timeout=1m
kubectl get -n team-a "$request" -o jsonpath='{.status.kubeconfig}' | base64 -d > prod-eu.kubeconfig
name=$(kubectl config view --kubeconfig=prod-eu.kubeconfig -o jsonpath='{.users[0].name}')
kubectl config set-credentials "$name" --client-key=prod-eu.key --embed-certs --kubeconfig=prod-eu.kubeconfig
kubectl get nodes --kubeconfig=prod-eu.kubeconfig
```

With `access: View` the certificate's user is `lodia:viewer:<username>`, so what the tenant binds to `lodia:user:<username>` does not add to it, and its group is `lodia:viewers`, which reads what upstream's `view` reads, and nodes, PersistentVolumes, StorageClasses and CRDs, but no Secrets, no custom resource's objects and no subresource but `pods/log`, and changes nothing ([Inside the tenant](README.md#inside-the-tenant)); without `access` it carries no group, and the tenant's RBAC on `lodia:user:<username>` decides.
`ClusterAdmin` needs `create` on `controlplanes/adminkubeconfig` for that `ControlPlane`, and `View` `create` on `controlplanes/viewerkubeconfig`; neither admits the other level, so a platform grants both to whoever may have both.
A request that is not `Ready` says why in its condition ([reasons](api/controlplane.md#kubeconfigrequest)).
The Role below lets its subjects ask for a `View` kubeconfig of `prod-eu` alone, and wait for it and read it as above.
Its `create` on `kubeconfigrequests` also admits requests without `access`, in the subject's own name, for every `ControlPlane` of `team-a`, and the tenant's RBAC on `lodia:user:<username>` decides what those kubeconfigs may do.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: prod-eu-viewers
  namespace: team-a
rules:
- apiGroups: [lodia.io]
  resources: [kubeconfigrequests]
  verbs: [create, get, list, watch]
- apiGroups: [lodia.io]
  resources: [controlplanes/viewerkubeconfig]
  resourceNames: [prod-eu]
  verbs: [create]
```

A platform's backend may ask in its users' names: `spec.username` may name any user once the backend may `create` `controlplanes/userkubeconfig` for that `ControlPlane`, and the level's permission is checked against the backend too.
Whoever holds `userkubeconfig` acts as any `lodia:user:*` in that tenant, and with `viewerkubeconfig` beside it as any `lodia:viewer:*`, whatever the tenant's RBAC gives those names, so grant it by `resourceNames`, per `ControlPlane`, to the backend that answers for those users alone.
The Role below is for a backend that asks for `View` kubeconfigs of `prod-eu` in its users' names.
It also admits requests without `access`, in any user's name for `prod-eu` and in the backend's own for every `ControlPlane` of `team-a`.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: prod-eu-backend
  namespace: team-a
rules:
- apiGroups: [lodia.io]
  resources: [kubeconfigrequests]
  verbs: [create, get, list, watch]
- apiGroups: [lodia.io]
  resources: [controlplanes/userkubeconfig, controlplanes/viewerkubeconfig]
  resourceNames: [prod-eu]
  verbs: [create]
```

The kubeconfig carries no key: whoever holds the private key of the request's public key adds it, the user when the platform's client made the key and handed the backend its request.

The request is deleted at its deadline; deleting it earlier revokes nothing, the certificate works until `status.expirationTime`, unless a [rotation of the request CA](#forced-ca-rotation) ends it sooner, with every other certificate the request CA signed before it.

### Logging in with an OIDC provider

`spec.apiServer.authentication.jwt` holds kube-apiserver's JWT authenticators ([the field](api/controlplane.md#spec), [structured-authentication](decisions/structured-authentication.md)).
A token's user is what its mappings give, never a `system:` or `lodia:` name; bind those users and groups with the tenant's RBAC.
Workloads validates the file as kube-apiserver of the minor the operator links, 1.37 today, for every tenant: on a tenant of an older minor, write only what that minor's kube-apiserver accepts, since a configuration that only a newer minor accepts, such as a CEL function that minor lacks or an expression its CEL resolves otherwise, is written, and its API server keeps its last configuration on a reload and does not start on it.

On `issuer.egressSelectorType: cluster`, the default, the API server fetches the issuer's discovery document and keys through konnectivity, from the tenant's nodes:

- with an IP `endpoint.loadBalancer.host` and in `nodePort` mode an issuer inside the tenant is named by its Service, `https://dex.dex.svc`, once CoreDNS runs, and one outside is reached through the nodes' route out;
- wherever `apiserver-proxy` runs, in `gateway` mode and in `loadBalancer` mode without an IP `host`, the agents resolve names with the node's DNS (`dnsPolicy: Default`), so a Service's name does not resolve: name the issuer by a name the nodes resolve, or put its ClusterIP into `issuer.discoveryURL` with a serving certificate for that address, and serve a `jwks_uri` reachable the same way;
- before the first node joins no agent is connected, so tokens do not log in and an edit does not load; a `KubeconfigRequest` works meanwhile.

On `controlplane` the API server dials the issuer from its own pod, on the management cluster's network, under its egress policy: an issuer at a public address is reached as it is, and one at a private address or served by the management cluster needs a rule of `network.apiServerEgress` ([Egress of a control plane](#egress-of-a-control-plane)); a Service of the management cluster is named by its management name, such as `https://dex.dex.svc`, and its pods by their labels and port, the pod's own, since an engine that checks after kube-proxy's rewrite sees that one.
A tenant's administrator can name any issuer on `controlplane`, so the rules of `network.apiServerEgress` are what every tenant's API server may reach.

An edit reaches the API server in stages: the kubelet updates the mounted ConfigMap within its sync period, a minute by default, plus its cache's delay ([ConfigMaps](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/configuration/configmap.md?plain=1#L191-L203)); kube-apiserver sees the file change, or reads it at its own minute's poll, and loads it once every issuer in it answers, asked every 10 seconds for at most a minute and again at the next change or poll ([authentication.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubeapiserver/options/authentication.go#L760-L815)).
An issuer that never answers holds every edit back while it stays in the file, and the API server serves with the authenticators it has.
Each replica tells how far it is ([metrics.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/server/options/authenticationconfig/metrics/metrics.go#L34-L65)):

- `apiserver_authentication_config_controller_automatic_reloads_total{status}` counts the loads that succeeded and failed;
- `apiserver_authentication_config_controller_last_config_info{hash}` is `sha256:` and the SHA-256 of the file it serves, which equals that of the ConfigMap's `authentication-config.yaml`;
- its log says `failed to update authentication config` while an issuer does not answer, and `failed to load authentication config` or `failed to validate authentication config` for a file it refuses.

### Keep a copy of the CA keys

A `Backup` holds no CA key and no ServiceAccount key, and a restore takes new CAs ([restore-replaces-the-source](decisions/restore-replaces-the-source.md)), so the way back from a lost key is a copy the platform keeps outside the management cluster, where a delete of the tenant's Secrets cannot take it too ([the runbook](#a-ca-key-or-a-tenants-key-is-lost)):

- copy `<cp>-cakey-cluster`, `<cp>-cakey-client`, `<cp>-cakey-front-proxy`, `<cp>-cakey-etcd`, in `gateway` mode `<cp>-cakey-tunnel`, `<cp>-cakey-kubeconfig-requests`, `<cp>-client-ca`, `<cp>-sa-keys` and `<cp>-encryption-config`;
- the CA keys change only by a rotation, and the two keys only by a rotation or a hand edit, so a copy taken once an etcd generation of the `ControlPlane` exists holds them until one, for a restore once its `Backup` is `Completed`;
- a restored tenant's `<cp>-encryption-config` holds a key of its own before its source's, which the source's `Backup` lacks, so its own copy, or a `Backup` of it, is the only one;
- `<cp>-client-ca` changes with every kubelet signer and request CA, and `<cp>-cakey-kubeconfig-requests` with every request CA, so copy both on a schedule: one of `<cp>-cakey-kubeconfig-requests` gives back, after a delete of every Secret of the tenant, the request CAs it holds, whose `KubeconfigRequest` kubeconfigs are refused without it, and one of `<cp>-client-ca` serves a loss that takes it with `<cp>-kubelet-signer` only where the tenant's API cannot be read, and only if taken after the newest signer joined it, the tenant's `client-ca-file` giving it back otherwise;
- the kubelet signer needs no copy: PKI stages a new one under the client CA;
- `<cp>-cakey-client` holds a rotation's request and the CA it replaced beside its key, so the CA key Secrets are copied and put back whole, every key, and the steps read the Secret, since the object may be gone: take a new copy of `<cp>-cakey-client` once it holds `replaced.crt` (its object reads `Prepared`), and again once it holds no `replaced.crt` and its `tls.crt` is the one the copy taken at `Prepared` holds, the new CA, which the commands below compare, since a take-over past the promotion writes another object's UID there (`Completing`); a rotation that keeps nothing of a lost or expired CA has no `Prepared` and reaches `Completing` at its promotion, so take its copy once `<cp>-cakey-client-next` is gone and `<cp>-cakey-client` names in `rotation-uid` the object that drove the rotation at its promotion, which says it holds the new CA, since before the rotation staged it named another object or none, and nothing takes such a rotation over once it is promoted; from then on put back no earlier copy, since one from before the promotion makes the old CA the client CA again, which cuts what the new one signed, and one that holds `replaced.crt` trusts the old CA again until the time it holds; a copy put back while a rotation is under way brings back the time it held, which its driver lowers again from its grace, and where no object drives it a new object with the grace wanted takes the rotation over; a key of `<cp>-cakey-client` lost while the object reads `Prepared` is mended by the copy taken then, which the rotation waits for at `Prepared`, as a new object that would take it over waits, `WaitingForCertificates`, and one lost while it reads `Completing` by the copy taken then, which `CAMissing` names while the object has no final condition, since a new object would be refused beside it.
  The second copy is due once these commands print `due`, run where the copy taken at `Prepared` is kept as `prepared.yaml`, as `kubectl get -o yaml` printed it:

  ```sh
  kubectl -n <namespace> get secret <cp>-cakey-client -o jsonpath='{.data.tls\.crt}' | base64 -d > held.crt
  kubectl -n <namespace> get secret <cp>-cakey-client -o jsonpath='{.data.replaced\.crt}' | base64 -d >> held.crt
  kubectl patch --local -f prepared.yaml --type merge -p '{}' -o jsonpath='{.data.tls\.crt}' | base64 -d > prepared.crt
  cmp -s held.crt prepared.crt && echo due
  ```

- `<cp>-cakey-kubeconfig-requests` holds a rotation's request beside its record too, so it is copied and put back whole: once the time it holds in `rotation-distrust-time` has come (its object reads `Completing`), take a new copy, and from then on put back none taken before: such a copy holds the request CAs the rotation ended, and maybe a later time, and would trust them again until that time; a copy put back while the rotation is under way brings back the time it held, which its driver lowers again from its grace, and where no object drives it a new object with the grace wanted takes the rotation over;
- whoever holds the copy holds the tenant's root keys.

### Approving kubelet client certificates

The controller manager's `csrapproving` approves every kubelet client certificate: a new node's, which a bootstrap token's user asks for, and each renewal, which the node asks for in its own name, since the two bindings of [Inside the tenant](README.md#inside-the-tenant) let the bootstrap token's group create the `nodeclient` subresource of `certificatesigningrequests` and `system:nodes` create `selfnodeclient` ([sarapprove.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/approver/sarapprove.go#L62-L75), [L151-L162](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/approver/sarapprove.go#L151-L162)).
It never reads the Node ([sarapprove.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/approver/sarapprove.go#L78-L117)), and NodeRestriction does not check that the Node exists, as a TODO in its code says ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/noderestriction/admission.go#L207)).
A kubelet renews its certificate at 70 to 90% of its lifetime ([certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L706-L738)) and registers its Node once per process: with its Node deleted, its status updates fail with "error getting node" ([kubelet_node_status.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kubelet_node_status.go#L489-L506)) until its next start registers the Node again ([kubelet_node_status.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kubelet_node_status.go#L49-L83)); the Node authorizer and NodeRestriction let a node create its own Node ([node_authorizer.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/auth/authorizer/node/node_authorizer.go#L427-L433), [admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/noderestriction/admission.go#L550-L574)).
So a machine removed from a cluster whose kubelet keeps running renews its certificate for as long as it runs, and gets its Node back at a restart.
Where the machine goes with its node, nothing remains; where machines outlive their membership of a cluster, the platform decides which certificates are approved, and for how long they live.

Both are `spec.controllerManager.extraArgs`:

```yaml
spec:
  controllerManager:
    extraArgs:
    - name: controllers
      value: -csrapproving
    - name: cluster-signing-duration
      value: 24h
```

- `controllers` merges with Lodia's own, so the entry turns off that one controller; `-certificatesigningrequest-approving-controller` is the same controller by its long name.
  `csrapproving` approves no request but a kubelet client certificate's ([sarapprove.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/approver/sarapprove.go#L62-L75)), so turning it off changes no other.
  `csrsigning` stays on and Lodia keeps refusing to turn it off: it signs any approved request of its signer, whoever approved it ([signer.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/signer/signer.go#L157-L161)).
- `cluster-signing-duration` is how long the controller manager signs kubelet client certificates for, 720 hours without it.
  It takes a duration from `10m`, the least a CSR may ask for ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/certificates/validation/validation.go#L214-L215)), to `720h`: a platform may shorten the lifetime and never lengthen it, since a client CA rotation that keeps the old kubelet signers certifies each under the new CA until 30 days, an hour and five minutes after its promotion, or until the signer's own end if that is sooner, and no longer ([staged-credential-rotation](decisions/staged-credential-rotation.md)).
  The kubelet asks for no lifetime ([bootstrap.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L351), [kubelet.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/kubelet.go#L229-L245)) and a CSR's spec cannot change after its creation, not even through the approval subresource ([strategy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/registry/certificates/certificates/strategy.go#L104-L110), [strategy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/registry/certificates/certificates/strategy.go#L280-L292)), so this flag is the lifetime.
  Lodia's controller manager signs kubelet client certificates alone ([staged-credential-rotation](decisions/staged-credential-rotation.md)), so the flag changes nothing else.
  A shorter lifetime alone removes no access while renewals are approved: it bounds how long a node keeps its access after its last approved renewal.

With `csrapproving` off, the platform's approver runs against the tenant's API and approves or denies every pending CSR of the signer `kubernetes.io/kube-apiserver-client-kubelet`.
Lodia writes no approver and none of its RBAC.
What the CSR carries for it to check:

- The signer, `kubernetes.io/kube-apiserver-client-kubelet`, and a subject of organization `system:nodes` and common name `system:node:<name>`, with no SAN and the usages digital signature and client auth, with key encipherment beside them for an RSA key ([helpers.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/certificates/helpers.go#L96-L138)); the controller manager signs a request of that shape and no other, whoever approved it ([signer.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/signer/signer.go#L266-L271)).
- Who asks.
  For a new node it is the user of a bootstrap token, which is no node, so NodeRestriction does not apply to its request ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/noderestriction/admission.go#L191-L197)) and, once approved, it gets a certificate for any node name it asked for, so the name is the approver's to check.
  For a renewal it is the node itself, which can ask only for its own name: NodeRestriction refuses a kubelet client CSR whose common name is not `system:node:<its name>` ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/noderestriction/admission.go#L1111-L1137)), unless the feature gate `AllowInsecureKubeletCertificateSigningRequests` is on, which it is not by default since 1.31 ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/noderestriction/admission.go#L248-L252), [kube_features.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/features/kube_features.go#L1351-L1354)).

The approver's identity in the tenant needs `update` on `certificatesigningrequests/approval`, `approve` on the `signers` it approves, and reading the CSRs ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/certificates/approval/admission.go#L75-L96), [certauthorization.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/certauthorization/certauthorization.go#L34-L76)):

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

The controller manager's own role holds all three, and more ([controller_policy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/auth/authorizer/rbac/bootstrappolicy/controller_policy.go#L456-L470)), and Kubernetes' default ClusterRole `system:certificates.k8s.io:kube-apiserver-client-kubelet-approver` holds the last one alone ([policy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go#L574-L578)).
The platform's approver is not the only subject that can approve: any subject the tenant's RBAC gives them can, and `cluster-admin` is a rule for every verb on every resource ([policy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go#L339-L344)).
Lodia binds `lodia:cluster-admins` to it in the tenant, the group of the admin kubeconfig and of every `KubeconfigRequest` with access `ClusterAdmin` ([Inside the tenant](README.md#inside-the-tenant)), so with `csrapproving` off an administrator of the tenant can approve a kubelet client CSR too, one for a machine of their own among them, and the controller manager signs what either approves.
A rule that names `certificatesigningrequests` does not grant its `approval` subresource: RBAC matches a subresource by its full name or `*/subresource` ([rbac.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/auth/authorizer/rbac/rbac.go#L191-L201), [evaluation_helpers.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/rbac/v1/evaluation_helpers.go#L52-L77)).

An approval cannot be taken back: `Approved` and `Denied` are set only through the approval subresource, exclude each other and are never removed by an update ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/certificates/validation/validation.go#L254-L265), [validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/certificates/validation/validation.go#L291-L322)), so the first approver to write decides.
Keeping `csrapproving` on beside the platform's approver therefore leaves a denial to a race: the controller manager's approver approves a CSR the two bindings allow, and the platform's denial of that CSR holds only if it is written first.

What a stopped approver costs:

- A new node's CSR stays pending, so no node joins.
- A running kubelet asks to renew with 10 to 30% of its certificate's lifetime left, 3 to 9 days of 30 and 2.4 to 7.2 hours of 24, and its certificate expires after that if no approval comes.
  The certificate manager returns no certificate once the one it holds has expired ([certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L392-L400)); a kubelet still running since it bootstrapped then asks again with its bootstrap token, a request that waits for the approver while the token works, and any other kubelet with its expired certificate, which the API server refuses ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubelet/app/server.go#L1150-L1159), [bootstrap.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L59-L103)).
  Either may exit, about 5 minutes after the expiry at the soonest, depending on the answers its certificate manager has had from the API server ([transport.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/transport.go#L116-L125), [server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubelet/app/server.go#L1072-L1075), [certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L742-L771)).
  A kubelet that starts without a valid certificate needs a bootstrap kubeconfig whose token still works ([bootstrap.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L59-L103), [bootstrap.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L266-L267)), a file `kubeadm join` deletes when it has waited for the kubelet's TLS bootstrap ([kubelet.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/cmd/phases/join/kubelet.go#L255-L259)): on a node it joined, a restart throws away the token that a kubelet still running since it bootstrapped holds.
- If the nodes that go silent are at least the share of the nodes that count that `health.nodeLeaseFailureFraction` sets, 60% by default ([installation](README.md#installation)), as when many certificates expire together, Health holds the controller manager's leader Lease ([controller-manager-hold](decisions/controller-manager-hold.md)), so the controller manager signs nothing, what the approver approves once it is back included, and the nodes cannot return without new certificates.
  The nodes whose certificates expired stay silent, so the hold has no end of its own while they are that share; `spec.health.holdControllerManager: false` on the `ControlPlane` releases it at once ([field](api/controlplane.md#spec)), and such a node can ask for a new certificate only with a bootstrap credential ([nodes cut off](#nodes-cut-off-from-the-control-plane)).
- The shorter the lifetime, the shorter an outage of the approver a running node survives.

How a node leaves: the approver stops approving its CSRs, and its Node is deleted.
Its access then ends with its certificate, at most one lifetime after its last approved renewal; until then a kubelet that restarts registers its Node again.
A bootstrap token that still works lets it ask for a new certificate, which is the approver's to deny.

To cut one node off sooner, where its machine cannot be wiped, the tenant refuses it: Kubernetes revokes no certificate ([authentication.md](https://github.com/kubernetes/website/blob/31a8aead47e2/content/en/docs/reference/access-authn-authz/authentication.md?plain=1#L177-L178)), and Lodia has no field for one node.
A `ValidatingAdmissionPolicy` and its binding, created in the tenant with the admin kubeconfig, refuse every request of the node's user that admission sees, here `system:node:n1`, its renewal and its registration among them; once they are in place, delete its Node, which it can then not register again:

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

Delete too every bootstrap token the machine may hold, the one it joined with among them while it has not expired: a kubelet still running since it bootstrapped asks for a new certificate with that token once its own has expired, and a bootstrap token's user may ask for a certificate of any node's name ([who asks](#approving-kubelet-client-certificates)), which `csrapproving` approves and the policy above, which refuses only `system:node:n1`, does not refuse.
`kubeadm token list --kubeconfig admin.kubeconfig` names the tokens and `kubeadm token delete <id> --kubeconfig admin.kubeconfig` deletes one ([token.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/cmd/token.go#L86), [L152-L201](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/cmd/token.go#L152-L201)).

What it leaves the node until its certificate expires, the lifetime `cluster-signing-duration` sets at most, once no bootstrap token it holds works:

- the reads its RBAC allows, such as the list of Services, since admission sees no read ([admission-controllers.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/access-authn-authz/admission-controllers.md?plain=1#L34-L38));
- `TokenReview`s and the other reviews, which no admission policy sees ([plugin.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/generic/plugin.go#L311-L316)).

The tenant's administrators can delete the policy, as they can approve a CSR; a rotation of the client CA with `kubeletCertificates: Revoke` cuts off each node whose kubelet has not renewed under the new signer, which signs from the promotion on, by the time the old CA leaves: with `gracePeriodSeconds: 0` that is about fifteen minutes after the promotion, and the node's own renewal is refused meanwhile while the policy stands ([Forced CA rotation](#forced-ca-rotation)).

## What a control plane's pods need

### Pod Security

Every container of the pods Workloads renders runs as user and group 65532, under `seccompProfile: RuntimeDefault`, with every capability dropped but kube-apiserver's `NET_BIND_SERVICE`, on a read-only root ([control-plane-pods-locked-down](decisions/control-plane-pods-locked-down.md)), which Pod Security's `restricted` level admits.
etcd-druid's pods do not pass `restricted` ([todo.md](../todo.md)), so a tenant namespace enforces `baseline` at most.

- **OpenShift:** `restricted-v2` assigns each pod a user from the namespace's range and refuses 65532 ([scc-restricted-v2.yaml](https://github.com/openshift/cluster-kube-apiserver-operator/blob/2338c31f527f7e15e6a90fad4e36d4aed129d7a9/bindata/bootkube/scc-manifests/0000_20_kube-apiserver-operator_00_scc-restricted-v2.yaml#L32-L33)), while `nonroot-v2` admits any user but root, `NET_BIND_SERVICE` and `RuntimeDefault` ([scc-nonroot-v2.yaml](https://github.com/openshift/cluster-kube-apiserver-operator/blob/2338c31f527f7e15e6a90fad4e36d4aed129d7a9/bindata/bootkube/scc-manifests/0000_20_kube-apiserver-operator_00_scc-nonroot-v2.yaml#L6-L51)): bind the ClusterRole `system:openshift:scc:nonroot-v2` to the group `system:serviceaccounts:<namespace>` in each tenant namespace.
- **An ephemeral debug container** in a control plane pod runs as 65532 under the pod's seccomp profile, the pod's context being its default.

### Egress of a control plane

Every pod of a control plane dials only what its NetworkPolicy names ([A tenant namespace](README.md#a-tenant-namespace), [control-plane-pods-locked-down](decisions/control-plane-pods-locked-down.md)), where the management cluster's NetworkPolicy implementation enforces egress ([prerequisites](README.md#installation)).
Lodia cannot tell from the API whether it does: on a cluster that enforces nothing every pod dials anything.

What the policies leave open:

- every pod of a control plane may dial any address on the DNS ports, `network.dnsPorts`, a rehearsal's copy over UDP alone, the lookups of a tenant's URL webhooks and issuers included;
- etcd's members and its compaction Job may dial any address on the management API's ports, `network.managementAPIPorts`, since the management API server's address is a node's or the cloud's, which no CIDR rule reaches on Cilium with its defaults ([network_policy.go](https://github.com/cilium/cilium/blob/v1.20.5/pkg/k8s/network_policy.go#L214-L224));
- the API server may dial public networks, etcd's pods too, where a tenant's URL webhooks and issuers and a cloud's object store are.

The configuration's `network` section, which every tenant takes in its window ([Installation](README.md#installation)):

- **The DNS's ports** are the target ports of its pods, since most engines check a rule after the Service's address is rewritten: `[53]` by default; `[5353]` on OpenShift, whose DNS pods listen there ([daemonset.yaml](https://github.com/openshift/cluster-dns-operator/blob/09e58b646c01e9ab8a3615dfeefcde6d291b621e/pkg/manifests/assets/dns/daemonset.yaml#L28-L33)); `[53, 8053]` on a Gardener seed, 8053 for its DNS and 53 for node-local DNS, as Gardener's own rule admits ([reconciler.go](https://github.com/gardener/gardener/blob/v1.155.2/pkg/controller/networkpolicy/reconciler.go#L485-L503)).
- **The management API's ports** are 443 and 6443 by default: 6443 is the endpoint's port on kubeadm, kind, k3s and OpenShift, and 443 on EKS, GKE and AKS and the `kubernetes` Service's, which kube-apiserver fixes ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-apiserver/app/server.go#L253)).
  A cluster on another port, such as minikube's 8443 ([constants.go](https://github.com/kubernetes/minikube/blob/v1.39.0/pkg/minikube/constants/constants.go#L53)), sets it; a platform that moves its API server's port adds the new one first and drops the old one once every tenant has rolled.
- **`network.blockCIDRs`** takes the management cluster's own networks out of public networks where they are not private: global IPv6, as Gardener does for its seeds ([reconciler.go](https://github.com/gardener/gardener/blob/v1.155.2/pkg/controller/networkpolicy/reconciler.go#L298-L304)), IPv4 outside RFC 1918 and `100.64.0.0/10`, such as a GCP subnet on `240.0.0.0/4`, `198.18.0.0/15`, `192.0.0.0/24`, a documentation range or a privately used public range ([valid IPv4 ranges](https://cloud.google.com/vpc/docs/subnets#valid-ranges)), and an AWS VPC on a public range.
  On engines whose `ipBlock` matches pods and nodes, such a range left in public networks admits every pod and node on it on every port.
  Lodia takes out the images of the private ranges and of every IPv4 blocked CIDR under the well-known NAT64 prefix `64:ff9b::/96` itself; under a network-specific prefix, list the images of the five private IPv4 ranges and of the IPv4 blocked CIDRs, placed as [RFC 6052 §2.2](https://www.rfc-editor.org/rfc/rfc6052#section-2.2) places an IPv4 address for the prefix's length, which below /96 skips the `u` octet: under `64:ff9b:1::/48`, `10.0.0.0/8` is `64:ff9b:1:a00::/56`.
  Never list the prefix whole, which on an IPv6-only management cluster carries every public IPv4 destination too.
- **`network.storeEgress`** names a store that public networks leave out, as NetworkPolicy egress rules for etcd's members and Jobs: a store in the management cluster, by its namespace and pods and its pods' port; or a cloud endpoint that resolves the store's or STS's usual name to a private address, as an AWS interface endpoint with private DNS does, which a private EKS cluster has ([Private DNS](https://docs.aws.amazon.com/vpc/latest/privatelink/privatelink-access-aws-services.html#interface-endpoint-private-dns)), by the endpoints' subnets on 443.
  The store's credentials come from its Secret alone, so no metadata server or Pod Identity agent is needed ([one-client-for-a-store](decisions/one-client-for-a-store.md)).
- **`network.apiServerEgress`** names, for the API server, a webhook or an issuer on a private address or served by the management cluster, even behind a public load balancer address, which kube-proxy rewrites to a pod's address before an engine that checks after the rewrite sees it.
- In both lists, write each CIDR in its one form: the operator refuses bits beyond the prefix, a leading zero and an IPv4-mapped address, which a management API server of 1.36 or later refuses in a NetworkPolicy, whatever version the cluster runs now.
  In `blockCIDRs` it refuses a leading zero and an IPv4-mapped prefix, whose removal would leave IPv4-mapped prefixes in public networks, and takes a CIDR with bits beyond its prefix as that prefix.
- In both lists, name a destination in the cluster by a pod selector whose labels are all in its Service's selector, since the AWS network policy controller adds a Service's cluster IP only then ([endpoints.go](https://github.com/aws/amazon-network-policy-controller-k8s/blob/v1.1.12/pkg/resolvers/endpoints.go#L571)), and by the pod's port, never the Service's address or port.
  On an IPv6-only management cluster with DNS64 and NAT64, name a private IPv4 destination by its NAT64 image, or by the endpoint's IPv6 subnet where it is dual-stack, since its pods dial that image and every engine matches an IPv6 packet against IPv6 blocks alone.
  List prefixes: the operator refuses to start on an `ipBlock` of `/0` or an `except` in either list ([why](decisions/control-plane-pods-locked-down.md#why)); a rule with ports and no peer admits any address on its ports, and the operator refuses one with no peer unless each of its ports names a port, which would admit every address.

The values are checked at start by one NetworkPolicy the operator sends by dry run, and a value the management API server refuses stops the operator, naming the refusal.
An edit of the section changes the operator revision, so it reaches each tenant in its window within the fleet limit.

The engine:

- **Azure Network Policy Manager** drops a policy with an IPv6 `ipBlock` whole, its ingress included, with no error on the object ([translatePolicy.go](https://github.com/Azure/azure-container-networking/blob/v1.9.2/npm/pkg/controlplane/translation/translatePolicy.go#L246-L253), [util.go](https://github.com/Azure/azure-container-networking/blob/v1.9.2/npm/util/util.go#L380-L388)), which every policy with public networks holds: it is not supported, and on AKS the management cluster runs Azure CNI powered by Cilium or Calico ([use-network-policies](https://learn.microsoft.com/en-us/azure/aks/use-network-policies)).
- **The AWS network policy agent** on EKS writes a pod's own node address into each of its maps with every port allowed ([fw_rule_processor.go](https://github.com/aws/aws-network-policy-agent/blob/v1.6.0/pkg/fwruleprocessor/fw_rule_processor.go#L82-L86)), so a control plane pod reaches its node's host-network listeners and hostPorts, and every NodePort Service of the management cluster on its node's address ([NodePort](https://kubernetes.io/docs/concepts/services-networking/service/#type-nodeport)), whatever its policy says; a platform that must close them runs an engine that filters a pod's own node, Calico or Cilium, which EKS Auto Mode does not offer ([auto-networking](https://docs.aws.amazon.com/eks/latest/userguide/auto-networking.html)).
  The agent filters one family: "Any `IPv4` network policy rules applied to an `IPv6` cluster are ignored", and the other way round ([cni-network-policy](https://docs.aws.amazon.com/eks/latest/userguide/cni-network-policy.html)), so in IPv6 mode a pod's IPv4 leaves unfiltered through the egress plugin's interface while `ENABLE_V4_EGRESS` is `true`, its default ([README.md](https://github.com/aws/amazon-vpc-cni-k8s/blob/v1.23.2/README.md?plain=1#L703-L709)), and in IPv4 mode its IPv6 while `ENABLE_V6_EGRESS` is `true` ([README.md](https://github.com/aws/amazon-vpc-cni-k8s/blob/v1.23.4/README.md?plain=1#L693-L703)); either setting holds for every new pod of the management cluster ([README.md](https://github.com/aws/amazon-vpc-cni-k8s/blob/v1.23.4/README.md?plain=1#L715)), so it is the platform's network design.
  EKS Auto Mode takes none of the VPC CNI's settings and leaves the IPv4 of its IPv6 pods unfiltered ([auto-net-pol](https://docs.aws.amazon.com/eks/latest/userguide/auto-net-pol.html)).
  In its default standard mode the agent starts a new pod with all traffic admitted until its policies are configured ([cni-network-policy-configure](https://docs.aws.amazon.com/eks/latest/userguide/cni-network-policy-configure.html)), so a new API server pod dials unfiltered in its first moments.

### Memory limits

Every container of a control plane runs under a memory limit by default, from the configuration's `defaults.resources` ([control-plane-pods-locked-down](decisions/control-plane-pods-locked-down.md)), and each Go container but etcd's backup sidecar with `GOMEMLIMIT` at nine tenths of it:

| container | CPU request | memory request | memory limit |
|---|---:|---:|---:|
| `kube-apiserver` | 100m | 256Mi | 8Gi |
| `kube-controller-manager` | 50m | 64Mi | 4Gi |
| `kube-scheduler` | 20m | 32Mi | 512Mi |
| `konnectivity-server` | 20m | 32Mi | 128Mi |
| `lodia-tunnel` | 10m | 32Mi | 512Mi |
| `lodia-signer` | 10m | 16Mi | 32Mi |
| `konnectivity-gate` | 10m | 16Mi | 32Mi |
| `audit`, with `apiServer.audit` | 20m | 16Mi | 32Mi |
| `etcd` | 50m | 128Mi | 8Gi |
| `etcd-backup-restore` | 50m | 128Mi | 8Gi |

The figures hold a tenant of about 1 GiB of stored objects, a hundred nodes and a few thousand pods; `audit` also requests 3Gi of `ephemeral-storage` ([Audit](#audit)).
With `apiServer.audit` they hold a policy that records writes at `Request` and everything else at `Metadata`: on kind, under a tenant filled through its API with 100,000 objects of 10 KiB and 3,000 pods, the copier peaked at 10.5 MiB, and kube-apiserver at 3,315.5 MiB against 3,203.3 MiB without audit.
Recording reads at `RequestResponse` as well took kube-apiserver to 4,495.7 MiB, still under its limit, the copier to 10.7 MiB and the p99 of `LIST` from 0.438 s without audit to 1.020 s, and 11 events were truncated at 100 KiB.
A `ControlPlane`'s `resources` for its API server, controller manager and scheduler, and its class's `etcd.resources` and `etcd.sidecarResources`, raise a tenant's own.
konnectivity-server's, the tunnel's, the signer's, the gate's and the copier's figures are fleet-wide, with no field of a `ControlPlane`'s: set them for the platform's largest tenant, since a limit reserves nothing and a `GOMEMLIMIT` near a high limit leaves a small tenant's heap where `GOGC` keeps it ([gc-guide](https://github.com/golang/website/blob/e233612806dfe73ea942880ee3b985457618aa10/_content/doc/gc-guide.html#L839-L850)).

What a tenant does to its own control plane, as measured on kind's control plane filled with ConfigMaps of 10 KiB:
- kube-apiserver takes about 2.4 MiB and the controller manager about 1.5 MiB for each MiB of objects, the controller manager since its root CA publisher holds every ConfigMap whole ([certificates.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-controller-manager/app/certificates.go#L275-L280));
- an unpaginated LIST holds about four times its response while it runs, which KEP-3157 states as five ([README](https://github.com/kubernetes/enhancements/blob/7f857a9c6d3eb0b168712b58306700fc469158b2/keps/sig-api-machinery/3157-watch-list/README.md?plain=1#L211-L223));
- etcd holds its last 5,000 to 15,000 writes in its heap, whatever their size ([server.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/server.go#L76-L83)), so a 1 MiB ConfigMap updated 5,000 times needs 5 GiB in each member.

A container killed at its limit shows `OOMKilled` in its pod's last state.
`APIServerReady` names the newest exit of a replica that is not available, a native sidecar's or the gate's with its container, and a copy's `CopyFailed` names a kill at its limit; the kills of etcd, its sidecar and etcd-druid's Jobs show in their pods alone.
Such a container comes back only under a higher limit, and an etcd replays the same log at each start:
- name the higher limit with its request: under the merge by name a limit named alone takes the request with it, and the API server then sets the request to the limit ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/v1/defaults.go#L170-L185)), which can leave a member bound to its node by a local volume Pending;
- a `ControlPlane`'s own `resources` are granted at once; an edit of its class or of `defaults.resources` reaches a tenant whose `Ready` is not True only in the slot its change holds or on a new value of `lodia.io/maintain-requested-at`, and `defaults.resources` with any edit of its spec too ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md));
- an etcd-backup-restore killed while it restores a member keeps that member down the same way, since etcd waits for it;
- on a management cluster before 1.37, or on 1.37 with `MaxUnavailableStatefulSet` turned off, the roll of a highly available etcd whose members are all killed in a loop stops at its first member, which cannot be ready without quorum ([stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.36.7/pkg/controller/statefulset/stateful_set_control.go#L713-L731)), while 1.37's path for a Parallel StatefulSet, which etcd-druid's is, replaces every unavailable member ([stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_set_control.go#L863-L894)): there delete the members still at the old revision once the higher limit is granted ([Lost etcd quorum](#lost-etcd-quorum));
- a tenant whose class is gone keeps the figures its `Etcd` runs with until the class is created again under its name and granted.

A quota on compute resources in a tenant namespace:
- one on limits refuses a pod with any container that lacks one, init containers included ([pods.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/quota/v1/evaluator/core/pods.go#L147-L171)), so `defaults.resources` keeps a memory limit on every container;
- etcd-druid's Jobs, whose resources the `Etcd` cannot set, are refused by one on `cpu`, `memory`, `requests.*` or `limits.*` alike: the compaction Job requests 600m and 3Gi with no limits ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/compaction/reconciler.go#L62-L65)) and the copy Job sets none (`todo.md`);
  such a quota needs a LimitRange beside it, with a default memory limit of at least the compaction Job's 3Gi, sized for the largest tenant's database, since LimitRanger fills a limit without reading the request and a request above its limit is refused ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L236-L258)), and a `defaultRequest` of its own, since without one the copy Job requests the whole default limit ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/v1/defaults.go#L419-L424));
- one on `limits.cpu` refuses every pod of Lodia's, which sets no CPU limit, without the LimitRange's default CPU limit, of at least every CPU request it fills, the compaction Job's 600m and kube-apiserver's 100m; it becomes the CPU limit of every container, the signer and the gate included, and under such a quota a `ControlPlane` names a CPU limit with its CPU request, since a request above the filled default is refused when the pod is created.

### What a tenant namespace must not refuse

Admission in a tenant namespace refuses a pod, when it is created, for what no schema of Lodia's can see ([`placement`](api/controlplane.md#spec)): a Deployment's roll then stops with its old replicas serving, while the StatefulSet has deleted the etcd member it replaces before it creates the new one, on the path with `MaxUnavailableStatefulSet` off, its default before 1.37 ([kube_features.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/features/kube_features.go#L1839-L1843), [stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_set_control.go#L748-L760)), and on 1.37's path for a Parallel StatefulSet, which etcd-druid's is ([#L863-L894](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_set_control.go#L863-L894)), so a tenant of one member is without its etcd until the cause is fixed.
A quota on compute resources and the LimitRange it needs are under [Memory limits](#memory-limits).

- **A quota on pods or on claims**, whose `ResourceQuota` plugin is on by default ([plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubeapiserver/options/plugins.go#L164-L194)), refuses an object that would take a count or a size past its `hard`: `exceeded quota: <quota>, requested: <resource>=<n>, used: <resource>=<n>, limited: <resource>=<n>` ([controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/resourcequota/controller.go#L617-L627)):
  - `pods` counts every pod that has not ended, and a terminating one until it is gone or a grace period past its `deletionTimestamp` ([pods.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/quota/v1/evaluator/core/pods.go#L381-L399), [#L491-L508](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/quota/v1/evaluator/core/pods.go#L491-L508)), so it must hold the most pods a tenant runs at once, not the 4 or 9 of [What a tenant takes](#what-a-tenant-takes): each Deployment's replicas twice over while it rolls, the etcd members, the compaction Job's pod, a copy Job's pod for each of its `Backup`s being copied and for its restore, and a rehearsal's copy ([the pods that come and go](#what-a-tenant-takes)).
    At the defaults that is 9 without `highAvailability` and 17 with it, and one more for each copy Job; with `apiServer.replicas` the API server counts twice that, and a namespace of several tenants holds their sum.
  - `persistentvolumeclaims` and `requests.storage`, and the same for one StorageClass, `<class>.storageclass.storage.k8s.io/persistentvolumeclaims` and `<class>.storageclass.storage.k8s.io/requests.storage`, count every claim of the namespace while it exists, whatever its phase ([persistent_volume_claims.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/quota/v1/evaluator/core/persistent_volume_claims.go#L189-L216)), and a LimitRange of the type `PersistentVolumeClaim` refuses a claim whose `storage` request is below its `min` or above its `max` ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L447-L473)).
    Each etcd member has one claim, `ReadWriteOnce`, of its class's [`storage.size`](README.md#a-tenant-namespace) ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/statefulset/builder.go#L229-L254)), which the StatefulSet creates before the member whenever it finds none, and it creates no member whose claim is refused ([stateful_pod_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_pod_control.go#L154-L159), [#L381-L405](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_pod_control.go#L381-L405)): a new tenant's members, or one whose claim was deleted, then never start.
    The claims a `Retain` class leaves after a tenant is deleted ([Deletion](README.md#deletion)) count until someone deletes them.
  - `requests.ephemeral-storage` counts the copier's 3Gi in every audited API server pod, twice over while it rolls, as `pods` counts the pods.

  Set `pods` for the most at once, with room for the pods still terminating, and the claims' quota and bounds for each member's claim at its class's `storage.size`, or a `storage.size` inside them.
- **A LimitRange**, whose plugin is on by default ([plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubeapiserver/options/plugins.go#L164-L194)), fills its defaults into a pod and then refuses a container outside its bounds, or, with the type `Pod`, a pod by the sums of its containers and native sidecars ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L486-L565), [#L632-L677](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L632-L677)):
  - `max` refuses a limit or a request above it, and a container or pod with no limit of the resource ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L342-L357)); a `Container` `max` with no `default` beside it is the default limit too ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/v1/defaults.go#L402-L432)), so a `max` of CPU becomes the CPU limit of every container of Lodia's, which sets none.
    A `Container` `max` of memory below 8Gi refuses the API server, the etcd members and a rehearsal's copy, below 4Gi the controller manager too, below 3Gi the compaction Job, which requests 3Gi, and below 512Mi the scheduler; one of CPU below 600m refuses the compaction Job, and below 100m the API server too.
    A `Pod` `max` of memory below 16Gi refuses an etcd member, below 16Gi and 32Mi a rehearsal's copy, below 8Gi and 160Mi an API server, 8Gi and 672Mi in `gateway` mode, 32Mi more each with `apiServer.audit`, and etcd-druid's Jobs, which have no limit, unless a `Container` `default` fills one.
  - `min` refuses a request below it, and a container or pod with no request of the resource ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L309-L325)): a `Container` `min` above 10m of CPU or 16Mi of memory refuses the API server, whose `lodia-signer` and `konnectivity-gate` request those and `audit` 16Mi of memory, and one above the smallest request of the [defaults](#memory-limits) in any other pod refuses that pod.
  - `maxLimitRequestRatio` refuses a limit over its request above it, and a container or pod without either, once the defaults are filled ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/limitranger/admission.go#L360-L384)).
    A ratio of memory refuses a container whose limit is more times its request, and the defaults' limits are 64 times their requests for `kube-controller-manager`, `etcd` and `etcd-backup-restore`, 32 for `kube-apiserver`, 16 for `kube-scheduler` and `lodia-tunnel`, 4 for `konnectivity-server` and 2 for `lodia-signer`, `konnectivity-gate` and `audit`.
    A ratio of CPU refuses every container of Lodia's unless the LimitRange's `default` or `max` fills a CPU limit, and then that limit over each request counts: 1 CPU over `lodia-signer`'s 10m is 100.

  Set bounds that admit the figures of `defaults.resources`, of each `ControlPlane`'s `resources` and of each class's `etcd.resources` and `etcd.sidecarResources`, or figures inside the bounds; etcd-druid's Jobs take what the LimitRange fills.
- **A priority class**: a `placement.priorityClassName` of a `ControlPlane` or of its class that names no PriorityClass, or one deleted since, is refused by the `Priority` admission plugin, on by default, when the pod is created: `no PriorityClass with name <name> was found` ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/priority/admission.go#L359-L368), [plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubeapiserver/options/plugins.go#L164-L194)).
  Create the PriorityClass, or name one that exists.
  A pod of a PriorityClass that the ResourceQuota admission limits by default, as GKE limits `system-node-critical` and `system-cluster-critical` ([Installation](README.md#installation)), is refused until a quota in its namespace names the class in its scope: `insufficient quota to match these scopes: [<the scopes>]` ([controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/resourcequota/controller.go#L583-L591)).
  Create one in the tenant namespace as the installation does for the operator, its `pods` counted as above for the pods that carry the class: the Deployments' at the `ControlPlane`'s `placement.priorityClassName`, twice over while they roll, a rehearsal's copy, which is the API server's pod with only the changes of [its decision](decisions/rehearse-a-minor-step.md), and the etcd members at their class's; etcd-druid's Jobs carry none ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/compaction/reconciler.go#L501-L521), [reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdcopybackupstask/reconciler.go#L336-L353)).
- **`PodNodeSelector` and `PodTolerationRestriction`**, both off by default ([plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubeapiserver/options/plugins.go#L164-L194)), read the namespace's annotations:
  - `PodNodeSelector` merges the node selector of `scheduler.alpha.kubernetes.io/node-selector`, or without it the plugin configuration's `clusterDefaultNodeSelector`, into each pod's, and refuses a pod whose `placement.nodeSelector` gives one of its labels another value, `pod node label selector conflicts with its namespace node label selector`, or whose merged selector holds a label outside the namespace's whitelist in the plugin configuration ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/podnodeselector/admission.go#L101-L157), [#L234-L265](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/podnodeselector/admission.go#L234-L265)).
    An etcd member takes its class's node selector as a required node affinity ([what the class becomes](README.md#a-tenant-namespace)), which the plugin does not read: there a conflict leaves the member `Pending` instead.
  - `PodTolerationRestriction` merges the tolerations of `scheduler.alpha.kubernetes.io/defaultTolerations`, or without it the plugin configuration's, into each new pod's, adds `node.kubernetes.io/memory-pressure` `Exists` `NoSchedule` to every pod that is not BestEffort, and refuses a pod with a toleration that `scheduler.alpha.kubernetes.io/tolerationsWhitelist`, or without it the plugin configuration's whitelist, does not cover: `pod tolerations (possibly merged with namespace default tolerations) conflict with its namespace whitelist`, or `cluster whitelist` under the plugin configuration's ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/podtolerationrestriction/admission.go#L75-L150)).
    The whitelist then covers `placement.tolerations`, that memory-pressure toleration, which every pod of Lodia's and the compaction Job get, and the `node.kubernetes.io/not-ready` and `node.kubernetes.io/unreachable` tolerations, `NoExecute` for 300 s, that `DefaultTolerationSeconds`, on by default and earlier in the chain, adds to every pod without them ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/plugin/pkg/admission/defaulttolerationseconds/admission.go#L99-L110), [plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubeapiserver/options/plugins.go#L85-L88)).

  Set annotations whose selector and whitelist admit the `ControlPlane`'s and the class's placement, or a placement inside them.

What shows:
- for a Deployment's pod, the ReplicaSet's `FailedCreate` events, `Error creating: <the refusal>`, and the condition `ReplicaFailure` on the ReplicaSet and the Deployment ([controller_utils.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/controller_utils.go#L598-L601), [replica_set_utils.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/replicaset/replica_set_utils.go#L124-L135), [progress.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/progress.go#L99-L104)); once the Deployment's progress deadline, 600 s, which Lodia leaves at its default ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/apps/v1/defaults.go#L69-L72)), has passed, `APIServerReady` reads `ProgressDeadlineExceeded`, True while the old replicas serve, and an upgrade or a change Lodia started fails on it, `Progressing` `Failed` or `MaintenanceFailed`; a new tenant reads `APIServerReady` False, `Unavailable`, `<component> has 0 of N replicas ready`, until the deadline makes it `ProgressDeadlineExceeded` ([the reasons](api/controlplane.md#conditions-and-their-reasons));
- for an etcd member, the StatefulSet's `FailedCreate` events, `Create Pod <pod> in StatefulSet <cp>-etcd failed error: <the refusal>`, and for its claim `Create Claim <claim> for Pod <pod> in StatefulSet <cp>-etcd failed error: <the refusal>` ([stateful_pod_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_pod_control.go#L331-L362)), and `status.datastore.readyReplicas` short of `desiredReplicas` ([what breaks](#what-breaks-and-how-it-shows));
- for etcd-druid's compaction and copy Jobs, the Job's `FailedCreate` events, which the Job controller records as the ReplicaSet's does ([job_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/job/job_controller.go#L255));
- for a rehearsal's copy, `Rehearsed` False, `Refused`, `the API server refuses Pod <cp>-rehearsal-…; the reason is in Lodia's log`, and the minor step stops at `Progressing` `Failed`.

## Audit

A `ControlPlane` with `apiServer.audit.policy` records its API server's requests by that policy ([field reference](api/controlplane.md#spec), [audit](decisions/audit.md)).
kube-apiserver writes each event, one JSON line, to a file on an `emptyDir` of its pod, and the pod's native sidecar `audit` copies the file and its backups, line by line and byte for byte, to its own stdout, which carries nothing else.

**Reading the events.**
Collect the log of the container `audit` of the API server's pods; the tenant is the pod's namespace and its `lodia.io/control-plane` label, which tells a restored `ControlPlane` from its source in one namespace, and nothing the tenant writes names it.
The keys name a `ControlPlane` by namespace and name, not by UID: a platform that gives that name to another tenant in the same namespace waits until its collector has shipped the last lines of the pods of the one before, the copier's among them ([Control plane logs](#control-plane-logs), [control-plane-logs](decisions/control-plane-logs.md)).
A container runtime splits a long line into partial entries, containerd at 16 KiB and CRI-O's conmon at each read of 8 KiB ([logger.go](https://github.com/containerd/containerd/blob/v2.4.3/internal/cri/io/logger.go#L114-L202), [ctr_logging.c](https://github.com/containers/conmon/blob/v2.2.1/src/ctr_logging.c#L486-L540)); since the copier's stdout carries events alone, a collector that joins partial entries, by file or by stream, gets each event whole, within one file: the kubelet rotates a container's log every 10 seconds by one worker per node by default ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/apis/config/v1beta1/defaults.go#L256-L267)), and a rotation can cut an event between two files.
- Keep a record of at least 100 KiB: an event over 100 KiB loses its request and response objects and keeps its metadata with the annotation `audit.k8s.io/truncated` ([truncate.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/plugin/pkg/audit/truncate/truncate.go#L74-L135)).
- Parse an event with a depth bound that keeps the deeper levels raw; keep whole a record the parser refuses, and alert on it, as below: kube-apiserver records a request's body as it came, up to 10,000 levels deep, with invalid UTF-8 or a repeated key, and the copier never parses a line.
- After a restart the copier repeats, each byte for byte, what it wrote after its last saved position: while its saves succeed, at most its last write, a gap record among them; once a save has failed, a full disk among the causes, everything since the last save that succeeded, and it may then write a `FileRemoved` record for a file it had copied.
  When no save succeeds between a `PositionPastEnd`, below, and the copier's restart, as while its saves fail, the position saved before it, past the end of the file the copier found, stays, and the restart resumes there once kube-apiserver has written past it: the events between what the copier had copied and that position are lost with no record of their own, and a line across it reaches the log as its tail.
  It saves a gap record with the position it moves to before it writes the record, and a restart writes a record it finds saved before anything else, byte for byte, so while its saves succeed a restart repeats the record it was writing and never writes another in its place, unless every file the copier had seen and not read to its end is gone, removed by at least `--audit-log-maxbackup` plus one rotations within one listing of 100 ms or cut by a node's crash, below.
  Then it has no file to save the record's position with and keeps the older one, so a restart can write again records it had written and a `FileRemoved` of its own for a loss already recorded; no event is lost there.
  A node's crash with the pod still bound can make a restart repeat more than this, and write a `FileRemoved` record that names rotation for a file the crash cut, below; for every other restart this item and the gap records below hold.
  A pipeline that removes repeats compares whole records, never the `auditID`, which any client sets with the header `Audit-ID` ([audit_init.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/endpoints/filters/audit_init.go#L39-L50)).

**Gap records.**
Where events may be missing the copier writes one line of its own, which a collector tells from an event by its start, `{"kind":"AuditGap","apiVersion":"lodia.io/v1alpha1",`, with a `reason` and a `message`; alert on every one.
- `NoPosition`: the copier started without a position it could use over files that hold events, as when its saved position was cut; it copies every kept file from the oldest, and events before that file may be missing.
- `FileRemoved`: kube-apiserver's rotation removed files before the copier read them to their end, while its stdout was blocked or while it was stopped; the message names each file the copier knew of by the name it last saw it under and says how many.
  Found on resuming, it knows only the files its saved position names, and rotation may also have removed files written while the copier was stopped, so the message says at least that many.
- `PositionPastEnd`: its saved position lies past the end of its file, as after a node's crash lost the file's tail; it goes on from that end.
- `CutLine`: a backup, or the log file once its pod ends, ends inside a line, as when kube-apiserver stopped while it wrote one; the message says how many bytes are missing.
  A file kube-apiserver goes on writing after such a stop gets none, below.

A first start, on an empty directory, writes none.

**Dropped events.**
An event whose metadata alone passes 100 KiB, which a client can cause for its own requests with a long query, is dropped whole: kube-apiserver counts it in `apiserver_audit_error_total{plugin="truncate"}` and writes `Error in audit plugin 'truncate'` with an `AUDIT:` line, the event's user, verb and URI, to its own log; a write to the file that fails, a full disk among the causes, is counted under `plugin="log"` ([metrics.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/audit/metrics.go#L100-L111)).
A tenant's failing webhook can write a line that looks like one of these into kube-apiserver's log, though it never hides a real one, so the lines are a lead to confirm with the counter of the plugin the line names, read with an identity inside the tenant.

**What is lost without a record.**
On `SIGTERM` the copier copies every file to its end before it exits; what an eviction's grace of one second or a pod's grace running out cuts off is lost, and so is what a node's failure takes: what the copier had not copied when its pod is replaced on another node, whose copier starts on an empty `emptyDir`, and what the container runtime had not written to the node's disk or the collector had not shipped.
kube-apiserver's container killed while it writes an event, at its memory limit or once its grace runs out after a failed liveness probe, and restarted in the same pod leaves that event cut, since a write to a file ends short on a fatal signal ([filemap.c](https://github.com/torvalds/linux/blob/v6.12/mm/filemap.c#L4049-L4052), [L4097-L4100](https://github.com/torvalds/linux/blob/v6.12/mm/filemap.c#L4097-L4100)), and lumberjack opens the file again to append to it ([lumberjack.go](https://github.com/natefinch/lumberjack/blob/v2.2.1/lumberjack.go#L264-L289)): the cut event and the next one reach the copier's log as one line that is no JSON, and the copier, which never parses a line, writes no record.
A write that a full disk cuts short, which kube-apiserver counts under `plugin="log"`, does the same once the disk frees.
A node back from a crash with the pod still bound may have lost the tail of a file past the copier's position: the events in it go without a record, and a line it cut is joined to kube-apiserver's next event.
Neither the copier's saves nor kube-apiserver's file is synced to the node's disk ([lumberjack.go](https://github.com/natefinch/lumberjack/blob/v2.2.1/lumberjack.go#L135-L162), [backend.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/plugin/pkg/audit/log/backend.go#L70-L92)), so such a crash can take the copier's last saves too, and its restart repeats what it had copied since the last save that reached the disk.
A crash that took the log file's first line while the position naming that file reached the disk leaves a file the copier can no longer name: the restart writes a `FileRemoved` record for it, due for the events the crash took but naming rotation, and copies every kept backup again from its start, up to `--audit-log-maxsize` times `--audit-log-maxbackup`, 100 MiB times 4.
So alert, as on a gap record, on a restart of kube-apiserver's container in an audited pod, its `restartCount` in the pod's status, and on a record the collector's parser refuses, which a tenant's request can also make, above.
The kubelet compresses every rotated file of a container's log but the newest, and removes the oldest past `containerLogMaxFiles`, at each rotation ([container_log_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/logs/container_log_manager.go#L272-L305), [L352-L370](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/logs/container_log_manager.go#L352-L370)), so a collector more than one rotation behind the copier's log finds the lines it has not read compressed, and later removed, with no record.
A copier that exits is restarted by the kubelet, and its pod is not ready meanwhile, as with every sidecar of the pod; `APIServerReady` names its exit with the error it wrote to its termination file, or with the first line of a panic or a fatal error that Go's runtime wrote there.

**Disk.**
kube-apiserver keeps at most `--audit-log-maxsize` times `--audit-log-maxbackup` plus one of its files, 100 MiB times 5, and removes the oldest at each rotation.
A removed file the copier still reads keeps its blocks on the node's disk until the copier reaches its end, so while the copier is behind the files take up to `--audit-log-maxsize` times `--audit-log-maxbackup` plus two, 100 MiB times 6.
The copier requests 3Gi of `ephemeral-storage` for those files and the containers' logs together ([Memory limits](#memory-limits)), so the scheduler counts the node's disk and the kubelet, which ranks a pod under disk pressure by its whole use against its whole request, does not rank the replica first.
A platform that sets an `ephemeral-storage` limit, a namespace `LimitRange`'s default among them, sizes it for those files and for the containers' logs at the rate the policy writes, since the kubelet rotates a log only as often as above and keeps its rotated files; the `emptyDir` has no `sizeLimit`, since passing one would evict the API server.

**Exits.**
kube-apiserver runs with `terminationMessagePolicy: File`, so `APIServerReady` names its exit by its code and reason and, for the reason `Error`, says that the reason is in the previous log of its container: read that log with `--previous` on the pod it names ([A tenant namespace](README.md#a-tenant-namespace)).
An exit at its memory limit reads `OOMKilled`, whose reason the log does not hold.

**A policy change** rolls the API server's replicas, a surge at a time, and each new replica records by the new policy.

**Client addresses.**
`sourceIPs` holds the entries of `X-Forwarded-For` and `X-Real-Ip`, which any client sets, and last the address the request came from ([http.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apimachinery/pkg/util/net/http.go#L309-L355), [request.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/audit/request.go#L54-L58)):
- in `loadBalancer` and `nodePort` modes a node's address, since the API server's Service is `externalTrafficPolicy: Cluster`, for which kube-proxy masquerades every connection ([proxier.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/proxy/iptables/proxier.go#L1096-L1144)), or the client's own where Cilium's kube-proxy replacement delivers to a backend on the node that took the connection, or in its DSR mode ([kubeproxy-free](https://docs.cilium.io/en/v1.20/network/kubernetes/kubeproxy-free/));
- in `gateway` mode the Gateway's address, and through the tunnel `127.0.0.1`, since the tunnel sidecar dials the API server on loopback;
- for the tenant's own components, konnectivity-server and Lodia's clients, a management pod's or node's address, and for kube-apiserver's own requests to itself loopback, `127.0.0.1` or `::1` ([config_selfclient.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/config_selfclient.go#L36-L96)).

A request is attributed by its user: a bound ServiceAccount token carries its pod and node into the user's extra fields, which the event records ([util.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/authentication/serviceaccount/util.go#L40-L47)).

## Control plane logs

A platform ships the logs of a tenant's control plane with the collector it already runs.
Lodia builds no collector, no export field and no read path through the tenant's API: it promises which containers are the tenant's and the keys that route them, and keeps every other way to the files shut ([control-plane-logs](decisions/control-plane-logs.md)).

**What to collect.**
Select the pods of the tenant's namespace that carry `lodia.io/control-plane` with the `ControlPlane`'s name and `app.kubernetes.io/name` `kube-apiserver`, `kube-controller-manager` or `kube-scheduler`, in every replica, and keep their containers of those names and, with `apiServer.audit`, the API server's container `audit`.
The tenant is told by the pod's namespace, its `lodia.io/control-plane` label and the container's name, which a collector takes from the kubelet's file path and the API and never from a line.
The `app.kubernetes.io/name` label leaves out etcd's pods and the copy that rehearses a minor step, whose container is also named `kube-apiserver`.
The API server's other containers, `konnectivity-server`, `lodia-signer`, `lodia-tunnel` and `konnectivity-gate`, and etcd's, `etcd` and `backup-restore`, are the platform's: their names are not promised.

**Formats.**
- kube-apiserver, kube-controller-manager and kube-scheduler write klog text, which `logging-format=json` in `extraArgs` turns into JSON ([register.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/component-base/logs/json/register/register.go#L26)).
- In each of them the HTTP server's own error lines are plain text whatever `logging-format` is ([secure_serving.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/secure_serving.go#L211-L214)), but for TLS handshake errors, which go through klog from `v` 5 ([L303-L312](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/secure_serving.go#L303-L312)).
- In kube-apiserver's also the etcd client's lines, JSON which it writes at every `v` ([etcd3.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L90-L94)).
- `audit` writes one JSON record per line, but for the lines [Audit](#audit) names.

**What the tenant's containers hold of the platform's.**
At every `v` they hold the management Services they reach, those Services' addresses and the pod's paths, in their start and error lines, an etcd call or a lease call that fails and the HTTP server's error lines among them; the tenant also reads those in the API server's serving certificate and, from 1.36, at `/flagz` ([kube_features.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/component-base/zpages/features/kube_features.go#L41-L44)).
From `v` 3 kube-apiserver logs a line per request with its source address ([httplog.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/httplog/httplog.go#L101), [L261-L299](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/httplog/httplog.go#L261-L299)): for the tenant's own components, konnectivity-server and Lodia's clients a management pod's or node's, for kube-apiserver's own requests to itself loopback, and for the rest what [Client addresses](#audit) gives per mode, which `audit` records last in each event's `sourceIPs`.

**What `audit` records of the platform's.**
With `apiServer.audit`, `audit` also records the platform's own requests that the policy matches:
- those of Lodia's users, `lodia:operator`, `lodia:bootstrap` and `system:konnectivity-server`;
- the anonymous `/readyz` and `/livez` of the kubelet's probes and of Health's, about one a second per replica, since the audit filter runs after authentication ([config.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/config.go#L1059-L1075)), the kubelet's under the user agent `kube-probe/<major>.<minor>` of the management cluster's kubelet ([request.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/probe/http/request.go#L72-L91)).

A `level: None` rule for those users keeps the first out, and one for those paths and `system:anonymous` the second, the tenant's own anonymous reads of those paths with them.

**Verbosity.**
client-go logs each request and response body of a component's clients from `v` 8, the first 1,024 characters at 8, 10,240 at 9 and all of it at 10 ([request.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/rest/request.go#L1271-L1305)).
- kube-apiserver calls a webhook through such a client ([dispatcher.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go#L283), [mutating](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/mutating/dispatcher.go#L282)), so it logs each `AdmissionReview`, a Secret's data among them.
- kube-controller-manager, which runs with `use-service-account-credentials`, builds each controller's client from a TokenRequest whose response carries the token, valid an hour ([client_builder_dynamic.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/controller-manager/pkg/clientbuilder/client_builder_dynamic.go#L44-L45), [L201-L230](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/controller-manager/pkg/clientbuilder/client_builder_dynamic.go#L201-L230)), so from `v` 9 it logs the tokens of the tenant's controllers.

So a platform that ships logs to the tenant keeps `v` and every `vmodule` level below 8.
`v` and `logging-format` pass through `extraArgs` ([field reference](api/controlplane.md#spec)), where a change rolls the replicas.

**With `logging-format=json`** `APIServerReady` quotes kube-scheduler's last line, and a minor step's rehearsal its copy's, in place of the fatal line they find as klog text ([A tenant namespace](README.md#a-tenant-namespace)).

**Lines a tenant writes.**
A line a tenant's request makes a component write can look like a klog line of its own in text, a webhook's error among them ([A tenant namespace](README.md#a-tenant-namespace)), or like a JSON object.
Route and attribute by the keys above, never by a line's text, and keep a line's parsed fields apart from the keys, as Fluent Bit's `Merge_Log_Key` does ([kubernetes.c](https://github.com/fluent/fluent-bit/blob/v5.2.1/plugins/filter_kubernetes/kubernetes.c#L486-L541)).

**Volume.**
The kubelet keeps 5 files of 10 MiB per container by default ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/apis/config/v1beta1/defaults.go#L256-L261)), so a collector that falls behind loses lines.

## Packing pods by a scarce resource

A `ControlPlane` with `scheduler.nodeResourcesFit.scoringStrategy` has its scheduler score the nodes a pod fits on by the resources the strategy names ([field reference](api/controlplane.md#spec), [scheduler-configuration](decisions/scheduler-configuration.md)).
`MostAllocated` prefers the nodes that already have the most of those resources allocated, which packs pods onto fewer nodes; `LeastAllocated` prefers the nodes with the least allocated and spreads them ([control plane configuration](https://docs.aws.amazon.com/eks/latest/userguide/control-plane-configuration.html), read 2026-12-08).
kube-scheduler runs `LeastAllocated` on `cpu` and `memory` where no strategy is set ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/v1/defaults.go#L231-L247), [L33-L36](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/v1/defaults.go#L33-L36)).
The strategy applies to the pods that name no `schedulerName`, since it is the default profile's.

EKS says that where GPUs are the scarce resource, weighting `nvidia.com/gpu` above `cpu` and `memory` concentrates the pods that request one onto nodes already partly occupied ([control plane configuration](https://docs.aws.amazon.com/eks/latest/userguide/control-plane-configuration.html), read 2026-12-08); the same weights in a `ControlPlane`:

```yaml
spec:
  scheduler:
    nodeResourcesFit:
      scoringStrategy:
        type: MostAllocated
        resources:
        - name: nvidia.com/gpu
          weight: 100
        - name: cpu
          weight: 1
        - name: memory
          weight: 1
```

**An edit** of the strategy rolls the scheduler's pods and no other component's.

**Weights are relative.**
A node's score is the sum of each resource's score times its weight, over the sum of the weights ([most_allocated.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/noderesources/most_allocated.go#L29-L45)), so only the ratio between the weights of one strategy matters.
Left out, `resources` is `cpu` and `memory` at 1 each, and a weight is 1.

**Which pods a resource counts for.**
A resource other than `cpu`, `memory` and `ephemeral-storage`, a GPU among them, weighs nothing for a pod that does not request it ([resource_allocation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/noderesources/resource_allocation.go#L176-L191), [L216-L231](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/noderesources/resource_allocation.go#L216-L231), [types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/types.go#L1611-L1632), [utils.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/util/utils.go#L200-L204)).
`cpu` and `memory`, where the strategy lists them, weigh for every pod, a container that names neither counted as 100m and 200Mi ([L245-L250](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/noderesources/resource_allocation.go#L245-L250), [pod_resources.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/util/pod_resources.go#L28-L31)), and so does `ephemeral-storage` where the strategy lists it ([L214-L215](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/noderesources/resource_allocation.go#L214-L215)).

**What packs and what does not**, as measured, and at the sizes measured.
The runs were kube-scheduler v1.35.11, v1.36.7 and v1.37.3, each against an API server of its own minor, three runs of each row.
The nodes had 8 CPUs, 32 Gi and 4 GPUs and were objects alone, in one zone when three and in two when ten; the pods asked 1 CPU and 1 Gi, a GPU pod one GPU more, and were created one at a time; no kubelet ran, so no pod started.
A workload's replicas are the pods one Service selects, which the scheduler's default spreading, below, groups as it groups a Deployment's or a StatefulSet's pods ([spread.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/helper/spread.go#L37-L93)), and each cell is the pods a node got.
The three minors placed alike in every row below.

| nodes and pods | no strategy | `MostAllocated` |
|---|---|---|
| 3 nodes, 6 replicas of one workload | 2-2-2 | 2-2-2 |
| 10 nodes, 10 replicas of one workload | one each | one each |
| 10 nodes, 20 replicas of one workload | two each | two each |
| 10 nodes, 8 GPU replicas of one workload | one each | one each, with or without a GPU at 100 |
| 10 nodes, 10 pods of no workload | one each | 8-2 |
| 3 nodes, 6 workloads of one pod | 2-2-2 | 6 on one node |
| 10 nodes, 10 workloads of one pod | one each | 8-2 |
| 10 nodes, 5 workloads of two replicas | one each | 5-5, no node with two pods of one workload |
| 10 nodes, 2 workloads of five replicas | one each | 2-2-2-2-2, no node with two pods of one workload |
| 2 nodes, a pod beside another workload's pod | apart | together |

On two nodes the replicas of one workload also stayed as they land without a strategy, but for four GPU replicas with a GPU at 100, which landed three and one where they land two and two without it, at every minor.
So the strategy packs pods of different workloads, and pods of no workload, onto each other, and on three and ten nodes it left one workload's own replicas where they land without it.
What holds the replicas apart is a second scorer: for pods that a Service selects, or that a ReplicaSet, a StatefulSet or a ReplicationController owns as their controller, and that name no constraint of their own, kube-scheduler spreads over hostnames at a skew of 3 and over zones at 5 ([plugin.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/podtopologyspread/plugin.go#L46-L57), [scoring.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/podtopologyspread/scoring.go#L63-L77), [common.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/podtopologyspread/common.go#L62-L75), [spread.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/helper/spread.go#L37-L93)), and adds that score at weight 2 against `NodeResourcesFit`'s 1 ([default_plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/v1/default_plugins.go#L40-L52)).
How far it pulls depends on the count of nodes, on the zones and on the replicas already placed ([scoring.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/podtopologyspread/scoring.go#L106-L113), [L213-L226](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/podtopologyspread/scoring.go#L213-L226), [L255-L266](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/podtopologyspread/scoring.go#L255-L266)), so the rows are cases and not a rule.
The field has no switch for stacking one workload's own replicas, and the same runs show what would: with `NodeResourcesFit` scored at weight 10 or 100, or with the default spreading off, the replicas stacked, 6 on one of three nodes, 8-2 of ten, 8-8-4 of twenty and 4-4 for eight GPU replicas of ten nodes, and at weight 5 they stacked in part: 5-1 for six replicas on three nodes, 5-3-1-1 for ten and 8-8-3-1 for twenty on ten nodes at v1.37.3 and v1.36.7, over more nodes at v1.35.11.

## Workload identity

A tenant's pods prove who they are to a cloud or to Vault with their ServiceAccount tokens once the cloud trusts the tenant's issuer, which reads the issuer's two documents, the discovery document and its key set, from a public URL ([service-account-issuer](decisions/service-account-issuer.md), [public-discovery](decisions/public-discovery.md)).
Lodia serves them for every tenant with `serviceAccount.discovery: Public`; a platform that serves its own sets `serviceAccount.issuer` instead.

### Turning it on

1. Pick the public base URL and keep it: every published tenant's issuer is `<url>/<metadata.uid>`, and a changed URL changes every one of them, below.
2. Install the chart with `discovery.url` and, if `lodia-discovery` does not suit, `discovery.namespace`, a namespace of its own: the chart renders the server `lodia-tunnel discovery`, two replicas behind the ClusterIP Service `<release>-discovery` on port 80, its probes on 8081 (`/readyz`, `/healthz`), and the write policy `discovery-documents.lodia.io-<namespace>` with its binding ([README](README.md#installation)).
   The setting is one of the inputs of the operator revision, so it reaches each tenant at its grant, in its window and slot.
3. Route the URL to the Service through the platform's proxy, which terminates TLS with the public certificate, below.
4. Set `serviceAccount.discovery: Public` on a tenant, at creation for trust between clusters, since a default issuer left behind stays accepted for a year ([field reference](api/controlplane.md#spec)).
   Workloads writes the documents, then rolls the API server twice, the first to accept the new issuer and the second to sign with it; `status.serviceAccount.issuers` lists it once the first rollout's template carries it, its documents served already.
5. Register the tenant's public issuer, `<discovery.url>/<metadata.uid>`, with each cloud once `status.serviceAccount.issuers` lists it, which is when its documents are served, and delete the registration once it leaves the list, when no token it signed can be valid, and every registration of a `ControlPlane` once it is deleted.
   This recipe registers no other entry of the list: the default issuer, `https://kubernetes.default.svc.<clusterDomain>`, is every kubeadm-family cluster's, and one set in `serviceAccount.issuer` is the platform's own to register.
   AWS allows 100 OIDC providers per account by default and up to 700 on request ([IAM quotas](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html)): one per registered issuer, two per published tenant for a year after a change of URL.
6. Restart the pods that need the identity: the kubelet renews a projected token at 80% of its lifetime or after 24 hours ([Configure Service Accounts for Pods](https://kubernetes.io/docs/tasks/configure-pod-container/configure-service-account/#launch-a-pod-using-service-account-token-projection)), so a pod keeps a token of the old issuer until then.

### In the tenant

- **AWS**: install [amazon-eks-pod-identity-webhook](https://github.com/aws/amazon-eks-pod-identity-webhook), which projects a token of the audience `sts.amazonaws.com` into the pods of a ServiceAccount annotated with a role; the role's trust policy names the provider of the tenant's issuer.
- **Azure**: install [azure-workload-identity](https://azure.github.io/azure-workload-identity/docs/)'s webhook, whose tokens carry the audience `api://AzureADTokenExchange`, and a federated credential of the tenant's issuer.
- **GCP**: a workload identity pool provider of the tenant's issuer and a credential configuration that reads a projected token of the provider's audience ([workload identity federation with Kubernetes](https://cloud.google.com/iam/docs/workload-identity-federation-with-kubernetes)).
- **Vault**: a JWT auth method whose `oidc_discovery_url` is the tenant's issuer, and a role whose `bound_audiences` names an audience of its own that the pod's projected token asks for ([Vault](https://developer.hashicorp.com/vault/docs/auth/jwt/oidc-providers/kubernetes)); never accept the API's audience, `https://kubernetes.default.svc.<clusterDomain>`, which every token of the tenant carries.
- An entry of `apiServer.extraArgs`' `api-audiences` becomes an audience of every token asked for without one and of every pod's default token, so `sts.amazonaws.com` there makes every pod's default token valid at AWS: give each relying party a projected token of its own audience instead.

### The proxy

The server speaks plain HTTP and builds nothing from `Host`; the proxy holds the public certificate, TLS and the rate limit, and passes the path as it is, `<path of the URL>/<uid>/.well-known/openid-configuration` and `…/openid/v1/jwks`.
Keep the hop from the proxy to the Service inside a network you trust.
The server closes a connection idle for 620 seconds, longer than the 600 a Google load balancer keeps one to its backend ([request distribution](https://docs.cloud.google.com/load-balancing/docs/https/request-distribution)); a proxy that keeps an idle connection to the server longer can send a request on one the server has just closed and answer it with an error, so set its idle timeout to the backend under 620 seconds.

- **Gateway API**: an `HTTPRoute` in the discovery namespace, with the Service as its backend on port 80 and no path rewrite, on an HTTPS listener on 443 whose hostname is the URL's, whose `allowedRoutes` admits the discovery namespace, and whose hostname no tenant's route can take: a tenants' listener for `*.example.com` matches every name under it, so give the URL a host outside it.
  An `HTTPRoute` in another namespace than the Service's needs a `ReferenceGrant` in the discovery namespace ([ReferenceGrant](https://gateway-api.sigs.k8s.io/reference/api-types/referencegrant/)).
  Envoy Gateway's `BackendTrafficPolicy` targets the `HTTPRoute` and lives in the route's namespace ([backendtrafficpolicy_types.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/backendtrafficpolicy_types.go#L43-L45), [policy_helpers.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/policy_helpers.go#L28-L38)), for a rate limit and for `timeout.http.connectionIdleTimeout` under 620 seconds, since Envoy Gateway keeps an idle connection to a backend for an hour by default ([shared_types.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/shared_types.go#L690-L693), [timeout_types.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/timeout_types.go#L31-L36)).
- **Ingress**: an `Ingress` reaches only a Service of its own namespace ([types.go](https://github.com/kubernetes/api/blob/v0.37.3/networking/v1/types.go#L534-L535)), so it lives in the discovery namespace, with no rewrite and the health check on the probe port `8081` and `/readyz`.
  On GKE, a `BackendConfig` in the discovery namespace whose `healthCheck` has `type: HTTP`, `port: 8081` and `requestPath: /readyz`, which `discovery.service.annotations` attaches to the Service with `cloud.google.com/backend-config: '{"default": "<name>"}'` ([BackendConfig](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/ingress-configuration)), beside `cloud.google.com/neg: '{"ingress": true}'` where container-native load balancing is not the default ([container-native load balancing](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/container-native-load-balancing)).
  On an AWS ALB, the `Ingress` takes `alb.ingress.kubernetes.io/target-type: ip`, `alb.ingress.kubernetes.io/healthcheck-port: '8081'` and `alb.ingress.kubernetes.io/healthcheck-path: /readyz` ([annotations.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.7.1/docs/guide/ingress/annotations.md#L217), [annotations.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.7.1/docs/guide/ingress/annotations.md#L888-L917)), and `discovery.namespaceLabels` sets `elbv2.k8s.aws/pod-readiness-gate-inject: enabled` on the namespace, which gives the server's pods the target's readiness gate, with `target-type: ip` alone ([pod_readiness_gate.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.7.1/docs/deploy/pod_readiness_gate.md#L6)).
- The namespace holds nothing but the chart's objects, the documents, the route and what the route reads beside the Service: the chart enforces Pod Security `restricted` there and deletes it, the route included, on an uninstall, a renamed namespace or an unset URL; a namespace made first takes `--take-ownership`.
  Any write there, to the server, its Service, its NetworkPolicy, the route or a document, is the power to sign as every published tenant: only the chart's installer and the route's owner write there, and the write policy refuses everyone but the operator a document.

### Reading it

- `status.serviceAccount.issuers` is what the API server accepts, the signing issuer first; read it, not `Ready`, for the issuer.
- `APIServerReady` True with `DiscoveryUnsupported` or `TooManyIssuers` holds nothing, a grant, a step or an edit, and its message says why the issuer the spec asks for does not sign or its documents are not served (rows above).
- `GET <issuer>/.well-known/openid-configuration` through the proxy answers the document a cloud reads; the server answers 404 with `Cache-Control: no-store` for a tenant whose documents it does not serve, and logs once why.

### Do not change the URL

A changed URL changes each published tenant's issuer through two rollouts at its grant, while the server serves the new URL's documents at once: each tenant's tokens fail at its clouds from the server's roll until its second step, under `DiscoveryUnsupported`, and pods keep tokens of the old issuer until the kubelet renews them.
Register each tenant's new entry as it is listed, and expect two OIDC providers per tenant for a year.
A restore is a new `ControlPlane` with a new UID: a published tenant restored signs as a new issuer, which the platform registers again ([restore-replaces-the-source](decisions/restore-replaces-the-source.md)).
Ending a refusal of the discovery namespace, a quota or a policy, rolls every tenant whose first step it kept at once, outside the window and the fleet's slots.

## The platform under the gateway mode

What `endpoint.gateway` asks of the platform, beyond the [prerequisites](README.md#installation).

### Gateway implementations

The core of Gateway API's `GATEWAY-TLS` conformance profile is `TLSRoute` in passthrough ([profiles.go](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/utils/suite/profiles.go#L99-L110), [the test's listener](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/tests/tlsroute-simple-same-namespace.yaml#L34-L35)), which is all Lodia uses.
These reports, kept in the Gateway API repository at v1.6.3, each the newest of its implementation, pass that core:

| implementation | report (Gateway API version) |
|---|---|
| agentgateway | [v1.1.0](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.5/agentgateway-agentgateway/v1.1.0-report.yaml) (v1.5.1) |
| Cilium | [v1.20.0-pre.2](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.5/cilium/experimental-v1.20.0-pre.2-default-report.yaml) (v1.5.1) |
| Envoy Gateway | [v1.8.0](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.5/envoy-gateway/experimental-v1.8.0-default-report.yaml) (v1.5.1) |
| Istio | [1.28](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.4.0/istio-istio/1.28.0-default-report.yaml) (v1.4.0) |
| kgateway | [v2.3.0-beta.3](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.5/kgateway/v2.3.0-beta.3-report.yaml) (v1.5.1) |
| NGINX Gateway Fabric | [v2.6.0](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.5/nginx-nginx-gateway-fabric/experimental-2.6.0-default-report.yaml) (v1.5.1) |
| Traefik | [v3.7](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/conformance/reports/v1.5/traefik-traefik/experimental-v3.7.0-default-report.yaml) (v1.5.1) |

Lodia's gates run on Envoy Gateway v1.9.3 ([the gate](../test/e2e/README.md#the-gateway-gate)).

## The platform under the load balancer mode

What `endpoint.loadBalancer` asks of the platform, beyond the [prerequisites](README.md#installation).
Each tenant has two Services of type LoadBalancer: the API server's, `<cp>-kube-apiserver`, on 443, and konnectivity's, `<cp>-konnectivity`, on 8132, which the agents dial and which publishes the API server's pods before they are ready ([api-exposure](decisions/api-exposure.md)).
Both carry the spec's `loadBalancerClass` and `loadBalancerSourceRanges`; the API server's carries `annotations` as they are and konnectivity's `konnectivity.annotations`, since a name or an address an annotation claims belongs to one load balancer: the annotation that asks a provider for an address is the platform's to write.
Name a `host`, and a `konnectivity.host`, when the tenant's addresses must be known before its load balancers exist or must outlive them; without one a part takes the address its load balancer reports and follows it, and the endpoint waits for both ([the field](api/controlplane.md#status)).
Where the provider shares an address between Services on other ports, both Services can share it, and `konnectivity.host` is `host`; elsewhere konnectivity's load balancer has an address of its own.
A `ResourceQuota` on Services in the tenant's namespace must allow both, and one on `services.loadbalancers` or `services.nodeports` two: a Service the quota refuses is reported as a refused Service, `APIServerReady` `Refused`.
konnectivity's load balancer must route on an endpoint's `ready` condition, which every pod of the Service carries, as kube-proxy does: on AWS keep its targets `instance`, the default ([the prerequisite](decisions/api-exposure.md)).

### An address known in advance

An IP `host` is an address the platform reserved and asks its load balancer for in `annotations`, and an IP `konnectivity.host` one it asks konnectivity's load balancer for in `konnectivity.annotations`.
With both named, the endpoint, the certificates and the kubeconfigs exist from the first pass, and the API servers start while the load balancers are still being made ([example](api/examples/controlplane-loadbalancer-ip.yaml)); with `host` alone the endpoint waits for konnectivity's load balancer.
The tenant's pods dial the address directly, so no proxy runs on its nodes.
Each recipe goes under `spec.endpoint.loadBalancer`, with its konnectivity shape.

**GKE**, ingress-gce v1.43.4:

```yaml
host: 203.0.113.10
loadBalancerClass: networking.gke.io/l4-regional-external
annotations:
  networking.gke.io/load-balancer-ip-addresses: edge
konnectivity:
  host: 203.0.113.10
  annotations:
    networking.gke.io/load-balancer-ip-addresses: edge
```

- The class selects the controller of regional external load balancers ([gce_annotations.go](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/annotations/gce_annotations.go#L48-L50)), the one that reads the annotation ([hold.go](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/address/hold.go#L38-L53)).
- `edge` is the name of an address reserved in the cluster's region, and `host` is the IP address it holds; a reserved static address takes several forwarding rules, one per Service ([service parameters](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/service-load-balancer-parameters), read 2026-11-29), so both Services share it on their own ports.
  A name the controller does not find is skipped ([l4_static_address.go](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/annotations/l4_static_address.go#L60-L99)), and the forwarding rule then keeps the address it has or gets a new one ([to_use.go](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/address/to_use.go#L35-L45), [manager.go](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/address/manager.go#L272-L281)), which Lodia reports as `AddressMismatch`.

**AWS**, AWS Load Balancer Controller v3.6.3:

```yaml
host: 198.51.100.20
loadBalancerClass: service.k8s.aws/nlb
annotations:
  service.beta.kubernetes.io/aws-load-balancer-scheme: internet-facing
  service.beta.kubernetes.io/aws-load-balancer-subnets: subnet-0a1b2c3d
  service.beta.kubernetes.io/aws-load-balancer-eip-allocations: eipalloc-0a1b2c3d4e5f6a7b8
konnectivity:
  host: 198.51.100.21
  annotations:
    service.beta.kubernetes.io/aws-load-balancer-scheme: internet-facing
    service.beta.kubernetes.io/aws-load-balancer-subnets: subnet-0a1b2c3d
    service.beta.kubernetes.io/aws-load-balancer-eip-allocations: eipalloc-1b2c3d4e5f6a7b8c9
```

- The class hands the Service to the controller ([nlb.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/docs/guide/service/nlb.md?plain=1#L41)), and the NLB is `internal` unless the scheme says `internet-facing` ([nlb.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/docs/guide/service/nlb.md?plain=1#L6-L11)).
- The controller refuses allocations on an internal NLB, and a count of them that differs from the subnets' ([model_build_load_balancer.go](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/pkg/service/model_build_load_balancer.go#L328-L336)).
  Each subnet is in a zone of its own ([annotations.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/docs/guide/service/annotations.md?plain=1#L139)), so the one allocation that an IP `host` names is an NLB in one subnet and one zone.
  For every zone, name a DNS name ([a name](#a-name)) and leave the allocations out.
- An NLB reports a host name and no IP address ([service_controller.go](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/controllers/service/service_controller.go#L252-L266)), so `LoadBalancerReady` reads `Unverified`: nothing compares `host` with the NLB, and the allocation's address is yours to check.
- An NLB is one Service's, so konnectivity's is a second NLB with an Elastic IP of its own, and its `annotations` repeat the scheme and the subnets, which `annotations` do not give it.
  Its targets stay `instance`, the default with the class ([nlb.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/docs/guide/service/nlb.md?plain=1#L49)), which reach the pods through kube-proxy; an `ip` target takes no new connection until it passes the NLB's health check, 3 checks 10 seconds apart by default ([annotations.md](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.6.3/docs/guide/service/annotations.md?plain=1#L45-L48)), so a new API server pod would wait for its agents about that long.

**Azure**, cloud-provider-azure v1.37.5, whose annotation is [`azure-load-balancer-ipv4`](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.5/pkg/consts/consts.go#L214-L219):

```yaml
host: 203.0.113.30
annotations:
  service.beta.kubernetes.io/azure-load-balancer-ipv4: 203.0.113.30
konnectivity:
  host: 203.0.113.30
  annotations:
    service.beta.kubernetes.io/azure-load-balancer-ipv4: 203.0.113.30
```

- The address must belong to a public IP resource in the cluster's resource group, or in the one that `service.beta.kubernetes.io/azure-load-balancer-resource-group` names ([azure_loadbalancer.go](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.5/pkg/provider/azure_loadbalancer.go#L4298-L4307)).
  An address not found there fails the Service's reconcile ([azure_loadbalancer.go](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.5/pkg/provider/azure_loadbalancer.go#L1379-L1390)), so the Service gets no address and `LoadBalancerReady` reads `WaitingForLoadBalancer`.
- Two Services that name one public IP share it while no other Service takes their ports on it ([azure_loadbalancer.go](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.5/pkg/provider/azure_loadbalancer.go#L3277-L3300)), so konnectivity's names `host`'s.

**MetalLB**, v0.16.2:

```yaml
host: 203.0.113.40
annotations:
  metallb.io/loadBalancerIPs: 203.0.113.40
  metallb.io/allow-shared-ip: edge
konnectivity:
  host: 203.0.113.40
  annotations:
    metallb.io/loadBalancerIPs: 203.0.113.40
    metallb.io/allow-shared-ip: edge
```

- An address that MetalLB does not own, or that another Service holds, is not assigned: the Service gets a warning event and no address, `WaitingForLoadBalancer` ([usage](https://github.com/metallb/metallb/blob/v0.16.2/website/content/usage/_index.md?plain=1#L16-L35)).
- Both Services pin the address beside one sharing key: MetalLB puts two Services of one key on one address only where they name it, or where the free address it picks happens to fit both ([allocator.go](https://github.com/metallb/metallb/blob/v0.16.2/internal/allocator/allocator.go#L717-L764)); without the key the second Service gets no address.

### A name

A name `host` is a record the platform keeps pointing at the load balancer, which may report one address, several or a host name, and be made again ([example](api/examples/controlplane-loadbalancer-name.yaml)).
Where both Services share an address, `konnectivity.host` is the same name; where konnectivity's load balancer has an address of its own, `konnectivity.host` is a name of its own pointing there.
With both named, the tenant is built at the names from the first pass, and its pods reach the API through `apiserver-proxy` on every node ([what that asks](#the-nodes-proxy)).

- By hand, an A record at an address that a recipe above asks the load balancer for, or a CNAME to the host name the load balancer reports.
- With external-dns, the annotation `external-dns.kubernetes.io/hostname: <host>` in `annotations` alone, which makes it write an A or a CNAME record for the Service's address or host name ([annotations.md](https://github.com/kubernetes-sigs/external-dns/blob/v0.24.0/docs/annotations/annotations.md?plain=1#L106-L120)); in `konnectivity.annotations` too it would have both Services claim the name, which with two addresses may go to konnectivity's load balancer, with only 8132 behind it, so konnectivity's own name goes there instead.
  The name must match external-dns's domain filter ([annotations.md](https://github.com/kubernetes-sigs/external-dns/blob/v0.24.0/docs/annotations/annotations.md?plain=1#L95)), and releases before v0.22.0 read the annotation as `external-dns.alpha.kubernetes.io/hostname` ([annotations.md](https://github.com/kubernetes-sigs/external-dns/blob/v0.24.0/docs/annotations/annotations.md?plain=1#L35-L36)).

Health asks for the name from the tenant's first pass.
Until it resolves, `Reachable` reads `ExternalProbeFailed` and `Ready` waits, and a resolver that was told that the name does not exist remembers it for the zone's negative TTL, the lower of the SOA's `MINIMUM` and its own TTL ([RFC 2308 §5](https://www.rfc-editor.org/rfc/rfc2308#section-5)).
So create the record before the `ControlPlane`, at a reserved address.
external-dns writes it only after the load balancer has an address, so with it keep the zone's negative TTL low.

### When the load balancer does not take the address

`LoadBalancerReady` reads `AddressMismatch` when `host` is an IP address, the API server's Service reports IP addresses, and `host` is not among them, or the same of `konnectivity.host` and konnectivity's Service; the message names the Service and both addresses.
The tenant is built at its hosts and nothing moves; `Ready` waits on `LoadBalancerReady`, and Health's probe, which goes to `host` and to `konnectivity.host`, fails until the load balancers hold them.
Look at the annotation that asks for `host`: missing, misspelt, or not read by the controller that serves the Service's `loadBalancerClass`, it leaves the load balancer to take an address of its own, and on GKE so does a name that no reserved address bears.
An address that another Service holds, or that is not reserved where the provider looks, gives no address on MetalLB, and `LoadBalancerReady` reads `WaitingForLoadBalancer` ([the recipes](#an-address-known-in-advance)).
On Azure an address not found in the resource group fails the Service's reconcile ([azure_loadbalancer.go L1379-L1390](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.5/pkg/provider/azure_loadbalancer.go#L1379-L1390)), and one another Service already uses is shared unless that Service takes the same port on it, 443 for the API server's or 8132 for konnectivity's, which fails the reconcile too ([L3277-L3300](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.5/pkg/provider/azure_loadbalancer.go#L3277-L3300)): a restore's source holding the address is that case.
A platform that translates a public address into its load balancer's private one reports an address that no IP `host` can name: use a DNS name ([the field](api/controlplane.md#spec)).

Repair it in place: edit `endpoint.loadBalancer.annotations`, or `endpoint.loadBalancer.konnectivity.annotations` for konnectivity's, which with `loadBalancerSourceRanges` are what a living tenant's `endpoint` still lets change.
Nothing else moves, and `LoadBalancerReady` turns True once each Service reports its host.
Whether a provider moves a live load balancer to another address is its own: MetalLB does ([service.go](https://github.com/metallb/metallb/blob/v0.16.2/controller/service.go#L143-L156)).
GKE deletes the forwarding rule and creates it again with the new address, which cuts the tenant's public path meanwhile ([forwarding_rules.go](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/resources/forwarding_rules.go#L274-L284), [L302-L313](https://github.com/kubernetes/ingress-gce/blob/v1.43.4/pkg/l4/resources/forwarding_rules.go#L302-L313)).

### Who may connect

`loadBalancerSourceRanges` become both Services' own, which restrict who may reach their load balancers, 443 and 8132 alike, where the provider supports them ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.2/staging/src/k8s.io/api/core/v1/types.go#L6376-L6382)); a living tenant takes a change.
Everything that connects must be inside them: the tenant's nodes (the kubelets, `kubeadm join`, `apiserver-proxy` and the konnectivity agents), the people and automation that hold a kubeconfig, the pods when `host` is an IP address, and Lodia's Health.

Health's probes dial the public endpoint and konnectivity's load balancer at 8132 from the management cluster, so `loadBalancerSourceRanges` must hold what they come from, or they are dropped and `Reachable` reads `ExternalProbeFailed`: the management cluster's pod range where kube-proxy delivers them on the node, and the cluster's egress address where they leave the cluster ([what the probe proves](README.md#health)).

## The node's proxy

`apiserver-proxy` is how a tenant's pods reach their API wherever they do not dial an IP address: in `gateway` mode, and in `loadBalancer` mode unless `endpoint.loadBalancer.host` is an IP address ([api-exposure](decisions/api-exposure.md)).

### What a tenant's cluster must allow

An IP `host` is the way out of all of it but the NetworkPolicy and the HTTP egress proxies: the pods dial the load balancer through kube-proxy and no proxy runs.

- **Pod Security:** `kube-system` has to admit `apiserver-proxy`, whose `hostNetwork` and `NET_ADMIN` the Baseline level forbids ([pod-security-standards](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/security/pod-security-standards.md#baseline)), so a namespace label enforcing `baseline` or `restricted` there stops in-cluster API access.
- **NetworkPolicy:** a tenant's egress policies must allow pods the advertise address and 6443, `240.0.0.1:6443` by default, which is what connections to the `kubernetes` Service resolve to ([api-exposure](decisions/api-exposure.md)); with an IP `host`, `host` and 443.
- **Windows and virtual-kubelet nodes:** they run no `apiserver-proxy`, so a pod there gets no in-cluster API path through `kubernetes.default`.
- **HTTP egress proxies:** the in-cluster path ends in a direct connection, `apiserver-proxy`'s to the tunnel in `gateway` mode and to the load balancer otherwise, and the pods' to an IP `host`, so a node that reaches that address only through an HTTP proxy gets no in-cluster API path; support for that is undecided.
- **IPv6:** a tenant whose first service range is IPv6 names the advertise address, from a /48 its platform drew ([the field](api/controlplane.md#spec)).
- **Connections:** a node's proxy carries at most 1000 connections and 128 from one source address, which for every host-network client of the node is the node's own; it closes the connection that is over a cap, and at the first cap its pod is not ready.
- **The proxy's pod:** each change of the `lodia-tunnel` image rolls the DaemonSet and ends the connections through it, and on a fresh node a CNI that reaches the API through the `kubernetes` Service waits for the proxy's pod.

### Platform matrix

The in-cluster path, `kubernetes` to the advertise address, `240.0.0.1:6443` by default, through `apiserver-proxy`, and in `gateway` mode through the tunnel:

| platform | how it was checked | result |
|---|---|---|
| kindnet and kube-proxy, Envoy Gateway v1.9.3, Kubernetes v1.37.0 | `TestGatewayGate`, every pull request ([the gate](../test/e2e/README.md#the-gateway-gate)) | passes |
| Cilium v1.20.4, `kubeProxyReplacement=true`, tunnel routing, no kube-proxy (`addons.kubeProxy.enabled: false`), Kubernetes v1.37.0, kernel 6.12.54-linuxkit | once by hand on kind, repeated by no CI job: `helm upgrade --install cilium oci://quay.io/cilium/charts/cilium --version 1.20.4 --set kubeProxyReplacement=true,k8sServiceHost=<api host>,k8sServicePort=443,dnsPolicy=Default,ipam.mode=kubernetes,operator.replicas=1`; `dnsPolicy=Default` lets the agent resolve the API hostname before CoreDNS runs | socket load balancing on, `cilium-dbg service list` holds `10.32.0.1:443 => 240.0.0.1:6443` (`10.32.0.1` the tenant's `kubernetes` ClusterIP), and a pod's loop to `https://kubernetes.default` answered 600 new-connection and 600 reused-connection requests in a minute, none failed |

Both rows ran in `gateway` mode; `TestLoadBalancerGate` runs the path without the tunnel, in `loadBalancer` mode, on every pull request ([the gate](../test/e2e/README.md#the-loadbalancer-gate)).

## What breaks, and how it shows

| symptom | look at |
|---|---|
| `DatastoreReady=False`, `DatastoreClassNotFound` | before the `Etcd` exists: the `DatastoreClass` that `spec.datastoreClassName` names, or that the claims of a previous `Etcd` record, is missing, or no class is annotated `lodia.io/is-default-class: "true"`; the message says which. Deleting a class that running `Etcd`s record never shows here ([dedicated-etcd-by-default](decisions/dedicated-etcd-by-default.md)) |
| `DatastoreReady=False`, `DatastoreClassAmbiguous` | before the `Etcd` exists, without `datastoreClassName`: more than one class is annotated `lodia.io/is-default-class: "true"`; the message names them. Remove the annotation from all but one |
| `DatastoreReady=False`, `VolumesExist` | claims `<cp>-etcd-<cp>-etcd-<n>` of a previous `ControlPlane` of that name, without this one's `lodia.io/control-plane-uid` label, or an `Etcd` `<cp>-etcd` that another `ControlPlane` or nobody controls; the message names them. To start empty, delete them (an `Etcd` with its claims); to keep the data, keep them, and this `ControlPlane` waits. A new `ControlPlane` takes the old cluster's data only from a `Backup` of it, through `restoreFrom`, and waits here too until the claims are deleted |
| `DatastoreReady`, `ObjectsControlledElsewhere`, True while the etcd has quorum, False while there is no `Etcd` | a NetworkPolicy `<cp>-etcd`, `<cp>-etcd-compaction` or `<cp>-etcd-copy` that another owner keeps, named in the message: a previous `ControlPlane`'s goes with the garbage collector; anyone else's needs deleting, or its controller reference removing, and Lodia then applies its own |
| `DatastoreReady`, `Refused`, naming an object of the `Etcd` and the field managers that hold it, True while the etcd has quorum | a class or `ControlPlane` edit empties an object of the `Etcd`, such as `spec.sharedConfig`, `spec.schedulingConstraints`, `spec.etcd.resources`, `spec.backup.resources`, empty only where `defaults.resources` is emptied too, or one inside them, or `spec.backup.store` when the class drops `backup`, while another field manager holds it as an empty object, and the API server of Kubernetes 1.35, 1.36.3 and later, or 1.37 leaves it null, which the `Etcd`'s schema refuses ([structured-merge-diff#305](https://github.com/kubernetes-sigs/structured-merge-diff/issues/305)). Kubernetes 1.36.0 to 1.36.2, which pin structured-merge-diff v6.3.2 ([go.mod](https://github.com/kubernetes/kubernetes/blob/v1.36.2/go.mod#L122)), keep it empty ([remove.go](https://github.com/kubernetes-sigs/structured-merge-diff/blob/v6.3.2/typed/remove.go#L181-L186)), which the schema refuses only for `spec.backup.store`, without the `prefix` it requires ([druid.gardener.cloud_etcds.yaml](https://github.com/gardener/etcd-druid/blob/v0.39.2/api/core/v1alpha1/crds/druid.gardener.cloud_etcds.yaml#L518-L519)); the same releases apply. A manager that holds it by apply, such as a person's `kubectl apply --server-side`, releases it with an apply of its own without the field ([server-side apply](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/using-api/server-side-apply.md?plain=1#L75-L78)). One that holds it by update, such as `kubectl edit` or `kubectl patch`, keeps it through any apply of its own, since the API server keeps a manager's fields apart per operation ([managedfields.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apimachinery/pkg/util/managedfields/internal/managedfields.go#L134-L153)): remove the field from the `Etcd` with the JSON patch the message gives, which takes it from every manager ([update.go](https://github.com/kubernetes-sigs/structured-merge-diff/blob/v6.4.2/merge/update.go#L136-L151)), `kubectl patch etcd <cp>-etcd --type=json -p '[{"op":"remove","path":"/spec/sharedConfig"}]'`. Lodia's next pass applies the class |
| `DatastoreReady`, `Refused`, True while the etcd has quorum, False while there is no `Etcd` | the API server refuses the `Etcd` or one of the NetworkPolicies `<cp>-etcd`, `<cp>-etcd-compaction` and `<cp>-etcd-copy` Lodia renders, and `Progressing` is `Failed` meanwhile; the refusal is in Lodia's log (`controller="datastore"`). An admission policy on `Etcd`s: let it admit Lodia's. An etcd-druid whose CRD moved: the version Lodia pins. A `DatastoreClass` stored before a rule one of its values breaks: validation ratcheting keeps an unchanged field on update ([ratcheting](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#validation-ratcheting)), so a value the `Etcd` API refuses shows here, while one only the backup sidecar refuses (a day of week 7, a descending range, a zero quota) is accepted and fails the member at its next roll. After an upgrade of Lodia, check each class by creating a copy under another name with `--dry-run=server`: a create is validated whole, ratcheting being for updates, and a dry run goes through validation and admission without being stored ([dry run](https://kubernetes.io/docs/reference/using-api/api-concepts/#dry-run)); fix what it refuses |
| `DatastoreReady=Unknown`, `Reconciling`, or a `DatastoreReady` whose `observedGeneration` lags the `ControlPlane`'s generation | the Datastore controller's passes end in an error of the API server; the error is in Lodia's log (`controller="datastore"`), never in the condition |
| `DatastoreReady`'s message notes `DatastoreClass <c> generation <g> waits for status.target.datastoreClass` | an edit of the class, or a class deleted and created again under its name, which `<g>` then names by its UID, waits for Lifecycle's grant in the tenant's maintenance window, which `Progressing` names; nothing is broken |
| `DatastoreReady=True`, `SecretNotFound`, `ObjectsControlledElsewhere` or `Refused`, and its message notes `DatastoreClass <c> is held:` | the class's credentials copy cannot be made, and the `Etcd` keeps the class fields it has while it still takes new certificate generations: restore the class's Secret the message names (`SecretNotFound`); or wait while the garbage collector removes a predecessor's `<cp>-etcd-backup`, which another owner controls, and delete it if its owner is something else (`ObjectsControlledElsewhere`); or read Lodia's log when the API server refuses the copy (`Refused`). Meanwhile `Progressing` is `Failed`, Lifecycle grants no change in the tenant's window, and one in its slot is `MaintenanceFailed`. A class edit made meanwhile applies once the copy can be made and Lifecycle grants it |
| `DatastoreReady`'s message notes `DatastoreClass <c>'s quota <q> is capped at` | the class's quota needs more than half the `Etcd`'s volume, which never grows, so the `Etcd`'s quota is half its volume ([dedicated-etcd-by-default](decisions/dedicated-etcd-by-default.md)) and the rest of the class edit applies. Nothing is broken: keep it, or lower the class's `quotaBackendBytes` to at most half the volume the message names |
| `DatastoreReady`'s message notes `highAvailability waits for Etcd <cp>-etcd to settle` | added `highAvailability` waits while a member of the `Etcd` is not available or runs an older spec, or etcd-druid has not completed a scale ([what the class becomes](README.md#a-tenant-namespace)): the StatefulSet's pods and events name the member |
| `DatastoreReady`'s message notes `removing highAvailability waits for etcd-druid to list member <cp>-etcd-0` | etcd-druid does not list the member it keeps as ready ([what the class becomes](README.md#a-tenant-namespace)): look at the pod `<cp>-etcd-0` and its lease of that name; adding `highAvailability` back cancels the removal at once, since the `Etcd` still has its members |
| With `highAvailability`, a replica of a component or an etcd member stays `Pending`, and its rollout never completes | too few nodes the pods may use: each component needs as many as it has replicas, the API server `apiServer.replicas`, and the etcd three, with `Zone` in as many zones, at most three ([how they spread](README.md#a-tenant-namespace)); the pod's `FailedScheduling` event reads `didn't match pod topology spread constraints` ([plugin.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/scheduler/framework/plugins/podtopologyspread/plugin.go#L41)). A `Pending` etcd member also halts the etcd's roll: the members it has not reached keep the old certificate generation ([stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/statefulset/stateful_set_control.go#L863-L873)). Add nodes |
| `DatastoreReady=False`, `Provisioning`, `Secrets Etcd <cp>-etcd mounts do not exist` | someone removed etcd-druid's finalizer from Secrets the `Etcd` names and deleted them; the members run on what they mounted until they restart: the [runbook](#a-secret-the-etcd-mounts-is-gone) |
| `DatastoreReady=False`, `Provisioning` for long | the message says what is awaited: a complete generation of the etcd certificates that this `ControlPlane` controls (PKI; one another `ControlPlane` controls never counts), the class's credentials copy, or etcd-druid's report; then the `Etcd`'s status — its `lastErrors`, which `DatastoreReady` does not read, are the only place a persistent failure of etcd-druid's other objects (the client Service, the ConfigMap, the leases) shows at a generation it has observed — its conditions, etcd-druid's log, and the tenant's `EtcdOpsTask`s, where a blocked operation shows ([etcd spike](etcd-spike-2026-10.md), finding 4) |
| An etcd member that does not come back after a roll: `status.datastore.readyReplicas` short of `desiredReplicas`, `DatastoreReady=False` with one member, the StatefulSet's pod missing | the StatefulSet's events (`kubectl describe statefulset <cp>-etcd`): `FailedCreate` means pod admission refused the new pod after the old one was deleted, for a `priorityClassName` that names no PriorityClass (or one deleted since) or a LimitRange or ResourceQuota in the namespace, which no schema can check ([what it must not refuse](#what-a-tenant-namespace-must-not-refuse)); with one member it is an outage until fixed, and every certificate generation rolls the member |
| `DatastoreReady=False`, `QuorumLost` | no member ready: one member while it restarts, as every certificate generation and class edit rolls it, or two of three down, which leaves the third without quorum; the [lost quorum](#lost-etcd-quorum) runbook when it lasts |
| `DatastoreReady=True`, `MemberRestored` | a member of the tenant's etcd was restored from the store's snapshots or started empty, `status.memberRestore` says which and when: the writes after the last delta snapshot are lost, or every write, and Lodia rolls the API server, then the controller manager and the scheduler; it reads `Ready` once the three `status.components.*.memberRestoreDetectionTime` reach `detectionTime` ([`LodiaEtcdMemberRestored`](#lodiaetcdmemberrestored), step 4 of [Lost etcd quorum](#lost-etcd-quorum)) |
| API calls fail with `etcdserver: mvcc: database space exceeded` | the [space quota](#etcd-space-quota) runbook; [`LodiaEtcdAlarm`](#lodiaetcdalarm) on `NOSPACE`, and before it [`LodiaEtcdSpaceNearQuota`](#lodiaetcdspacenearquota) on the metric `lodia_controlplane_datastore_db_size_bytes` against `lodia_controlplane_datastore_quota_bytes` ([metrics-are-part-of-the-api](decisions/metrics-are-part-of-the-api.md)) |
| `Progressing=True`, `RollingOut` for long, or `APIServerReady=True`, `ProgressDeadlineExceeded` | the events of the Deployment the message names, or of the etcd's StatefulSet, and the `Etcd`'s `status.lastErrors` when its updated members are not reported; a new replica failing `/readyz` (often a flag in `extraArgs` that the new minor removed); the old replicas keep serving meanwhile |
| a `Backup` `Snapshotting` for long | its message: an etcd that refuses the seal at its quota ([runbook](#etcd-space-quota)), or the full snapshot Lease `<cp>-etcd-full-snap` short of the seal; then the `EtcdOpsTask` `backup-<Backup UID>`, which etcd-druid rejects while another task of the `Etcd` runs ([reconcile_task.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdopstask/reconcile_task.go#L101-L117)), such as its own snapshot before a roll ([statefulset.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/statefulset/statefulset.go#L273-L300)), and the source's `BackupReady` |
| `BackupReady=False`, `StoreUnsupported`, or a `Backup` `WaitingForDatastore` on a store its status cannot hold | someone edited the `Etcd`'s `spec.backup.store` by hand to what Lodia's status cannot hold, the message saying what; undo the edit (`kubectl edit etcd <cp>-etcd`). Lodia's apply sets back only the store fields the class renders, and keeps the `Etcd`'s store while the operator revision or the class's edit waits for Lifecycle's grant, or the class is held or gone |
| a `Backup` `Failed` or `SealLost` | final: the message says why; the `EtcdCopyBackupsTask` `backup-<Backup UID>` of a failed copy stays for its `status.lastError`; create another `Backup` |
| a `Backup` being deleted for long | `CopyDeleted`'s reason and message ([the reasons](api/controlplane.md#backup)): `Deleting` while a `ControlPlane` registered on it, or restored from it, still needs it, while its copy task or a pod of it may still write into the copy, or while the store deletes call by call; `Refused`, the refusal's code in the message; `DatastoreClassNotFound` or `SecretNotFound` for the class `status.snapshots.datastoreClassName` names and its credentials; `StoreMoved` while that class, or the keys of its Secret that name a store, no longer name the store the copy is in. Set the class, its Secret or the store right, and the next pass, at most a minute later, goes on; or set `lodia.io/keep-snapshots: "true"` on the `Backup` to keep the copy, and it goes once no restore needs it |
| `DatastoreReady=False`, `WaitingForBackup` or `BackupNotFound`; `CertificatesReady=False`, `WaitingForBackup` | the `Backup` `restoreFrom.backupRef` names is not sealed yet or does not exist, `CertificatesReady`'s message quoting its `Ready` or saying `no Backup <name>`; the restore starts once it is sealed, `Ready`, `Completed`. Until then PKI writes no Secret, `CAValidityAcceptable` reads `Unknown`, `WaitingForBackup`, and `DatastoreReady` reads `WaitingForCertificates`, its own reasons for the `Backup` showing once PKI has the `Backup`'s keys. A sealed `Backup` being deleted still restores for every `ControlPlane` that existed when its deletion began, which the backup reconciler registers in `lodia.io/restores` before it marks the copy as going: its finalizer keeps it, its keys and its copy until every such restore is complete; one created after the mark reads `RestoreFailed`, and one deleted before it is `Completed` goes once its partial copy is deleted. A restore without the keys holds it only while they exist ([Backup](api/controlplane.md#backup)): one created after a foreground deletion let them go reads `CertificatesReady` `WaitingForBackup`, `no Backup <name>`, when the `Backup` is gone; [delete](#delete-a-cluster) that `ControlPlane` and restore another `Backup`. Never delete a `Backup` a restore names with `--cascade=orphan`: its keys `<backup>.encryption-config` lose their controller reference ([garbagecollector.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/controller/garbagecollector/garbagecollector.go#L683-L719)), which PKI requires, and `CertificatesReady`'s message names them until a person puts that reference back; the `Backup` waits for that restore meanwhile. A `CertificatesReady` message with two UIDs says that someone removed `lodia.io/restore-source` from the `Backup` and created another of its name. Before the restore completes, no API server starts, and it waits while the `Backup` of that name exists, until `status.restore` names the `Backup` restored; PKI checks the `Backup`'s UID and not its keys: the wait ends if that is the one whose keys the encryption configuration holds, and otherwise it stays, even where those keys would read the restored Secrets. Once the message says that the restore was of another UID, or that the `Backup` it was of is gone with its keys, [delete](#delete-a-cluster) the `ControlPlane` and restore another `Backup`. Without a configuration, the messages of a `Backup` of that name with another UID and of the `Backup` gone show only while no etcd generation of the `ControlPlane` exists either: beside one, a restored `ControlPlane` that has lost its configuration reads `SecretUnreadable`, whose message gives the way back: [the runbook](#a-ca-key-or-a-tenants-key-is-lost). While `status.restore` is unset, PKI cannot tell which `Backup` the restore will name: `DatastoreReady` reports the restore, and its row here says what mends it |
| `CertificatesReady=False`, `SecretsExist` | a restored `ControlPlane` adopts no Secret under PKI's names: the message names those that exist. Found before it has an etcd generation, they are a source's or a predecessor's: delete them. A Secret of this `ControlPlane`'s own put back without its controller, which the message names beside the generation: write it again by [the runbook's command](#a-ca-key-or-a-tenants-key-is-lost). Back from a restore of the management cluster that lost UIDs, its generations came back without owners as well: deleting them gives it new CAs and cuts its nodes off, so restore the management cluster from a backup that keeps UIDs instead |
| `DatastoreReady=False`, `Restoring` for long | the message names the step: the copy, the `EtcdCopyBackupsTask` `restore-<ControlPlane UID>` and its `status.lastError`, made again a minute after it fails; an etcd that refuses the cleanup at its quota ([runbook](#etcd-space-quota)); the full snapshot after the cleanup, the `EtcdOpsTask` `restore-<ControlPlane UID>` and the Lease `<cp>-etcd-full-snap`; or an etcd that does not answer yet. No API server starts meanwhile |
| `CertificatesReady=False`, `RestoreFailed`; `DatastoreReady=False`, `RestoreFailed` | the message says which ([reason](api/controlplane.md#conditions-and-their-reasons)): the `Backup` will never complete, its `Ready` reason being final, which another `Backup` mends, or the `Backup` is `ObjectsControlledElsewhere` until a person deletes the Secret it names, or `<backup>.encryption-config` cannot be read, all of which PKI reports in `CertificatesReady` before the restore's first etcd generation, and `DatastoreReady` only for a successor of the same name or a seal lost after PKI took the keys; the class no longer names the store the `Backup` was sealed in, which pointing the class back at that store mends; the `Backup`'s copy is marked as going and this `ControlPlane` was created after its deletion began, which another `Backup` mends; or, for good, the restored etcd lacks the `Backup`'s seal key, or the cleanup would delete 10240 keys or more. Nothing is cleaned up and no API server starts; [delete](#delete-a-cluster) the `ControlPlane` and restore another `Backup` |
| `DatastoreReady=False`, `BackupIncompatible` | the `Backup`'s Kubernetes minor or network (`status.kubernetesVersion`, `status.networking`) differs from the `ControlPlane`'s, or the class's etcd quota is below the one the `Backup` was sealed with (`status.seal.quotaBackendBytes`), the message naming which; create the `ControlPlane` again with the `Backup`'s version and network, or on a class with at least that quota |
| `DatastoreReady=False`, `CAPredatesControlPlane` | the etcd is empty while the cluster CA PKI adopted is older than the `ControlPlane`: Secrets came back, the data did not. Restore the management cluster from a backup that keeps UIDs, or, for a new identity, write [a CA of your own](#a-ca-key-or-a-tenants-key-is-lost) into `<cp>-cakey-cluster` in place by the runbook's command, which PKI then writes into `<cp>-ca-bundle` and issues again what it signs; delete nothing: a deleted bundle reads `WaitingForCertificates`, and the generations PKI adopted hold its CAs |
| `DatastoreReady=False`, `WaitingForCertificates`, `<cp>-ca-bundle does not exist or holds no ca.crt` | the first `Etcd` of a `ControlPlane` without `restoreFrom` waits for the cluster CA's bundle, which PKI writes before every etcd generation, so it was lost: `CertificatesReady` says what PKI needs |
| `ControllersLeading=False`, `AwaitingRelease` or `SourceExists` | a restored `ControlPlane` waits for `spec.restoreFrom.release: Released`, the message listing what will act outside the cluster then, or for its source `ControlPlane` to be deleted |
| `APIServerReady=False`, `Unavailable` | a component without a ready replica, named in the message: its pods' events and logs |
| `APIServerReady=True`, `AuthenticationInvalid`, or `Unavailable` ending with `the authentication configuration of spec.apiServer.authentication is not written:` | `apiServer.authentication.jwt` renders a file that does not fit the 1 MiB a ConfigMap holds, which the message says with its size, or that fails the validation of kube-apiserver of the minor the operator links, 1.37 today, which the message names with the first errors: an expression that does not compile, `duration()` of an int among them, which 1.35 and 1.36 accept, a `certificateAuthority` that does not parse, the ServiceAccount issuer as an issuer, `claims.email` without `claims.email_verified`. The message ends with what the API server serves. With `the API server serves its last valid configuration`, the file it reads is this `ControlPlane`'s, lists JWT authenticators and passes for every ServiceAccount issuer a replica may accept, those of `status.serviceAccount.issuers` and of the API server's template, and their tokens still log in; during a hold it can fail for the issuers the grant renders, after a change of `discovery.url` onto an issuer's URL, and the grant then writes it without them. With `the API server serves no JWT authenticator`, the file has none, or Workloads wrote it without them, during a hold only at the grant, as after a change of the ServiceAccount issuer onto an issuer's URL, a predecessor's file left behind or a hand edit of the ConfigMap; tokens of the issuers then stop logging in until the field is fixed. `Ready` is True with that reason meanwhile, at the generation before the edit, and `Progressing` `Failed`, so Lifecycle grants nothing, a patch update, a class edit or a new release, until the field is fixed. A new release that holds the tenant validates the field on every held pass, and once the issuer that made it refused moves back the refusal ends and the release comes in the maintenance window and a slot of the fleet. Under `Unavailable` the refusal is no reason a held pass or a wait reads, so they count what runs, and the first pass past them that validates the field names it again. A status write lost when the operator is stopped between a pass's writes and its status apply leaves the condition that pass would have replaced until a pass that is not held gets past its waits to the render, which can be the grant: `Ready` True at the older generation while that pass wrote the file without JWT authenticators. Every other change of the generation is applied; fix the field, and the next pass writes it |
| `APIServerReady=True`, `DiscoveryUnsupported` | the API server keeps signing with an issuer the spec does not ask for, or the documents of the tenant's public issuer are not served, which the message names: `serviceAccount.discovery: Public` while the operator has no `discovery.url`, which [setting it](#workload-identity) mends at the tenant's grant; a signing issuer under an earlier URL, which the tenant's two rollouts end at its grant; the documents' write policy or its binding missing, not denying, narrowed or younger than 10 seconds, which installing the chart again mends, Workloads writing the documents 10 seconds after both; their ConfigMap being deleted with another writer's finalizer, which Workloads removes, writing the ConfigMap again once it is gone; a `<cp>-sa-keys` that does not load, which `CertificatesReady` names; documents Workloads' own checks refuse, an RSA key over 4,096 bits among them; or a write the API server refuses, a quota or a policy in the discovery namespace, or whose namespace is missing or being deleted, which the pass tries again with backoff once the cause is gone. It holds nothing: the tenant stays `Ready` and takes its grants, and a change it kept back starts on the first granted pass after it ends, outside the window and the fleet's slots |
| `APIServerReady=True`, `TooManyIssuers` | a change of ServiceAccount issuer needs an eleventh entry of `status.serviceAccount.issuers`: the API server keeps signing with the issuer it has until the first entry that stopped signing may leave, 366 days after its stamp, which the message names, and the change then rolls; it holds nothing |
| `APIServerReady` naming `the ServiceAccount issuer … keeps out the JWT authenticators of spec.apiServer.authentication with that issuer until no replica of the API server accepts it` | the issuer of a JWT authenticator was a ServiceAccount issuer of the tenant, which kube-apiserver refuses ([validation.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/apis/apiserver/validation/validation.go#L151-L156)), and it stays accepted until it leaves `status.serviceAccount.issuers`, 366 days after it stopped signing; Workloads keeps the stored file while it loads, or writes the spec's without that authenticator, with no refusal, and writes it whole once the issuer leaves, by a reload ([service-account-issuer](decisions/service-account-issuer.md)) |
| `LoadBalancerReady=False`, `WaitingForLoadBalancer` | the Service the message names, `<cp>-kube-apiserver` or `<cp>-konnectivity`, reports no address: its events, from the load balancer's controller, say why, and an address its annotation names that the provider cannot give it is one cause, a second Service on a shared address without the provider's sharing annotation another ([recipes](#an-address-known-in-advance)); while the endpoint is published the tenant is built meanwhile, and a load balancer whose part the spec does not name, the API server's without `endpoint.loadBalancer.host` or konnectivity's without `endpoint.loadBalancer.konnectivity.host`, holds the endpoint back until it has an address, `APIServerReady` reading `WaitingForEndpoint` |
| `LoadBalancerReady=False`, `AddressMismatch` | `host`, or `konnectivity.host`, is an IP address that its load balancer does not report: [the repair](#when-the-load-balancer-does-not-take-the-address) |
| `status.endpoint` moved: a load balancer made again with another address, without `endpoint.loadBalancer.host`, or konnectivity's without `endpoint.loadBalancer.konnectivity.host`, or the management node of a `nodePort` endpoint gone, or konnectivity's node port drawn anew when its Service is made again | Lodia renders the new address at once, on a tenant a new release holds too, whose release Lifecycle grants for it outside the window while `status.components.apiServer.endpoint` or `status.addons.endpoint` still names the old one, once no refusal stands and the renderer of that report waits for none of its inputs: while Workloads waits for `CertificatesReady`, `DatastoreReady` or `status.datastore.etcdServers`, or Tenant for `AccessReady`, a Secret it reads (`AddonsApplied` `WaitingForAccess`) or the etcd's quorum, the release waits for its window and is granted for the move once the wait ends; while a refusal stands, `Progressing` `Failed` names it, the API server's template keeps the old address in `nodePort` mode, and the release is granted for the move once the refusal ends, under `RefusedBeforeHold` in the window, or at once on a new `lodia.io/maintain-requested-at`; kube-proxy rolls onto the new address with its ConfigMap, but kubelets already joined keep dialling the address they joined with, which no roll of Lodia's changes, held or not: point each at the new address, the server of its `/etc/kubernetes/kubelet.conf`, and restart it, or join the node again. A node joined meanwhile reads the address from `cluster-info`, which the roll rewrites. A konnectivity-only move reissues `<cp>-konnectivity-server`, which rolls the API server, and renders the agents again, which cannot reach the new address until then: the tunnel, with logs, exec and every webhook, is down meanwhile. A tenant that must outlive its load balancers names `host` and `konnectivity.host` |
| `LoadBalancerReady=True`, `Unverified` | nothing is broken: `host`, or `konnectivity.host`, is an IP address and its load balancer reports only host names, so the two cannot be compared |
| `ControllersLeading=False`, `ControllerManagerNotLeading` or `SchedulerNotLeading` | the component's pods and logs; its leader Lease inside the tenant, `kube-system/kube-controller-manager` or `kube-system/kube-scheduler`, names the last holder |
| `CAValidityAcceptable=False`, `CAExpiring` | a CA expires within a year; the message names it and when; for the client CA a [rotation](#forced-ca-rotation) mends it, which the message offers while none is under way and no `CredentialRotation` drives one, and names while one is, and `CAValidityAcceptable` turns True with its promotion; the other CAs' rotations are not built ([roadmap](roadmap.md)), and their messages offer none |
| `CertificatesReady=False`, `CAExpired` | a CA is past its `NotAfter`, and every certificate it signed with it; nothing is issued under it; for the client CA a [rotation](#forced-ca-rotation) replaces it once `<cp>-client-ca` is stored, which the message offers while none is under way and no `CredentialRotation` drives one, and names while one is, every node joining again ([the bundle](#a-ca-key-or-a-tenants-key-is-lost) first where it is gone); the other CAs' rotations are not built ([roadmap](roadmap.md)) |
| `CertificatesReady=False`, `CAMissing` | a CA's key Secret `<cp>-cakey-<ca>` is unreadable, or missing while its bundle exists, or a CA's key Secret and bundle are both gone while an etcd generation of the `ControlPlane` exists, `<cp>-kubelet-signer` without a usable signer and `<cp>-client-ca`, gone or holding no certificate, among them; the message names each, what trusts it, the generation, the keys `SecretUnreadable` would name and the way back: [the runbook](#a-ca-key-or-a-tenants-key-is-lost); for the client CA's key a [rotation](#forced-ca-rotation) mends it too once `<cp>-client-ca` is stored, never for the kubelet signer alone, which the message offers while none is under way and no `CredentialRotation` drives one, and names while one is; past that rotation's promotion the message names instead the copy of `<cp>-cakey-client` taken at the stage the rotation reads, `Prepared` while `<cp>-cakey-client` holds `replaced.crt`, and `Completing` once it does not while the object that drives the rotation has no final condition, since a new object would be refused beside it ([keep a copy](#keep-a-copy-of-the-ca-keys)); PKI never replaces it on its own |
| `CertificatesReady=False`, `SecretsControlledElsewhere` | the message names each Secret under PKI's names that another owner keeps, and the owner; PKI writes no Secret until they are gone. A previous `ControlPlane` of the same name: the garbage collector deletes its Secrets, except those an `Etcd` still references, on which etcd-druid holds its finalizer ([runbook](#a-secret-the-etcd-mounts-is-gone)). Any other owner: release the Secret or delete it; PKI's names are its own |
| `CertificatesReady=False`, `SecretUnreadable` | `<cp>-encryption-config` or `<cp>-sa-keys` is missing or cannot be read; PKI never replaces it, nor makes a missing one again beside an etcd generation ([A tenant namespace](README.md#a-tenant-namespace)): [the runbook](#a-ca-key-or-a-tenants-key-is-lost) |
| `CertificatesReady=False`, `Issuing` | a Secret PKI has to change could not be written; the message names it and Lodia's log (`controller="pki"`) has the error; PKI retries with backoff |
| `AccessReady`, `Refused` | the tenant refuses the ClusterRoleBindings the message names, of Lodia, the admin group or the kubelet client: an admission policy in the tenant, or the admission webhook the message names, which denies it or, failing closed, cannot be called; Lodia's log (`controller="pki"`) has the answer, and the other bindings are applied past them. True while `lodia:operator` still reads every binding refused, so Health, and Tenant at the generation it describes, go on; False when one is missing or `lodia:operator`'s own access is gone. Also when it refuses PKI's write of `client-ca-file` into `kube-system/extension-apiserver-authentication`, which the message names after the bindings, made once the API server has rolled after a certificate left `<cp>-client-ca` unexpired or self-issued, but a request CA past its day outside the end of a rotation of the request CA: True while the bindings hold, at the generation they were applied at, so Health and Tenant go on; the tenant's extension API servers keep trusting that certificate until the write goes through, PKI tries it on every pass and keeps the refusal, its message with it, while the check a later reduction or member restore owes waits, for the reduction's roll and five minutes past its stamp or for the restore's roll, as it keeps a True refusal of the bindings that ends while a check waits, until the check is made, and Lifecycle grants nothing meanwhile; an `AccessReady` False in between, a binding refused and missing or `APIServerReady` not True, leaves nothing to keep, so it reads `Bound` and Lifecycle may grant until the check is tried again |
| `AccessReady=False`, `Binding` | the tenant has not confirmed the bindings since its API server became ready; Lodia's log has the error. PKI recreates a missing binding with a ten-minute `system:masters` certificate on its next pass |
| `ControllerManagerHeld=True`, `NodesSilent`; in the tenant, the Lease `kube-system/kube-controller-manager` held by `lodia` | most nodes cannot reach the API, so Health holds the controller manager; the [nodes cut off](#nodes-cut-off-from-the-control-plane) runbook |
| `ControllerManagerHeld=False`, `HoldBlocked` | nodes are silent but another component holds the controller manager's lease, named in the message, for example a platform's own watchdog; run one of the two, not both; or the API server refused the write that would take it, which the message names, with the tenant's admission webhook that denied it or, failing closed, could not be called |
| `ControllerManagerHeld=False`, `TooManyNodes` | the tenant has more Nodes, or more Leases of `kube-node-lease`, than `health.maxNodes`, or a list of them went on past the pages that many fill and one more, or held a page of more items than its limit, or a Node of more than 64 conditions, or a string of a field longer than its bound ([capacity](#capacity)), a `continue` token of more than 4,096 bytes among them, or a response listing them was over 8 MiB, which the message names; Lodia counts none of its nodes, holds no controller manager there and ends a hold at once, and `status.nodes.truncated` is true when it is the Nodes that stopped. A tenant's administrator creates both kinds of object freely: have the surplus deleted, or raise `health.maxNodes` ([settings](README.md#installation)) |
| `Reachable=False`, `ExternalProbeFailed`, nodes fine | the paths the message names, `api:` and `konnectivity:` in every mode and `tunnel:` in `gateway` mode too. In `gateway` mode `api:` is the public endpoint, its Gateway listener, route status and certificate SANs; `tunnel:` the route `<cp>-tunnel`, the sidecar's `<cp>-tunnel-serving` and the tunnel's client certificate; `konnectivity:` the route `<cp>-konnectivity` and `<cp>-konnectivity-server`'s SANs. In `loadBalancer` mode `api:` is the endpoint's URL, and the causes are whether its name resolves yet ([a name](#a-name)), `LoadBalancerReady`, and the source ranges, which must hold the management cluster ([who may connect](#who-may-connect)); `konnectivity:` is port 8132 of konnectivity's load balancer, behind the same source ranges, `LoadBalancerReady` for its Service, and `<cp>-konnectivity-server`'s SANs. In `nodePort` mode `konnectivity:` is the node port of `<cp>-konnectivity` on the management node the endpoint names |
| A management node lost, its kubelet gone, under an API server pod | the pod stays in `<cp>-konnectivity`, `Terminating`, until its object is deleted, since that Service publishes every pod with an address ([utils.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/endpointslice/utils.go#L38-L57)), and nothing answers there: one agent dial in N waits for gRPC's connect deadline, 20 seconds ([client.go](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.0/pkg/agent/client.go#L193-L209)), or Envoy's upstream connect timeout of 10 seconds in `gateway` mode ([cluster.go](https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/xds/translator/cluster.go#L62)), before the agent backs off, so every rollout's waits run longer, and Health's konnectivity probe, which dials again when nothing has come from the server within a third of its timeout, fails only on a pass whose three dials all land there, about once an hour for a lone replica and its replacement at the default `health.failureThreshold`. Delete the lost Node, or taint it `node.kubernetes.io/out-of-service`, so that PodGC deletes its pods ([gc_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/podgc/gc_controller.go#L148-L190), [L228-L260](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/podgc/gc_controller.go#L228-L260)) |
| `Reachable=False`, `InternalProbeFailed` | the API server does not answer `/readyz` on its in-namespace Service `<cp>-kube-apiserver`, or the operator cannot reach it; `APIServerReady`, the Deployment `<cp>-kube-apiserver` and the Service's endpoints say which |
| Many tenants turn `Reachable=False` slowly behind one Gateway | a Gateway that does not answer costs a Health worker the 5-second timeout for each tenant, per pass, so a round over `N` tenants takes `N`/20 seconds on the 100 workers of `controllers.health.concurrentSyncs` and the third failed probe comes that much later; tenants on other Gateways wait behind them, as they did behind a hung public probe |
| `Reachable=False`, `WaitingForCertificates`, naming `<cp>-tunnel-client` | PKI has not issued it yet, or another owner keeps it ([the name](README.md#a-tenant-namespace)); Tenant delivering it to nodes is a separate path |
| `AddonsApplied`, `Refused`, True while the tenant holds every object refused, False for one it lacks | the tenant refuses the objects the message names, and Tenant applies the others past them, pruning nothing until the refusal is gone: an admission policy in the tenant, the admission webhook the message names, which denies it or, failing closed, cannot be called (its configuration and its Service in the tenant), or `lodia:operator` without access there (`AccessReady`), which the inventory `kube-system/lodia-inventory` shows first; Lodia's log (`controller="tenant"`) has the answer |
| `AddonsApplied`, `ObjectsControlledElsewhere`, True over an inventory applied before | the message names an object that exists and is not Lodia's, another owner's under a name Lodia renders, such as one's own CoreDNS, and its field managers: delete it, and Lodia applies its own within the apply period unless the tool a field manager names applies it again, or disable the addon |
| `AddonsApplied=False`, `Applying` | the message names it: an inventory `kube-system/lodia-inventory` that cannot be read (delete it, and every object is applied again), or a tenant that does not answer, while a refused object or another owner's keeps its own reason; Lodia's log (`controller="tenant"`) has the answer |
| `AddonsAvailable=False`, `RolloutPending` | the DaemonSet or Deployment inside the tenant; a node that cannot pull images; a CNI missing (pods of CoreDNS stay Pending until a CNI is installed); an `apiserver-proxy` pod not ready, whose `Unhealthy` events (`kubectl -n kube-system describe pod -l k8s-app=apiserver-proxy` in the tenant) name the check's cause: the node's DNS for the tunnel's host or the load balancer's, `kube-system/apiserver-proxy-client` in `gateway` mode, `kube-system/kube-root-ca.crt`, or the proxy at its cap of connections; the proxy serves meanwhile, and a rollout keeps the old pod on that node; on a node at its pod limit the surge pod of `konnectivity-agent` or `apiserver-proxy`, each `system-node-critical`, preempts a pod of lower priority there ([preemption](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/#preemption)), or, with none it may preempt, stays `Pending` and holds the DaemonSet's rollout on that node while the old pod serves ([update.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/daemon/update.go#L133-L144)): free room for one pod on that node, or raise its kubelet's `maxPods` |
| `kubectl logs` / `exec` hang, everything else works | the konnectivity path: agents connected to every server (`konnectivity_network_proxy_server_ready_backend_connections`), the agent's DaemonSet, outbound 443 for the konnectivity hostname |
| `Progressing=False`, `WaitingForWindow` for long | expected outside the window; `status.target.scheduleTime` says when it opens, and `lodia.io/maintain-requested-at` rolls the change now |
| `Progressing=False`, `FleetLimit` | other tenants hold the slots, `status.maintenance.slotAcquireTime` present whatever their `Progressing` reads: they roll a change Lodia started, or failed one and keep their slots ([`LodiaMaintenanceHalted`](#lodiamaintenancehalted)); the operator's `fleet.maxConcurrentRollouts`; `status.target.scheduleTime` orders the queue |
| `Progressing=False`, `Failed` or `MaintenanceFailed` | `status.kubernetes.upgrade.step` and `Progressing`'s message; the [stuck upgrade](#stuck-upgrade) runbook. Without an upgrade, the refusal `Progressing` names, which `Ready` carries as its reason while the tenant serves: its row here. On a tenant a new release holds, a refusal is what the held renderer sees now: while one stands, or its condition is not True, it tries the grant's writes by dry run on every pass, Workloads' waits for `CertificatesReady` and `DatastoreReady` included, which render past them and write nothing, `the grant's write of <object> would be refused` naming each the API server refuses, after a False state's own message too, which holds every grant until its cause is gone, and ends on the next held pass after that; a tenant whose conditions are True under their own reasons tries nothing, so a refusal the release brings shows first in its slot, where the fleet limit stops it; a held wait that cannot render, on `status.datastore.etcdServers`, a Secret's hash or a Ready node at a `nodePort` endpoint, keeps `APIServerReady` as it is while it is not True, and one on a target the running operator's table does not hold counts what runs; over Workloads' wait for the grant a refusal is False under its own reason, `Refused` or `AuthenticationInvalid`, which holds the grant as any refusal does. The Datastore controller's request that etcd-druid reconcile the `Etcd` is not tried: its refusal shows only on a pass that sends one; `RefusedBeforeHold` is a write no dry run can try, `the grant's write of <object> cannot be tried`, with the management API server's answer naming the admission webhook that does not support dry run, whose `sideEffects` only a configuration stored before `admissionregistration.k8s.io/v1` can hold: the release's grant, in the window and a slot, tries it, ending it or failing the change in its slot. Setting the webhook's `sideEffects` to `None` or `NoneOnDryRun`, if it has none, lets the held pass try it |
| `Progressing=False`, `WaitingForNodes` | a kubelet more than three minors older than the next minor, `status.nodes.oldestKubeletVersion`: upgrade the nodes first; or `status.nodes` is absent, Health not having listed the nodes yet: the tenant's API must answer it; or `status.nodes.truncated`, the message saying the nodes could not all be counted: the tenant's Nodes are beyond `health.maxNodes`, a page, a Node's conditions, a field's bound or a response of 8 MiB, as `ControllerManagerHeld` `TooManyNodes` says |
| `Progressing=False`, `TimeZoneUnsupported` | `spec.maintenance.timeWindow.timeZone` is not in the operator's zone database; an IANA name such as `Europe/Berlin` |
| `Progressing=True`, `LatestGenerationNotObserved` for more than a few seconds | the first condition the message names has not taken the change up: its reason, which describes the generation it names, when it is False; otherwise what its controller waits on ([independent-controllers](decisions/independent-controllers.md)), which `Ready` names when that is not True; its controller's log (`controller="<name>"`) only when that is True at the new generation |
| Nothing changes after editing `spec` | `metadata.generation` against `status.observedGeneration`; `spec.paused`; the operator's leader and its logs |
| A `Warning` event regarding a `ControlPlane`, a `Backup`, a `KubeconfigRequest` or a `CredentialRotation` | each transition of a condition, a new status or reason, is an event regarding its object for the API server's `--event-ttl`, an hour by default ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controlplane/apiserver/options/options.go#L129)), from `lodia.io/<controller>`, with the condition type as `action`, the new reason as `reason` and the message as `note` ([metrics-are-part-of-the-api](decisions/metrics-are-part-of-the-api.md)); the condition says what holds now. A failure is `Warning` whatever it replaces: `Failed`, `MaintenanceFailed`, `RestoreFailed`, `BackupFailed`, `ProgressDeadlineExceeded`, `SealLost`, `HoldBlocked`, `RequestInvalid`, `PolicyNotEnforced`, and `MemberRestored`, writes the datastore acknowledged and lost, reported on a `DatastoreReady` that stays True. A refusal (`Unsupported`, `<Capability>Unsupported`, `Refused`, `ObjectsControlledElsewhere`, `SecretsControlledElsewhere`, `SecretsExist`, every `<Kind>NotFound`, `DatastoreClassAmbiguous`, `VolumesExist`, `BackupIncompatible`, `CAPredatesControlPlane`, `RouteNotAccepted`, `HostnameConflict`, `TooManyNodes`, `AuthenticationInvalid`, `AddressMismatch`, `RotationInProgress`) or a loss (`QuorumLost`, `Unavailable`, `ControllerManagerNotLeading`, `SchedulerNotLeading`, `NodesSilent`, `ExternalProbeFailed`, `InternalProbeFailed`, `CAMissing`, `CAExpired`, `SecretUnreadable`, `CAExpiring`, `RecordLost`) is `Warning` when it replaces True, or a reason that is neither a first pass (`Reconciling`, `LatestGenerationNotObserved`), a wait (`WaitingFor*`, `Provisioning`, `Restoring`, `RolloutPending`, `Deleting`, `Applying`, `Binding`, `Issuing`, `AwaitingRelease`, `SourceExists`) nor another of these, and `Normal` otherwise, so a tenant's way up and a held restore record no `Warning`; on a running tenant `Issuing` (a lost kubelet signer, a Secret write that keeps failing) and `Applying` (an inventory that cannot be read) count as waits too, so the refusal or loss after them is `Normal`, and the condition and the alerts carry it. A restore's release records one: `APIServerReady` `Unavailable` over True, while the controller manager that has just started has no ready replica. A formed etcd whose `Etcd` is deleted or whose Secrets are missing reads `Provisioning`, a wait, so that loss and a `QuorumLost` after it are `Normal`, carried by `DatastoreReady` and `LodiaControlPlaneNotReady` |

## Runbooks

### Lost etcd quorum

1. Confirm: `DatastoreReady=False`, reason `QuorumLost`; no member `Ready`.
2. If members are down because of their node: bring the node back, or delete the pod so the StatefulSet reschedules it with its volume; quorum returns when two members agree.
   A single member that lost its data is restored by the backup sidecar on its own; a lost member of three is re-added as a learner by etcd-druid.
   Members killed at their memory limit, `OOMKilled` in their pods' last state, come back only under a higher one: raise the class's `etcd.resources`, the limit with its request, and grant it; on a management cluster before 1.37, or on 1.37 with `MaxUnavailableStatefulSet` turned off, delete the members still at the old revision once the `Etcd` has it ([Memory limits](#memory-limits)).
3. If quorum is lost for good (two of three volumes gone), follow etcd-druid's manual procedure: suspend its reconciliation with the annotations it documents, scale the StatefulSet to 0, delete the PVCs and member leases, set the cluster to one member, scale to 1 so it restores from the newest snapshots, re-enable reconciliation, and let Lodia scale back to 3 ([recovering etcd clusters](https://gardener.github.io/etcd-druid/usage/recovering-etcd-clusters.html)).
   Alternatively, create a new `ControlPlane` with `restoreFrom` the latest `Backup` and move the nodes (new token, `kubeadm join`).
4. Afterwards, for the `ControlPlane` whose member was restored, by step 2 or by etcd-druid's procedure of step 3 (a new `ControlPlane` with `restoreFrom` starts its API server on the restored data and needs nothing here): once the sampler sees the restored member, within a minute of `DatastoreReady` turning True again, `status.memberRestore` records it, `DatastoreReady` reads `MemberRestored`, and Lodia rolls the API server, then the controller manager and the scheduler ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md)); writes acknowledged after the last delta snapshot are lost, and the tenant's own clients keep what they had until they restart.
   Until the API server restarts it lists objects etcd no longer holds and misses writes, so check twice:
   - two minutes after `DatastoreReady` turned True again, `status.memberRestore` exists and its `detectionTime` comes after the member was lost; otherwise Lodia missed the restore, as it can for a member restored or started empty within minutes of an earlier restore or of the etcd's start, or while no operator replica had seen its previous data: roll by hand;
   - five minutes after `status.memberRestore.detectionTime`, `status.components.apiServer.memberRestoreDetectionTime`, `controllerManager.memberRestoreDetectionTime` and `scheduler.memberRestoreDetectionTime` all equal it (`DatastoreReady` reads `MemberRestored` until then, unless a held class's reason stands in its place).
     Otherwise take the first of the three, in that order, whose report differs, and read the annotation `lodia.io/member-restore-detection-time` in the pod template of its Deployment, `<cp>-kube-apiserver`, `<cp>-kube-controller-manager` or `<cp>-kube-scheduler`:
     - it equals `detectionTime`: Workloads rolled it and the rollout has not finished, which `status.components.<component>` shows as fewer `updatedReplicas` than `desiredReplicas`.
       A new pod that never becomes ready holds it: read its events and log, and fix what it fails on; the rollout then goes on by itself, while a hand roll restarts the same template and stalls the same way.
       The Deployment reports `ProgressDeadlineExceeded`, and `APIServerReady` with it, only after 600 s without progress, Kubernetes' default, which Lodia keeps ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/api/apps/v1/types.go#L454-L460)).
     - it is absent or another value: Workloads has not written the roll; roll by hand.
       What holds it shows in `APIServerReady` for an object another owner keeps (`ObjectsControlledElsewhere`) or a refused one (`Refused`), in `Progressing` for a running release that does not run the tenant's minor (`Unsupported`), and otherwise in what Workloads waits for, while `APIServerReady` keeps reporting the replicas and `Progressing` does not name it: `CertificatesReady` or `DatastoreReady` not True at the `ControlPlane`'s generation, `status.datastore.etcdServers` empty, or a Secret the control plane reads once without its annotation `lodia.io/data-hash`.
   The hand roll: `kubectl rollout restart deployment <cp>-kube-apiserver`, and once its rollout is complete `<cp>-kube-controller-manager` and `<cp>-kube-scheduler`; one that does not finish is read as above.
   It does not set `lodia.io/member-restore-detection-time`, so the reports and `MemberRestored` stand until Workloads rolls the three itself once what held it is gone, once more.
   Check that `BackupReady` is True again.

### A Secret the Etcd mounts is gone

etcd-druid holds its finalizer `druid.gardener.cloud/etcd-druid` on every Secret an `Etcd` references until none does ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/secret/reconciler.go#L44-L101)), so the certificate generation the `Etcd` names and `<cp>-etcd-backup` stay, terminating at worst, as long as it names them.
Never remove that finalizer.
If someone did and the Secrets are gone, a member that starts again cannot: the kubelet retries until the Secrets exist ([secrets](https://kubernetes.io/docs/concepts/configuration/secret/#using-a-secret)).

1. `<cp>-etcd-backup` carries Lodia's finalizer `lodia.io/datastore` too, so a deleted copy stays terminating, refreshed on every pass, until its `ControlPlane` is deleted.
   One whose finalizers someone removed comes back at the next pass, from the class's Secret, while the class and its Secret exist: recreate a deleted class, and restore its Secret if it is missing (until then the class is held and the copy is not made).
   Never remove Lodia's finalizer either: a `ControlPlane` deleted before its copy comes back holds its deletion until a person keeps its snapshots with `lodia.io/keep-snapshots: "true"`, since nothing else can delete them.
2. For a gone certificate generation, delete the `Etcd` `<cp>-etcd`, not the `ControlPlane`.
   etcd-druid deletes the StatefulSet alone ([statefulset.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/statefulset/statefulset.go#L347-L363); it deletes claims only on a scale-in, [pvccleanup.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/statefulset/pvccleanup.go#L22-L58)), and a StatefulSet keeps its claims by default ([claim retention](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#persistentvolumeclaim-retention)).
   The Datastore controller creates the `Etcd` again on the newest complete generation and the class the claims record, and the new StatefulSet re-attaches the claims `<cp>-etcd-<cp>-etcd-<n>` by name, so the members start on their data and fresh mounts.
   The new `Etcd` takes the smallest claim's size and caps the class's quota at half of it ([dedicated-etcd-by-default](decisions/dedicated-etcd-by-default.md)).
   Until then the condition says what is missing: a recorded class that was deleted is `DatastoreClassNotFound` (recreate it), and a class whose Secret is missing is `Provisioning`, `cannot be applied yet` (restore it).
   Do it even when `DatastoreReady` turns True again by itself: PKI numbers generations from the Secrets present and may have issued the gone number again with new content, and the kubelet does not watch an immutable Secret ([immutable Secrets](https://kubernetes.io/docs/concepts/configuration/secret/#secret-immutable)), so a running member keeps the files it mounted.
   A single member is down until it starts again.

### A CA key or a tenant's key is lost

PKI makes no CA, no ServiceAccount key and no encryption configuration again once an etcd generation of the `ControlPlane` exists ([staged-credential-rotation](decisions/staged-credential-rotation.md)): a new CA would cut off what trusts the lost one, every node and kubeconfig for the cluster and client CAs, a new ServiceAccount key every token, and a new configuration every Secret in the tenant's etcd.
`CertificatesReady=False`, `CAMissing`, names each CA whose key Secret `<cp>-cakey-<ca>` and bundle are both gone, the generation beside them and what trusts the CA, and `<cp>-kubelet-signer` when it holds no usable signer while `<cp>-client-ca` is gone or holds no certificate; it, or `SecretUnreadable`, names `<cp>-sa-keys` and `<cp>-encryption-config` when they are missing or cannot be read, and each ends with the way back below.
A lost `<cp>-client-ca` alone needs nothing: PKI writes it again as it was, from its records.
A lost or unreadable key of the client CA, and an expired client CA, is also mended by a [rotation](#forced-ca-rotation) once `<cp>-client-ca` is stored with a certificate in it, which `CertificatesReady`'s message says.
The rotation keeps the nodes of a CA whose key alone is lost, by its certificate in `<cp>-cakey-client` or, where that cannot be read, in the bundle; an expired CA ended every node certificate with itself, so its nodes join again whatever is done.
Where the bundle is gone too it comes back first, by the steps for the bundle at the end of this section, since a rotation adds to the bundle as stored and never writes one of its own.
After a promotion a copy of `<cp>-cakey-client` from before it is not the way back ([keep a copy](#keep-a-copy-of-the-ca-keys)), and the kubelet signer's `CAMissing` stays the runbook's alone, below.
Meanwhile nothing the lost CA signs is renewed and no spec change is applied, since Workloads waits on `CertificatesReady`.
Running pods keep the files of a missing Secret, as the kubelet does not update the volume of a missing Secret that is not optional ([secret.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/volume/secret/secret.go#L186-L192)), but a replica that starts cannot mount it: until both keys are back, restart no API server replica and drain no node of the management cluster, since where nothing else holds the keys the running pods are their last copy.

Put the Secrets back in this order: `<cp>-encryption-config`, the one loss that destroys data and which a `Backup` needs to complete; `<cp>-sa-keys`; the CA keys with `<cp>-cakey-kubeconfig-requests`; and `<cp>-client-ca` last, only where the kubelet signer's `CAMissing` below, or a rotation of a lost or expired client CA, asks for it.
After a delete of every Secret of the tenant, the etcd CA's key, once back, writes the next etcd generation, onto which the `Etcd` rolls once ([A tenant namespace](README.md#a-tenant-namespace)).

**The command** is the same for every tenant, a restored one included, and writes a Secret whether it exists or not, `<manifest>` being one of the steps below:

```sh
uid=$(kubectl -n <namespace> get controlplanes.lodia.io <cp> -o jsonpath='{.metadata.uid}')
owner='{"metadata":{"uid":null,"resourceVersion":null,"creationTimestamp":null,"managedFields":null,"deletionTimestamp":null,"deletionGracePeriodSeconds":null,"finalizers":null,"annotations":{"kubectl.kubernetes.io/last-applied-configuration":null},"labels":{"lodia.io/control-plane":"<cp>"},"ownerReferences":[{"apiVersion":"lodia.io/v1alpha1","kind":"ControlPlane","name":"<cp>","uid":"'"$uid"'","controller":true}]},"immutable":null}'
<manifest> | kubectl patch --local -f - --type merge -p "$owner" -o yaml | kubectl apply --server-side --force-conflicts -f -
kubectl -n <namespace> annotate secret <name> kubectl.kubernetes.io/last-applied-configuration-
```

- The label and the controller reference make the Secret this `ControlPlane`'s, which PKI wakes on at once and takes as it is; one without them waits for PKI's next pass, within ten minutes, and a restored `ControlPlane`, which adopts no Secret it does not control, never takes it (`SecretsExist`).
  The UID is the current one: a reference to another `ControlPlane`'s is `SecretsControlledElsewhere`, and the garbage collector deletes a Secret whose owner is gone.
  `blockOwnerDeletion` is left out: under [`OwnerReferencesPermissionEnforcement`](https://kubernetes.io/docs/reference/access-authn-authz/admission-controllers/#ownerreferencespermissionenforcement) it needs `update` on the `ControlPlane`'s finalizers.
- The patch clears what a copy read from the API carries and the Secret must not: the server's fields; a deletion in progress, which an apply that creates the Secret would keep, so that PKI's next write deletes it; finalizers; kubectl's last-applied annotation, which may hold an older private key; and `immutable`, which no later write could undo.
  It keeps the copy's other labels and annotations.
- The server-side apply makes `kubectl` a manager of every key of the copy, since an applier manages the fields it includes, under `kubectl`'s name ([server-side-apply.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/using-api/server-side-apply.md?plain=1#L52-L58), [#L186-L187](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/using-api/server-side-apply.md?plain=1#L186-L187)), which an apply of PKI's that leaves a key out would keep ([#L66-L78](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/using-api/server-side-apply.md?plain=1#L66-L78)).
  On `<cp>-cakey-client`, `<cp>-cakey-client-next`, `<cp>-kubelet-signer` and `<cp>-cakey-kubeconfig-requests`, whose record of what they replaced or a rotation's request changes, PKI removes a data key it no longer writes, whoever holds it, by a patch under the `resourceVersion` it read, which also carries every value the pass changes there, so that a record's end and the time written with it land together; on the other Secrets it writes over the keys it writes and leaves the rest.
- `kubectl create` is refused over a Secret that exists, and a server-side apply without `--force-conflicts` conflicts with `lodia/pki` over the data; a client-side `kubectl apply` leaves the private key in `kubectl.kubernetes.io/last-applied-configuration`, which no write of PKI's removes.
  The `annotate` removes that annotation where the live Secret carried it before the command, from a client-side apply tried first, since kube-apiserver writes it again on a server-side apply by `kubectl` of an object that carries it ([lastappliedupdater.go](https://github.com/kubernetes/apimachinery/blob/v0.37.3/pkg/util/managedfields/internal/lastappliedupdater.go#L53-L67)); where there is none it does nothing.

1. **From a copy** ([keep one](#keep-a-copy-of-the-ca-keys)), the manifest being the copy as `kubectl get -o yaml` printed it:
   - a CA key keeps `type: kubernetes.io/tls`: PKI applies that type, a Secret's type cannot change, and a refused apply stops every later write of the pass;
   - for the client CA, its key alone: PKI then writes `<cp>-client-ca` again from its records, or reads the kubelet signer's `CAMissing` below;
   - `<cp>-cakey-kubeconfig-requests` with the CA keys and before `<cp>-client-ca`, so that the bundle keeps the request CAs whose `KubeconfigRequest` kubeconfigs are out;
   - the encryption configuration, where no copy of it exists, from the newest `Backup` whose `status.sourceRef.uid` is this `ControlPlane`'s, not one found by name or label: its `<backup>.encryption-config` holds every key PKI wrote up to that `Backup`, while a predecessor of the same name had other keys and a restored `ControlPlane` puts a key of its own before its source's, which only a `Backup` of itself holds.
     Add `"name":"<cp>-encryption-config"` to the `metadata` of `$owner`; the command also clears the `Backup`'s controller reference, which would stop PKI (`SecretsControlledElsewhere`), its finalizer, which would keep the tenant's Secret for good, the deletion `lodia.io/restore-source` holds in progress until the `Backup` goes, and `immutable`.
     The configuration then carries no `lodia.io/backup-uid`, and needs none.
2. **Without a copy:**
   - The two keys, while an API server pod runs, come whole from its volumes; read them before anything else where nothing else holds them.
     No container of the pod has `cat`, so an ephemeral container mounts the two volumes, running as a user without root or capabilities, which the namespace's Pod Security admits wherever it admits the API server pod; it needs `pods/ephemeralcontainers` and `pods/exec`, and touches no other container.
     With `read.json` holding `{"securityContext":{"runAsUser":65532},"volumeMounts":[{"name":"encryption","mountPath":"/etc/lodia/encryption","readOnly":true},{"name":"sa-keys","mountPath":"/keys","readOnly":true}]}`:

     ```sh
     kubectl -n <namespace> get pods -l lodia.io/control-plane=<cp>,app.kubernetes.io/name=kube-apiserver --field-selector=status.phase=Running
     kubectl -n <namespace> debug <pod> -c lodia-read-<n> --image=busybox:1.37 --profile=restricted --custom=read.json -- sleep 600
     kubectl -n <namespace> wait pod/<pod> --for=jsonpath='{.status.ephemeralContainerStatuses[?(@.name=="lodia-read-<n>")].state.running}' --timeout=120s
     kubectl -n <namespace> exec <pod> -c lodia-read-<n> -- cat /etc/lodia/encryption/encryption-config.yaml > encryption-config.yaml
     kubectl -n <namespace> exec <pod> -c lodia-read-<n> -- ls /keys
     kubectl -n <namespace> exec <pod> -c lodia-read-<n> -- cat /keys/<file> > <file>
     ```

     `ls` names `signing.key` and any `verify-<n>.pub`, each read by the last line.
     An ephemeral container stays in the pod, finished, until the pod is replaced, and never starts again, and `debug` with a name the pod already has adds nothing and exits 0, as `ephemeralContainers` merge by name ([types.go](https://github.com/kubernetes/api/blob/v0.37.3/core/v1/types.go#L4403)): each attempt takes a new `<n>`.
     Any image with `cat` and `sleep` that the management cluster admits serves in place of `busybox:1.37`; `exec` hands the files to you, where `cat` as the container's own command would leave them in its log on the node.
     Then the command, with the manifests `kubectl -n <namespace> create secret generic <cp>-encryption-config --from-file=encryption-config.yaml --dry-run=client -o yaml` and `kubectl -n <namespace> create secret generic <cp>-sa-keys --from-file=signing.key [--from-file=verify-<n>.pub …] --dry-run=client -o yaml`.
   - Once no API server pod runs, the encryption configuration comes only from a `Backup`, as in step 1, and without one it is gone with every Secret in the tenant's etcd.
     The ServiceAccount key is then a new one, `openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out signing.key`, by the manifest above without `verify-<n>.pub`: every token the old key signed is refused until the kubelet refreshes it, at 80 % of its life or after a day ([token_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/token/token_manager.go#L174-L195)), konnectivity's agents among them, and a token requested outside a pod until it is requested again.
   - A CA without a copy is gone, and what trusts it must be given a new one: a CA of your own, written into `<cp>-cakey-<ca>` by the command, a self-signed CA with a P-256 ECDSA key, as PKI reads one:

     ```sh
     openssl ecparam -name prime256v1 -genkey -noout -out tls.key
     openssl req -x509 -new -key tls.key -days 1825 -subj /CN=<ca>-ca -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -out tls.crt
     kubectl -n <namespace> create secret tls <cp>-cakey-<ca> --cert tls.crt --key tls.key --dry-run=client -o yaml
     ```

     The last line is the manifest; LibreSSL's one-step `-newkey ec -pkeyopt ec_paramgen_curve:P-256` writes a certificate Go refuses.
     PKI takes the CA, writes its bundle from it alone and issues again what it signs.
     For the client CA, its certificate goes into `<cp>-client-ca` first, by the manifest `kubectl -n <namespace> create secret generic <cp>-client-ca --from-file=ca.crt=tls.crt --dry-run=client -o yaml`, and then the CA into `<cp>-cakey-client`, so that PKI writes the five kubeconfigs, a bundle holding the new CA and the request CAs, and a kubelet signer under it in one pass.
     For a new cluster or client CA, every node joins again (`kubeadm reset`, then `kubeadm join` with a new token) and every kubeconfig handed out is fetched again; or [replace the cluster from a `Backup`](#replace-a-cluster-from-a-backup), once its encryption configuration is back.
     Aggregated API servers follow a new front-proxy CA by themselves, but one given its own CA file by hand.
     While the tunnel CA is missing, `<cp>-tunnel-client` is not renewed, and every pod of the tenant loses its API 30 days past its renewal time ([operator down](#operator-down)); once a new one is written, connections from pods fail until Tenant delivers the new client certificate, within ten minutes, and the kubelets update it.
     A new etcd CA splits the members that rolled onto it from those that did not: replace the cluster from a `Backup` instead, which its running etcd still gives once its encryption configuration is back.

**The kubelet signer's `CAMissing`**, `<cp>-kubelet-signer` without a usable signer while `<cp>-client-ca` is gone or holds no certificate: the lost signer's certificate is in no Secret PKI reads, while the controller manager still signs with it from its files and every running API server trusts it from theirs, so PKI writes neither, nor the request CA, until `<cp>-client-ca` is back.
Build it from the tenant's own `client-ca-file`, into which kube-apiserver merges every client CA it loads, dropping only expired ones ([cluster_authentication_trust_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controlplane/controller/clusterauthenticationtrust/cluster_authentication_trust_controller.go#L382-L446)), and which PKI sets to the certificates of `<cp>-client-ca` after a certificate leaves it unexpired or self-issued, but a request CA past its day outside the end of a rotation of the request CA ([staged-credential-rotation](decisions/staged-credential-rotation.md)), with the admin kubeconfig PKI writes while the cluster and client CA keys exist, `admin.kubeconfig` in the directory the recipe starts in being `<cp>-admin-kubeconfig`'s `kubeconfig`:

```sh
admin="$PWD/admin.kubeconfig"
cd "$(mktemp -d)"
kubectl -n <namespace> get secret <cp>-cakey-client -o jsonpath='{.data.tls\.crt}' | base64 -d > client-ca.crt
kubectl -n <namespace> get secret <cp>-cakey-client -o jsonpath='{.data.replaced\.crt}' | base64 -d >> client-ca.crt
kubectl --kubeconfig "$admin" -n kube-system get configmap extension-apiserver-authentication -o jsonpath='{.data.client-ca-file}' > client-ca-file.pem
awk '/BEGIN CERTIFICATE/{n++} {print > ("cert-" n ".pem")}' client-ca-file.pem
for f in $(find . -name 'cert-*.pem'); do openssl verify -CAfile client-ca.crt "$f" > /dev/null 2>&1 && cat "$f"; done > ca.crt
grep -c 'BEGIN CERTIFICATE' client-ca-file.pem ca.crt
```

and then, once the last line counts at least one certificate in each file, the command with the manifest `kubectl -n <namespace> create secret generic <cp>-client-ca --from-file=ca.crt --dry-run=client -o yaml`, from the same directory.
The directory is a new one, so that no `cert-*.pem` of an earlier run joins the bundle when this read fails, `admin.kubeconfig` is read by the path the first line keeps, and `find` lists the files where a glob would not: zsh stops at a glob that matches nothing, before the count.
At 0, a read failed, the tenant's API not reached or `client-ca.crt` read before `<cp>-cakey-client` was back: stop, and read again in a new directory; PKI counts a `<cp>-client-ca` that holds no certificate as gone, so the `CAMissing` stays and nothing is written.
The filter keeps the client CA, the CA a rotation replaced while `<cp>-cakey-client` records it under `replaced.crt`, and the signers they signed that have not expired, so that a rotation's old signers come back with the rest while it reads `Prepared`: the tenant's administrators can write that ConfigMap, so request CAs, roots of their own, are left out there, and PKI adds the stored one and those `<cp>-cakey-kubeconfig-requests` records; it then stages a new signer, keeps the lost one in the bundle, and drops at its next write what its rules do not keep.
A copy of `<cp>-client-ca` serves only where the tenant's API cannot be read, since one taken before the newest signer joined it lacks that signer and nothing tells; `<cp>-kubelet-signer` goes back from a copy, if at all, only after `<cp>-client-ca`.
After a client CA of your own went into `<cp>-cakey-client`, that CA's certificate goes into `<cp>-client-ca` instead.
Restart no API server replica meanwhile.

**The client CA bundle beside a lost key or an expired CA**, `<cp>-client-ca` gone or holding no certificate while the client CA cannot sign: PKI writes neither the bundle nor the request CA, and a rotation stages nothing until the bundle is back, so that it never writes one of its own making over what the running API servers trust.
The recipe above filters by the certificate in `<cp>-cakey-client`, which a lost Secret no longer holds and under which nothing of an expired CA verifies any more.
Each step below builds `ca.crt` with the request CAs of `<cp>-cakey-kubeconfig-requests`, its `tls.crt` and `replaced.crt`, since PKI adds none while the client CA cannot sign, and is followed, once its last line counts at least one certificate in each file it names, by the command with the manifest `kubectl -n <namespace> create secret generic <cp>-client-ca --from-file=ca.crt --dry-run=client -o yaml`, from the same directory, a new one as above.

- Beside a lost key, the anchor is the root of the tenant's `client-ca-file` that the certificate of `<cp>-admin-kubeconfig` verifies against, and the filter is the recipe's, with the CAs `<cp>-cakey-client` records under `replaced.crt` beside that root while a rotation is under way, so that the bundle keeps the CA the rotation replaced and the signers it signed until its time, as the recipe above does:

  ```sh
  cd "$(mktemp -d)"
  kubectl -n <namespace> get secret <cp>-admin-kubeconfig -o jsonpath='{.data.kubeconfig}' | base64 -d > admin.kubeconfig
  kubectl --kubeconfig admin.kubeconfig config view --raw -o jsonpath='{.users[0].user.client-certificate-data}' | base64 -d > admin.crt
  kubectl --kubeconfig admin.kubeconfig -n kube-system get configmap extension-apiserver-authentication -o jsonpath='{.data.client-ca-file}' > client-ca-file.pem
  awk '/BEGIN CERTIFICATE/{n++} {print > ("cert-" n ".pem")}' client-ca-file.pem
  for f in $(find . -name 'cert-*.pem'); do openssl verify -CAfile "$f" admin.crt > /dev/null 2>&1 && cat "$f"; done > client-ca.crt
  cat client-ca.crt > anchors.crt
  kubectl -n <namespace> get secret <cp>-cakey-client -o jsonpath='{.data.replaced\.crt}' | base64 -d >> anchors.crt
  for f in $(find . -name 'cert-*.pem'); do openssl verify -CAfile anchors.crt "$f" > /dev/null 2>&1 && cat "$f"; done > ca.crt
  kubectl -n <namespace> get secret <cp>-cakey-kubeconfig-requests -o jsonpath='{.data.tls\.crt}' | base64 -d >> ca.crt
  kubectl -n <namespace> get secret <cp>-cakey-kubeconfig-requests -o jsonpath='{.data.replaced\.crt}' | base64 -d >> ca.crt
  grep -c 'BEGIN CERTIFICATE' client-ca.crt ca.crt
  ```

  At 0 the read failed, or the admin kubeconfig's certificate verifies under no root the tenant holds: stop, and read again in a new directory.
  Where `<cp>-cakey-client` is gone too while a rotation is under way and no copy of it is left ([keep a copy](#keep-a-copy-of-the-ca-keys)), its `replaced.crt` is gone with it: the line that reads it fails with `NotFound` and adds nothing.
  Before the promotion has ended, while `<cp>-cakey-client-next` exists, that cuts nothing: the admin kubeconfig's root is still the old CA, which the step keeps with the signers it signed, and the promotion then records it from the bundle.
  From the promotion's end on, the admin kubeconfig's root is the new CA, so the bundle holds neither the CA the rotation replaced nor the certificates that CA signed for its kubelet signers, and nothing can keep them.
  Once the API servers load that bundle, every kubeconfig of the old CA is refused, and under `Revoke` so is every node whose certificate an old signer signed: set `spec.health.holdControllerManager: false` before the bundle goes back, and back once those nodes have joined ([forced CA rotation](#forced-ca-rotation)).
  Under `Keep` the old signers' certificates under the new CA, which the bundle keeps, keep those nodes.
- Beside an expired CA, nothing of it is alive but its certificate in `<cp>-cakey-client`, since kube-apiserver drops expired certificates from `client-ca-file` and every signer of the CA ended with it, so the bundle is written from that certificate:

  ```sh
  cd "$(mktemp -d)"
  kubectl -n <namespace> get secret <cp>-cakey-client -o jsonpath='{.data.tls\.crt}' | base64 -d > ca.crt
  kubectl -n <namespace> get secret <cp>-cakey-kubeconfig-requests -o jsonpath='{.data.tls\.crt}' | base64 -d >> ca.crt
  kubectl -n <namespace> get secret <cp>-cakey-kubeconfig-requests -o jsonpath='{.data.replaced\.crt}' | base64 -d >> ca.crt
  grep -c 'BEGIN CERTIFICATE' ca.crt
  ```

PKI then stages the rotation's CA, adds it and its signer to that bundle as stored, and the rotation goes on; nothing of an expired CA is kept at the promotion.

### etcd space quota

1. Confirm the `NOSPACE` alarm in the member's logs or metrics (`etcd_server_quota_backend_bytes` against `etcd_mvcc_db_total_size_in_bytes`).
2. Find what grew: usually Events or a controller writing large objects inside the tenant; `kubectl get --raw /metrics | grep apiserver_storage_objects` through the admin kubeconfig.
3. Raise the class quota temporarily (`quotaBackendBytes`), or delete the offending objects.
   The schema wants the class's `storage.size` at least twice the new quota, the `Etcd` caps it at half of the member's volume ([dedicated-etcd-by-default](decisions/dedicated-etcd-by-default.md)), and the raise reaches every tenant on the class.
   Then compaction and defragmentation run, and the alarm is disarmed with `etcdctl alarm disarm`.

Lodia never grows the volume of a running `Etcd`, and a class's `storage.size` reaches only an `Etcd` created without claims; growing a tenant's volume is not built.

A restore stopped at its cleanup (`Restoring`, `etcd refuses the cleanup`) runs no API server, so step 2 does not apply: raise the quota as in step 3 and disarm the alarm, and Datastore sends the cleanup again within a minute.

### Restore a tenant from backup

The supported path is a new `ControlPlane` with `spec.restoreFrom`, which replaces the `Backup`'s source: the [replace checklist](#replace-a-cluster-from-a-backup).
A clone beside a live source goes [through Velero](#clone-a-cluster-beside-its-source).

Restoring in place under a running cluster follows the Kubernetes order: stop every API server, restore every etcd member from the same snapshot, start the API servers, then restart the controller manager and scheduler ([operating etcd](https://kubernetes.io/docs/tasks/administer-cluster/configure-upgrade-etcd/)).
With Lodia: set `spec.paused: true`, scale the API server Deployment to 0, restore with `etcdutl snapshot restore --bump-revision 1000000000 --mark-compacted` so revisions keep moving forward and every watch ends and relists ([recovery](https://etcd.io/docs/v3.6/op-guide/recovery/)), then unpause; Lodia rolls the API server, the controller manager and the scheduler.

### Replace a cluster from a Backup

A `ControlPlane` with `restoreFrom` takes its source's place with the source's objects, their UIDs, volumes and load balancers ([restore-replaces-the-source](decisions/restore-replaces-the-source.md)).
Until the release no controller manager runs, so most deletes wait for a finalizer and take effect once controllers run again: neutralize first, then release.
`ControllersLeading`'s message, `AwaitingRelease`, counts what still acts outside the cluster ([reasons](api/controlplane.md#conditions-and-their-reasons)).
In `gateway` mode a new `ControlPlane` with its source's hostnames holds no route while the source exists (`RoutesReady=False`, `HostnameConflict`), so the admin kubeconfig's server reaches the source; reach the new one through its Service, which serves the same certificate:

```sh
kubectl -n team-a get secret <cp>-admin-kubeconfig -o jsonpath='{.data.kubeconfig}' | base64 -d > admin.kubeconfig
kubectl -n team-a port-forward service/<cp>-kube-apiserver 6443:443 &
kubectl --kubeconfig admin.kubeconfig --server https://127.0.0.1:6443 --tls-server-name <hostnames.apiServer> get namespaces
```

A new `ControlPlane` that names its source's `endpoint.loadBalancer.host` and `endpoint.loadBalancer.konnectivity.host` keeps the tenant's addresses through the restore.
It is built while the source exists once konnectivity's address is known, named in `konnectivity.host` or got by its own load balancer, so a copy that keeps its source's addresses names both hosts; the source holds them: a provider gives an address to one load balancer, and a name leads where its record points.
With an IP address, `LoadBalancerReady` reads `WaitingForLoadBalancer` or `AddressMismatch`; with a name, `Reachable` reads `ExternalProbeFailed`, since the name still leads to the source and its other CA.
None of the three fires [`LodiaControlPlaneNotReady`](#lodiacontrolplanenotready) while the hold lasts.
A copy that names `host` alone while its own `konnectivity.annotations` ask for the address the source's konnectivity load balancer holds is not built until the source goes: its endpoint waits for that address, `Ready` reads `LoadBalancerReady`'s `WaitingForLoadBalancer` while `ControllersLeading` reads neither `AwaitingRelease` nor `SourceExists`, and the alert fires meanwhile.
The admin kubeconfig's server is `host`, so until the source's load balancer is gone it reaches the source, not the new `ControlPlane`: take steps 3 to 11 through the port-forward above, with `--tls-server-name <host>`.
Once the source is gone, the provider can give the addresses to the new load balancers, as MetalLB does when another Service is deleted ([service.go](https://github.com/metallb/metallb/blob/v0.16.2/controller/service.go#L175-L184)), or you move the records to them: both addresses, or both records, move before `LoadBalancerReady` and `Reachable` turn True, since `Reachable` needs konnectivity's handshake too.

With the new `ControlPlane`'s admin kubeconfig:

1. Confirm that no other `ControlPlane` names the source's hostnames on its Gateway, in any namespace: one older than the new `ControlPlane` takes them once the source is gone (`kubectl get controlplanes -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name} {.spec.endpoint.gateway.hostnames}{"\n"}{end}'`).
2. Stop the source first: [delete](#delete-a-cluster) its `ControlPlane`, for which the release waits (`SourceExists`), or stop it wherever Lodia cannot see it.
3. Delete the controllers that act outside the cluster with credentials of their own, such as a cloud controller manager, CSI controllers and external-dns, and their credentials: a cloud controller manager's route controller, for one, deletes every route of its cluster name that none of its nodes has ([route_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/cloud-provider/controllers/route/route_controller.go#L383-L406)).
4. Set every PersistentVolume's reclaim policy to `Retain`: deleting a `Delete` one deletes its disk ([persistent volumes](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/storage/persistent-volumes.md#L201-L210)), and the CSI provisioner drops its finalizer from a `Retain` one ([controller.go](https://github.com/kubernetes-csi/external-provisioner/blob/v6.4.0/vendor/sigs.k8s.io/sig-storage-lib-external-provisioner/v13/controller/controller.go#L1215-L1218)).
5. Never delete a PersistentVolume with the `Delete` policy, nor a namespace, whose deletion deletes everything in it ([namespaces](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/tasks/administer-cluster/namespaces.md#L127-L137)).
6. Never change a Service's type: a Service that no longer asks for a load balancer has it deleted ([controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/cloud-provider/controllers/service/controller.go#L374-L392)).
7. Before deleting a Service of type `LoadBalancer`, remove its finalizer `service.kubernetes.io/load-balancer-cleanup`, or its load balancer goes with it ([controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/cloud-provider/controllers/service/controller.go#L539-L552)).
8. Delete the pending PersistentVolumeClaims: the CSI provisioner names a volume after its claim's UID ([controller.go](https://github.com/kubernetes-csi/external-provisioner/blob/v6.4.0/pkg/controller/controller.go#L483-L498)), and the driver answers with the volume of that name that exists ([spec.md](https://github.com/container-storage-interface/spec/blob/v1.12.0/spec.md#L777-L778)), the one it made for the source.
9. Set every VolumeSnapshotContent's `deletionPolicy` to `Retain`, or deleting its VolumeSnapshot deletes the snapshot ([volume snapshots](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/storage/volume-snapshots.md#L120-L125)).
10. Delete the webhooks that call a URL, a service outside the cluster that sees every write they match ([URL](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/access-authn-authz/extensible-admission-controllers.md#L962-L971)), and those with `failurePolicy: Fail`, which refuse the writes they match while their Service has no node to run on ([failure policy](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/reference/access-authn-authz/extensible-admission-controllers.md#L1123-L1130)): the release waits for Tenant's writes.
11. Suspend the CronJobs ([suspension](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/workloads/controllers/cron-jobs.md#L145-L154)).
12. Set `spec.restoreFrom.release: Released`.

### Clone a cluster beside its source

A clone restores through the API, as Velero does, which gives every object a new UID and drops its owner references ([restore.go](https://github.com/vmware-tanzu/velero/blob/v1.18.4/pkg/restore/restore.go#L2416-L2435)).

1. Create a `ControlPlane` without `restoreFrom`, and join its nodes.
2. Install Velero with its node agent (`--use-node-agent`, [file system backup](https://github.com/vmware-tanzu/velero/blob/v1.18.4/site/content/docs/v1.18/file-system-backup.md#L54-L58)) in the source and in the clone, both on the same bucket, the clone's backup location `ReadOnly` ([migration](https://github.com/vmware-tanzu/velero/blob/v1.18.4/site/content/docs/v1.18/migration-case.md#L49-L62)).
3. In the source: `velero backup create <name> --include-cluster-resources=true --exclude-namespaces kube-system,kube-public,kube-node-lease --exclude-resources certificatesigningrequests.certificates.k8s.io,podcertificaterequests.certificates.k8s.io --default-volumes-to-fs-backup`.
   The excluded namespaces hold the source's bootstrap tokens, Leases and `extension-apiserver-authentication`, and Lodia writes the clone's own; with namespaces excluded, cluster-scoped objects need `--include-cluster-resources=true` ([resource filtering](https://github.com/vmware-tanzu/velero/blob/v1.18.4/site/content/docs/v1.18/resource-filtering.md#L60-L74)), and the source's certificate requests stay behind.
   Every volume goes with its data, so the clone gets volumes of its own: a PersistentVolume backed up without its data and with the `Retain` policy is restored as it was, on the source's disk ([restore.go](https://github.com/vmware-tanzu/velero/blob/v1.18.4/pkg/restore/restore.go#L1528-L1559)).
4. In the clone, once `velero backup describe <name>` finds it: `velero restore create --from-backup <name>`.
   Velero skips what exists, Lodia's objects among them ([restore-reference.md](https://github.com/vmware-tanzu/velero/blob/v1.18.4/site/content/docs/v1.18/restore-reference.md#L61)), and never restores Nodes or VolumeAttachments ([restore_controller.go](https://github.com/vmware-tanzu/velero/blob/v1.18.4/pkg/controller/restore_controller.go#L66-L95)).
5. Controllers that act outside the cluster run in the clone at once: give them the clone's own credentials and identity, such as another external-dns owner ID, or leave them out of the restore.

### Stuck upgrade

1. `status.kubernetes.upgrade.step` says the step, `Progressing`'s message what failed; the upgrade resumes when the cause is gone.
2. `Rehearsal` step failing: `Rehearsed`'s message says what the copy of the API server at the next minor found ([rehearse-a-minor-step](decisions/rehearse-a-minor-step.md)).
   A gate or a flag the next minor removed, `APIServerFailed` with kube-apiserver's own message, is fixed in `spec`, and the rehearsal runs again at once at the new generation; any other verdict runs again at a 10-minute mark from `Rehearsed`'s `lastTransitionTime` once its last run ended, every 20 minutes for a copy that runs to its deadline, `ObjectsControlledElsewhere` every minute and `Refused` up to 16 minutes 40 seconds apart ([rehearse-a-minor-step](decisions/rehearse-a-minor-step.md)).
   `CopyFailed` quotes the pod's last reason: an image the node cannot pull, a pod that is not scheduled, or a snapshot the members' NetworkPolicy or the copy's own does not admit yet, a lookup of the etcd client Service that needs DNS over TCP among them; or, for a copy that gave no verdict within 15 minutes, as one on a node that is gone, the sweep's last failed read; a copy its node ended, by an eviction, or one of whose containers, its etcd among them, it ended at its memory limit, is `CopyFailed` too, and runs again.
   A rehearsal that stops a tenant wrongly is turned off for the whole operator with `fleet.maxConcurrentRehearsals: 0` for the length of that tenant's step: the step then goes to its `Backup`, and `Progressing` says no rehearsal ran.
3. `Backup` step failing: the `Ready` message of the `Backup` `<cp>-pre-upgrade-v<minor>-<ControlPlane UID>`.
   A failed `Backup` is final: delete it, and Lifecycle takes it again once it is gone with its partial copy.
   One that failed because its source's store moved is held by `CopyDeleted` `StoreMoved`, since its class no longer names the store the copy is in, and the upgrade waits: point the class back at that store, or set `lodia.io/keep-snapshots: "true"` on the `Backup` to keep the copy.
   A class without a backup store skips it, and `Progressing`'s message says so.
   A step whose rehearsal passed waits here, its `Backup` `Completed`, while a failure named elsewhere stands, and `Progressing` names it; a fix in `spec` is rehearsed again first, and the target then moves on the `Backup` taken before the wait: if that took long, confirm and delete the `Backup` first ([Delete a Backup](#delete-a-backup)), so that the upgrade starts from a fresh one.
4. API server step failing: what a rehearsal does not reach, a webhook of the tenant that refuses the next minor's start writes among them, or a removed flag or feature gate while rehearsals are off; fix the cause, the step retries.
5. In-tenant step failing: an object the tenant refuses, named in `AddonsApplied`; the addons' pods roll on the owner's nodes afterwards, and an image they cannot pull (air gap, registry mirror missing) shows in `AddonsAvailable`, not here.
6. `MaintenanceFailed`: a new operator revision the tenant failed in its slot of the fleet, `Progressing`'s message saying what; the tenant keeps the slot, through an edit of its spec or a pause, and takes the next release at once, and the slot is free once the cause is gone and `Ready` has been True for the settling time.
7. Rollback of a minor: create a new `ControlPlane` with `restoreFrom` the `Backup` `<cp>-pre-upgrade-v<minor>-<ControlPlane UID>` and the old `spec.version`; it replaces the cluster, so [delete](#delete-a-cluster) the old one, or create the new one `Released` once the old one is gone ([restore-replaces-the-source](decisions/restore-replaces-the-source.md)).
   A downgrade in place is not supported by Kubernetes.

Pre-upgrade `Backup`s have no owner, so they outlive their `ControlPlane`, one per minor per tenant, and deleting them, which deletes their copies, is the owner's ([restore-replaces-the-source](decisions/restore-replaces-the-source.md)).

### Forced CA rotation

A `CredentialRotation` of the client CA replaces it ([field reference](api/controlplane.md#credentialrotation), [example](api/examples/credentialrotation.yaml)), and one with `credential: KubeconfigRequestCA` replaces the request CA, below; the other CAs' rotations are not built ([roadmap](roadmap.md)).
The `Ready` of a rotation of the client CA reads `Preparing` while the new CA is staged and trusted and Lodia's kubeconfigs move to it, `Prepared` with `status.distrustTime` while both CAs are trusted, `Completing` once the old one is off the record of `<cp>-cakey-client` and until it has left `<cp>-client-ca`, the API server has rolled and the tenant's `extension-apiserver-authentication` holds the bundle alone, and `Completed` at the end.
Lowering `gracePeriodSeconds` hurries it; the old CA leaves no sooner than fifteen minutes after PKI last wrote one of its kubeconfigs, each verifying under the new CA, so with no grace a rotation takes about half an hour.
Deleting the object changes nothing: the rotation runs to the end it last asked for, from PKI's Secrets, and a finished object is a record to delete.
While the `ControlPlane` is paused the rotation waits where it stands, and reads `Paused`.
Never delete `<cp>-cakey-client-next`: PKI deletes it at the end of the promotion.
Deleted by hand after the promotion's first write, while `<cp>-cakey-client` already holds `replaced.crt` beside it, it leaves `<cp>-kubelet-signer` with a signer the new CA did not sign: PKI stages a new signer under the new CA, `CertificatesReady` reads `Issuing` until it is written, and nothing certifies the old signers, so with `Keep` too their nodes keep working while the old CA stays and are refused once it leaves, as with `Revoke` below, the hold's step included.

- **A kubeconfig or client certificate leaked**, an admin kubeconfig or the certificate of the controller manager, the scheduler, konnectivity-server or Lodia: rotate the client CA with `gracePeriodSeconds: 0`.
  Every kubeconfig Lodia writes is issued again under the new CA, the old CA leaves the bundle, and the API server rolls for it, which ends every stream the leaked certificate opened.
  With `kubeletCertificates: Keep`, or none, the nodes keep working: each kubelet signer of the old CA is certified by the new one until thirty days, an hour and five minutes after the promotion, or until the signer's own end if that is sooner, so a node's certificate works until its kubelet renews under the new signer.
- **A kubelet signer leaked:** rotate the client CA with `kubeletCertificates: Revoke` and `gracePeriodSeconds: 0`, which certifies nothing: the old signers stay in the bundle while the old CA does, and leave with it at `status.distrustTime`.
  A signer in the bundle is a trust anchor of its own, so until then the leaked key signs any client certificate the API server takes ([staged-credential-rotation](decisions/staged-credential-rotation.md)), whose organizations are its groups, `system:masters` included ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L289-L305)); with no grace the old CA still waits the fifteen minutes Lodia's own clients need to move to the new one after the promotion, and no longer.
  From then on every node whose certificate one of them signed is refused until that certificate expires: a kubelet hands its certificate to its client while it has not expired ([certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L392-L400), [L553-L558](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L553-L558), [server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubelet/app/server.go#L1150-L1159)), and a kubelet that restarts keeps its kubeconfig while the certificate in it has not expired ([bootstrap.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L74-L87), [L264-L271](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L264-L271)).
  Once it has expired, a kubelet restarted since its join needs at its next start the bootstrap kubeconfig ([L89-L92](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L89-L92)) that `kubeadm join` deletes ([kubelet.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/cmd/phases/join/kubelet.go#L255-L259)), so its node stays cut until it joins again.
  A kubelet not restarted since its join keeps in memory the bootstrap kubeconfig it started with and asks with the join token in it ([L89-L102](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/certificate/bootstrap/bootstrap.go#L89-L102), [server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubelet/app/server.go#L1150-L1159), [certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L553-L558)), so its node comes back by itself while that token is valid, as one made with `--ttl 0` stays ([token.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/cmd/options/token.go#L60-L65)), once that request is approved and signed before the kubelet exits, as step 3 of [nodes cut off](#nodes-cut-off-from-the-control-plane) has it for any expired certificate.
  Each such node joins again by a new token, `kubeadm token create --print-join-command --kubeconfig admin.kubeconfig`, then `kubeadm reset` and the printed `kubeadm join` on the node; a node whose kubelet renewed under the new signer, which signs from the promotion on, is not cut.
  While those nodes are the share of the nodes that count that `health.nodeLeaseFailureFraction` sets, 60% by default, Health holds the controller manager, which signs the certificates of the nodes that join, and the hold has no end of its own while they are silent ([controller-manager-hold](decisions/controller-manager-hold.md)): set `spec.health.holdControllerManager: false` on the `ControlPlane` before the old CA leaves, and back once the nodes have joined.
  The object's message says so from `Prepared` on, and `CertificatesReady`'s message while no object drives the rotation.
- **The client CA's key is lost, or the client CA expired:** rotate it as above once `<cp>-client-ca` is stored, bringing the bundle back first where it is gone ([the runbook](#a-ca-key-or-a-tenants-key-is-lost)).
  A CA whose key alone is lost keeps its nodes, by its certificate on the record and `Keep`.
  Of an expired CA nothing is kept: every node was refused once its certificate ended with the CA, and joins again; the rotation has no `Prepared`, going from `Preparing` to `Completing` at its promotion, after which Health, reading the tenant again with Lodia's new kubeconfig, holds the controller manager while those nodes are silent, so set `spec.health.holdControllerManager: false` before the promotion, and back once the nodes have joined, as the object's message says from `Preparing` on: from the promotion `<cp>-cakey-client` carries `rotation-kubelet-certificates: Revoke`, since no old signer is kept, and the object reads as a rotation that revokes.
- **A `KubeconfigRequest` kubeconfig leaked, or the request CA's key:** rotate the request CA, `credential: KubeconfigRequestCA` with `gracePeriodSeconds: 0` and no `kubeletCertificates`, which touches no node and no kubeconfig Lodia writes.
  Its `Ready` reads `Preparing` while the new request CA is written and until `<cp>-client-ca` holds it, `Prepared` with `status.distrustTime` while the old request CAs are trusted beside it, which no grace skips, `Completing` once the time on `<cp>-cakey-kubeconfig-requests` has come and until every request CA issued before the new one has left the bundle and that Secret's record, the API server has rolled and the tenant's `extension-apiserver-authentication` holds the bundle alone, and `Completed` at the end.
  The old request CAs leave `<cp>-client-ca` at PKI's first write once the time recorded on `<cp>-cakey-kubeconfig-requests` has come and the client CA can sign, and every `KubeconfigRequest` certificate signed before the start is refused once the API servers have loaded the bundle without them, about a minute later: the kubelet updates the mounted Secret within its sync period, a minute by default, plus the watch's delay ([secret.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/configuration/secret.md?plain=1#L538-L553), [defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubelet/apis/config/v1beta1/defaults.go#L76-L77)), and the API server reloads the file at once ([dynamic_cafile_content.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_cafile_content.go#L207-L220)).
  The roll that follows ends every stream one of them opened, and a new request is signed by the new request CA once the bundle holds it.
  The grace is a day at most, since a request CA a renewal replaces leaves the bundle a day after its successor's issuance anyway, and there is no floor: with no grace the old request CAs leave in the pass after the start, and after a grace lowered to 0 under way, or a take-over by an object with none, in the pass after the one that records that time on `<cp>-cakey-kubeconfig-requests`, PKI deciding the end from the time that Secret held when it read it; `Completed` follows the roll and the check of the tenant's ConfigMap five minutes after the stamp.
  While the client CA cannot be read or has expired PKI writes no request CA and adds none to the bundle or drops one from it, and the object reads `WaitingForCertificates` at whatever stage, its old request CAs leaving at PKI's first write after the client CA can sign; a lost or unreadable `<cp>-cakey-kubeconfig-requests` is replaced at once by a CA no rotation made, which ends the rotation: its object reads `RecordLost`, the request CAs it was to end leave at their day, a day after its start at the latest, and a new object ends them sooner; while PKI can write no request CA, the client CA unable to sign or the kubelet signer lost beside a lost bundle, nothing replaces it until it can, and a copy naming the UID in the object's `lodia.io/decided-uid` put back carries the rotation on, dropping any replacement written since.
- **A tunnel client certificate leaked:** rotate the tunnel CA, which also restarts the sidecars to cut the sessions already open ([staged-credential-rotation](decisions/staged-credential-rotation.md)); not built.
- **The cluster CA key leaked or the CA expires:** rotate the trust anchor, not built.
  Start it, add the new bundle to every node (`/etc/kubernetes/pki/ca.crt` and the certificate authority in `/etc/kubernetes/kubelet.conf`), complete it.
  Between start and complete both CAs are trusted; completing before the nodes have the bundle cuts off every node that trusts only the old CA.

### Nodes cut off from the control plane

1. Confirm: `ControllerManagerHeld=True`, reason `NodesSilent`; `status.health.controllerManagerHold` says since when and how many nodes are silent.
   Workloads on the nodes keep running; the tenant's controllers do not (no new ReplicaSets, no node IPAM) until the hold ends.
2. Find the broken path: the Gateway listener and routes, DNS of the API hostname, the network between the nodes and the Gateway.
   Kubelets log their failed lease renewals.
3. When the nodes reach the API again, Health releases the lease two minutes later and the controller manager starts afresh; no node was tainted, no pod evicted.
   A node whose kubelet client certificate expired during the cut does not come back this way, since the controller manager that signs a new one is the one held.
   A kubelet renews at 70 to 90% of its certificate's lifetime, so a cut longer than a tenth of it, 3 days of the 30 without a shorter `cluster-signing-duration`, can expire the certificate of a node whose renewal fell due in the cut ([Approving kubelet client certificates](#approving-kubelet-client-certificates)).
   Such a node stays silent, so while those nodes are at least the share of the nodes that count that `health.nodeLeaseFailureFraction` sets, 60% by default, the hold has no end of its own: `spec.health.holdControllerManager: false` (step 4) releases it.
   The node can then ask for a new certificate only with a bootstrap credential, and comes back once that request is approved and signed: a kubelet still running since it bootstrapped asks with the token it bootstrapped with while that token works and the kubelet runs, and a restart drops that token unless its bootstrap kubeconfig is still on disk, which `kubeadm join` deletes; any other kubelet needs a bootstrap kubeconfig whose token still works at its next start ([Approving kubelet client certificates](#approving-kubelet-client-certificates)).
4. If the nodes really are gone (a site lost for good), turn the hold off with `spec.health.holdControllerManager: false`, so the controller manager can mark them and move their pods to the nodes that remain ([controller-manager-hold](decisions/controller-manager-hold.md)).

### Operator down

Tenants keep running: their pods, their certificates (valid for a year) and their etcds do not depend on Lodia being up.
The one limit is in `gateway` mode: the tunnel's client certificate has 30 days after its renewal time while the operator is down, the `ControlPlane` is paused, or PKI is stopped by a Secret another owner keeps, by one a restored `ControlPlane` does not control (`SecretsExist`), by an earlier failed write, or by a lost or expired tunnel CA; then every pod of that tenant loses its API.
Changes to `ControlPlane` objects are accepted by the API (no webhooks) and applied when Lodia is back.
Renewal and backups pause; the [`LodiaOperatorDown`](#lodiaoperatordown) alert fires first.

## Scraping a tenant's etcd

Lodia's own metrics come from the operator ([scraping it](README.md#scraping-the-operator)); scraping a tenant's components is the platform's choice.
The members' NetworkPolicy, `<cp>-etcd`, admits only what dials them ([A tenant namespace](README.md#a-tenant-namespace)), and policies add up ([network policies](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/services-networking/network-policies.md#L75-L78)), so a platform that scrapes the members admits its scraper with a policy of its own, here a Prometheus of prometheus-operator, by the label it gives its pods ([operator.go](https://github.com/prometheus-operator/prometheus-operator/blob/v0.94.2/pkg/prometheus/server/operator.go#L1698-L1706)):

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: <cp>-etcd-metrics
  namespace: <the ControlPlane's namespace>
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/managed-by: etcd-druid
      app.kubernetes.io/part-of: <cp>-etcd
      app.kubernetes.io/name: <cp>-etcd
  policyTypes: [Ingress]
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: <the Prometheus's namespace>
          podSelector:
            matchLabels:
              app.kubernetes.io/name: prometheus
      ports:
        - port: 2379
        - port: 8080
```

Before applying it, weigh both ports ([metrics-are-part-of-the-api](decisions/metrics-are-part-of-the-api.md#decision)):

- etcd serves its metrics on the client port alone, behind client certificates, and Lodia turns on no etcd authentication, so the certificate a scraper needs reads every key of the tenant;
- the backup-restore sidecar serves `/metrics` on 8080 beside the endpoints that take snapshots and start initialization, which the policy opens to the scraper too.

## Alerts shipped in the chart

The chart's PrometheusRule, behind `metrics.rules.enabled` and off by default ([what the Prometheus needs](README.md#alerting-on-the-operator)), holds the rules of [`charts/lodia/files/rules/lodia.yaml`](../charts/lodia/files/rules/lodia.yaml), on the metrics of [metrics-are-part-of-the-api](decisions/metrics-are-part-of-the-api.md) and controller-runtime's; [`test/rules/lodia_test.yaml`](../test/rules/lodia_test.yaml) tests each on both sides of what it reads.
`critical` is a tenant's API, its etcd or its nodes' link down, a tenant's whole cluster lost, or nothing reconciling; `warning` waits for working hours.
Every alert on a tenant leaves out a `ControlPlane` being deleted, but `LodiaControlPlaneDeletionStuck`, and every alert on its conditions or counts leaves out a paused one, whose conditions and counts stand as they were.
Every alert keeps firing for 4 minutes after its condition ends, so that it outlasts the failovers of a `helm upgrade` of Lodia, which move every series to the other pod; an alert still pending at a failover starts its wait again.

### LodiaOperatorDown

Critical, after 5 minutes without a replica that leads: `leader_election_master_status{name="lodia.io"}` is 1 in the leader alone, so no replica scraped fires it too.
Look first at `up{job="lodia"}` and the Lease `lodia.io`: a holder whose `renewTime` moves leads and reconciles, so `up` 0 for its pod is a scrape that fails, whose last error Prometheus shows on the target, and no `up` for its pod is a target Prometheus does not have, since it writes `up` at each scrape of a target ([scrape.go](https://github.com/prometheus/prometheus/blob/v3.15.1/scrape/scrape.go#L2297-L2310)): it selects no ServiceMonitor `<release>`, that ServiceMonitor's selector misses the Service `<release>-metrics`, the Service leaves the pod out ([what scraping needs](README.md#scraping-the-operator)), or, under `arbitraryFSAccessThroughSMs.deny`, prometheus-operator rejects the ServiceMonitor for its `bearerTokenFile` ([resource_selector.go](https://github.com/prometheus-operator/prometheus-operator/blob/v0.94.2/pkg/prometheus/resource_selector.go#L273-L277)) and records a `Warning` event `InvalidConfiguration` on it ([resource_selector.go](https://github.com/prometheus-operator/prometheus-operator/blob/v0.94.2/pkg/prometheus/resource_selector.go#L155)), which `metrics.serviceMonitor.scrapeClass` avoids.
Otherwise no replica leads: nothing is reconciled, and tenants keep running ([operator down](#operator-down)); look at the operator's pods in the release namespace, their logs and events, and the Lease's last holder.

### LodiaControlPlaneNotReady

Critical, after 10 minutes of `Ready` not True, but while it reads `Deleting`, which [`LodiaControlPlaneDeletionStuck`](#lodiacontrolplanedeletionstuck) watches, `Restoring` within an hour of `Ready`'s `lastTransitionTime`, a restore its owner asked for, or while a restored `ControlPlane` is held for its release: `AwaitingRelease`, `SourceExists`, or, while `ControllersLeading` reads one of the two, `HostnameConflict`, a held restore in `gateway` mode whose source keeps the hostnames, and `WaitingForLoadBalancer`, `AddressMismatch` or `ExternalProbeFailed`, a held restore whose `endpoint.loadBalancer.host` or `endpoint.loadBalancer.konnectivity.host` its source still holds ([replace a cluster](#replace-a-cluster-from-a-backup)); a held restore that names `host` alone and waits for the address its source's konnectivity load balancer holds is not built, so `ControllersLeading` reads neither, and it fires.
A restore reads `Restoring` until it is recorded, after the cleanup and a full snapshot of the cleaned data ([reasons](api/controlplane.md#conditions-and-their-reasons)), so one that never ends fires 70 minutes after `Ready` turned False.
A restore fires on `WaitingForBackup`, and on `RestoreFailed`, which PKI reads for a `Backup` that will never give its keys.
In `gateway` mode, a restore whose source keeps the hostnames reads `HostnameConflict` from its start, since `RoutesReady` comes first in `Ready`, while `ControllersLeading` reads `WaitingForAccess` until `AccessReady` is True, so it fires unless its hold is written within 10 minutes.
A held restore whose certificates, etcd or endpoint fail with any other reason reads that failure in `Ready`, and fires.
`Ready`'s reason and message name the first input that is not True: its row in [what breaks](#what-breaks-and-how-it-shows).
A refusal over a tenant that serves leaves `Ready` True with the refusal's reason and fires [`LodiaUpgradeFailed`](#lodiaupgradefailed) instead; a first creation refused, or a refusal while the tenant does not serve, leaves `Ready` False, and fires.
A hibernated tenant joins the exceptions with hibernation, in phase 3.

### LodiaControlPlaneDeletionStuck

Warning, after 30 minutes of `Ready` reading `Deleting`, but for a `ControlPlane` that is paused, before its deletion or after it began: it deletes nothing until it is unpaused, `Ready`'s message says so, and `Progressing` reads `Paused`, which the alert leaves out.
Once the pause ends `Progressing` reads `Deleting`, and the alert fires 30 minutes later if `Ready` still reads `Deleting`.
The Datastore controller deletes the `Etcd` `<cp>-etcd`, waits for etcd-druid to let it go, decides whether the snapshots go, waits for every pod and Job that may still write into their prefix, deletes it, reclaims the claims and lets `<cp>-etcd-backup` go before it removes its finalizer `lodia.io/datastore` ([deletion](README.md#deletion)); `Ready`'s message carries `DatastoreReady`'s, which names the step it waits on.
Look at the `Etcd`'s finalizers and `status.lastErrors`, etcd-druid's log and Lodia's (`controller="datastore"`); for a pod or a Job the message names, at its node and its finalizers; for a store that refuses, at the refusal's code in the message, and [Delete a cluster](#delete-a-cluster) for the ways out, `lodia.io/keep-snapshots: "true"` among them.
An `Etcd` whose store someone edited by hand to a value its class would refuse, an endpoint or the class annotation holding a control character, U+FFFE or U+FFFF, fails every status apply, which Lodia's log names, and holds the deletion until the edit is undone (`kubectl edit etcd <cp>-etcd`).
Then the garbage collector deletes what the `ControlPlane` owns, and an object of its namespace left with a `deletionTimestamp` names the finalizer it waits for.
Once `lodia.io/datastore` is gone, whoever removed it, `Ready`'s message says so and names the finalizers that remain on the `ControlPlane`: `foregroundDeletion` while the garbage collector deletes what it owns ([foreground deletion](https://kubernetes.io/docs/concepts/architecture/garbage-collection/#foreground-deletion)), and any other is a person's or another controller's to remove.

### LodiaRedundancyLost

Warning, after 15 minutes of a component with at least one ready replica and fewer than it runs, or of an etcd with a quorum of members ready and fewer than it has: the control plane serves, and one more loss is an outage, which `LodiaControlPlaneNotReady` names.
Look at the component's pods or the member's, and their nodes; a replica that stays `Pending` and a member that does not come back after a roll have their rows in [what breaks](#what-breaks-and-how-it-shows).

### LodiaRolloutStuck

Warning, after an hour of a roll that does not finish while the tenant holds no slot and runs no upgrade, which [`LodiaMaintenanceSlotHeldLong`](#lodiamaintenanceslotheldlong) and [`LodiaUpgradeStalled`](#lodiaupgradestalled) watch: `APIServerReady` reads `ProgressDeadlineExceeded`, or `status.datastore.updatedReplicas` is absent or below `readyReplicas`, or `Progressing` reads `RollingOut` or `LatestGenerationNotObserved`, the two read as one, since an owner's edit during a roll turns the first into the second.
Until it finishes, the replicas and members it has not reached run on the certificates they started with.
Look at the events of the Deployment `APIServerReady`'s message names, or of the StatefulSet `<cp>-etcd`; an absent `updatedReplicas` means etcd-druid does not report the `Etcd`: its `status.lastErrors` and etcd-druid's log.
A change of ServiceAccount issuer, `Progressing` naming `a change of ServiceAccount issuer is under way`, waits until no pod of an older template of the API server is left, a terminating one included, which `APIServerReady`'s message counts: a pod stuck terminating on a node that is gone keeps it waiting, and with it the grants of `AccessReady` and Tenant for every later edit of the tenant; mark the node that is gone with the taint `node.kubernetes.io/out-of-service`, so that its pods are deleted ([non-graceful node shutdown](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/#non-graceful-node-shutdown)), or delete the pod with no grace period once the node is known to be down.
Workloads counts the replicas of the API server's Deployment it controls and nothing else: when a person deletes that Deployment during a step, the garbage collector deletes its pods in the background ([garbage collection](https://kubernetes.io/docs/concepts/architecture/garbage-collection/#background-deletion)) and the Deployment Workloads makes again adopts none of them, since a Deployment adopts only a ReplicaSet that no other controller owns ([controller_ref_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/controller_ref_manager.go#L69-L75)), so the step can go on while they still serve, and they refuse tokens of an issuer they do not accept until they are gone; Lodia does not guard the objects it owns against such a deletion, so a person who deletes the Deployment during a step also deletes its leftover pods.

### LodiaCertificateExpiring

Warning, after an hour of `status.credentials.notAfter`, the earliest expiry among the certificates PKI writes, its CAs included, within 14 days, a paused tenant included, since PKI renews nothing while it is paused.
Renewal failed, which `CertificatesReady` names; or a CA that PKI does not renew is in its last 14 days, which `CertificatesReady` does not name until it has expired and [`LodiaCAExpiring`](#lodiacaexpiring) has named for a year: for the client CA a [rotation](#forced-ca-rotation) mends it, the other CAs' rotations are not built ([roadmap](roadmap.md)); or the tenant is paused: unpause it.

### LodiaCAExpiring

Warning, after an hour of `CAValidityAcceptable=False`: a CA is in its last year, named in the message with when it expires.
For the client CA a [rotation](#forced-ca-rotation) mends it; the other CAs' rotations are not built ([roadmap](roadmap.md)).

### LodiaBackupStale

Warning, after 5 minutes of `BackupReady` reading `BackupFailed`, which etcd-druid reports once the last delta snapshot is three delta snapshot periods old ([check_backup_ready.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/health/condition/check_backup_ready.go#L101-L120)), or `Unknown` for more than three periods since its last transition, as a store that never worked reads: 20 minutes after the last snapshot at the class's default period.
A class without a backup store (`NoBackupStore`), an `Etcd` whose store its status cannot hold (`StoreUnsupported`) and a class whose `deltaSnapshotPeriodSeconds` is 0, which takes no delta snapshots, never fire it.
Look at the backup sidecar's log in the etcd's pods and at the class's bucket credentials; etcd-druid's message is in the condition.

### LodiaEtcdSpaceNearQuota

Warning, after 15 minutes of the etcd's largest member database above 80% of its quota: compaction does not keep up, or the tenant writes too much.
Act before the quota: the [space quota](#etcd-space-quota) runbook.

### LodiaEtcdNoLeader

Critical, on two samples in a row, a minute apart, in which no quorum of the etcd's voting members names one leader; one sample never fires it, and a new or restored etcd is sampled only once it has formed.
The tenant's API cannot write: the [lost quorum](#lost-etcd-quorum) runbook, and the network between the members inside the management cluster.

### LodiaEtcdAlarm

Critical, on an alarm armed in two samples in a row.
`NOSPACE`: API calls fail with `etcdserver: mvcc: database space exceeded` until the alarm is disarmed: the [space quota](#etcd-space-quota) runbook.
`CORRUPT`, armed when two members' hashes of one revision differ ([corrupt.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/corrupt.go#L184-L273)), fails every write ([corrupt.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/corrupt.go#L432-L464)) while reads still answer ([v3_server.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/v3_server.go#L131)): [restore](#restore-a-tenant-from-backup) the tenant.
etcd compares those hashes only when its config turns a check on ([server.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/server.go#L2670-L2700)), and etcd-druid's config turns none on ([etcdconfig.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/configmap/etcdconfig.go#L42-L64)), so it does not arm on Lodia's etcds today.

### LodiaEtcdMemberRestored

Warning, for 24 hours after `status.memberRestore.detectionTime` and 4 minutes more, a paused tenant included, from the first scrape after the record of a member of the tenant's etcd that etcd-backup-restore restored from the store's snapshots (`from: Snapshots`), which `DatastoreReady` reports as `MemberRestored` until the roll is done ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md)).
The member lost the writes etcd acknowledged after the last delta snapshot: at most about two of the class's `deltaSnapshotPeriodSeconds` before the loss while `BackupReady` was True, since etcd-druid reads it True only while the delta snapshot Lease was renewed within two periods ([check_backup_ready.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/health/condition/check_backup_ready.go#L91-L98)), and more while it was not.
The last `Applying first delta snapshot` or `Applying delta snapshot` line of the restored pod's `backup-restore` log names the last delta snapshot applied, `Incr-<first revision>-<last revision>-<unix time>` ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/restorer/restorer.go#L428), [restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/restorer/restorer.go#L481), [snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/snapstore.go#L119-L121)).
What those writes started outside etcd stays without the object that asked for it, such as a volume a provisioner created or a load balancer a cloud controller made, as OpenShift's restore documentation describes for storage ([dr-scenario-cluster-state-issues.adoc](https://github.com/openshift/openshift-docs/blob/0ad55b22ddf5a7a7311e2521acbf6d3a65563c71/modules/dr-scenario-cluster-state-issues.adoc#L12-L20)).
Lodia rolls the API server, then the controller manager and the scheduler, at once, on a held tenant too, but not while the tenant is paused: step 4 of [Lost etcd quorum](#lost-etcd-quorum) checks that the record came and the roll finished, and says how to roll by hand.
Tell the tenant's owner what was lost and when: the tenant's own controllers and kubelets keep what they held until they restart, which no roll of Lodia's reaches.
The record stays in `status.memberRestore` until the next one, and the `Warning` event `MemberRestored` for the management cluster's `--event-ttl`, an hour by default ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controlplane/apiserver/options/options.go#L129)).
A record of a later restore restarts the 24 hours; one of an empty start replaces the series, so this alert ends 4 minutes later and [`LodiaEtcdMemberStartedEmpty`](#lodiaetcdmemberstartedempty) fires.

### LodiaEtcdMemberStartedEmpty

Critical, for 24 hours after `status.memberRestore.detectionTime` and 4 minutes more, a paused tenant included, from the first scrape after the record of a member of the tenant's etcd that started empty (`from: Empty`): a class without a backup store, or a store without a snapshot, when the member lost its data, so every write is lost and the tenant's cluster starts again from nothing.
Lodia rolls the API server, then the controller manager and the scheduler, as for [`LodiaEtcdMemberRestored`](#lodiaetcdmemberrestored), with the same checks and the same hand roll; the tenant's owner recreates what the cluster held, and its nodes join again.
A record of a later restore from snapshots replaces the series, so this alert ends 4 minutes later and `LodiaEtcdMemberRestored` fires.

### LodiaControllerManagerHeld

Critical, after 15 minutes of `ControllerManagerHeld=True`: most nodes cannot reach the control plane, and the tenant's workloads run while its controllers wait: the [nodes cut off](#nodes-cut-off-from-the-control-plane) runbook.

### LodiaControllerManagerHoldBlocked

Critical, after a minute of `ControllerManagerHeld` reading `HoldBlocked`: most nodes are silent and Lodia cannot hold the controller manager, so nothing stops the evictions the hold exists for ([controller-manager-hold](decisions/controller-manager-hold.md)).
Mend the nodes' path, as for [nodes cut off](#nodes-cut-off-from-the-control-plane), and what the message names: its row in [what breaks](#what-breaks-and-how-it-shows).

### LodiaUpgradeFailed

Warning, at once, on `Progressing=False` with `Failed` or `MaintenanceFailed`: the [stuck upgrade](#stuck-upgrade) runbook.
`Failed` also stands while a condition `Ready` is built from reports a refusal, `Refused`, `ObjectsControlledElsewhere`, `AuthenticationInvalid`, `SecretNotFound` or `RefusedBeforeHold`, on a tenant at rest too, which stays `Ready` True with that reason while it serves and fires no [`LodiaControlPlaneNotReady`](#lodiacontrolplanenotready): the refusal's row in [what breaks](#what-breaks-and-how-it-shows).
On a tenant a new release holds, a refusal the held renderer's dry run of the grant's writes finds, or one it meets itself, under its own reason, keeps the release waiting until its cause is gone, and `Progressing` names it before a `RefusedBeforeHold`; `RefusedBeforeHold`, a write no dry run can try, waits for the release's grant in the window and a slot, which tries it: from the grant `Progressing` reads `MaintenanceFailed` until the writer's first pass ends the refusal, or keeps reading it, the change failed in its slot, while the refusal stands.

### LodiaUpgradeStalled

Warning, once `status.kubernetes.upgrade.startTime` is more than 2 hours ago, whatever its step, while `Progressing` reads neither `Failed`, `MaintenanceFailed` nor `Paused`.
An upgrade that neither ends nor fails waits on its `Rehearsal` step for a place, `Rehearsed` `RehearsalLimit` while `fleet.maxConcurrentRehearsals` copies run, on its `Backup` step, a `Backup` `Snapshotting` behind a full etcd for one, or on Tenant: `status.kubernetes.upgrade.step` and the [stuck upgrade](#stuck-upgrade) runbook.

### LodiaMaintenanceHalted

Warning, after 15 minutes of as many tenants as `fleet.maxConcurrentRollouts` holding a slot of the fleet, `status.maintenance.slotAcquireTime`, with a reason other than `Maintaining` and `TimeZoneUnsupported`, whose changes roll or settle.
`MaintenanceFailed` and `Paused` free nothing without a person, and `Unsupported` holds its slot for good over a failed change, so changes Lodia starts are halted across the fleet.
The [stuck upgrade](#stuck-upgrade) runbook for each tenant that holds a slot.

### LodiaMaintenanceSlotHeldLong

Warning, once a tenant's slot was taken more than an hour ago, a paused tenant included, but for `MaintenanceFailed`, which [`LodiaUpgradeFailed`](#lodiaupgradefailed) names.
A change Lodia started neither finishes nor fails: a tenant API that stops answering mid-rollout, or a Tenant that waits after the grant on a cause the grant did not remove, stays `Maintaining` with its slot ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md#decision)).
Look at `Progressing`'s message and the conditions it names.
A change of ServiceAccount issuer keeps the slot through both of its rollouts and the gap between them, and a pod of the API server stuck terminating keeps it longer: the remedy is [`LodiaRolloutStuck`](#lodiarolloutstuck)'s.

### LodiaReconcileErrors

Warning, after 15 minutes of a controller's reconcile errors above 5% of its reconciles, both over 15 minutes: its errors are in Lodia's log (`controller="<name>"`), never in a condition, but for an object store's failures, a network error, throttling or a 5xx while a deletion deletes snapshots, which count as errors and are also in the messages of `DatastoreReady` and `Ready`, or, while a `Backup`'s deletion deletes its copy (`controller="backup"`), in its `CopyDeleted`.

### LodiaHealthSamplingLate

Warning, once a pass of `health-nodes` started more than 10 seconds after its due time in the last 10 minutes: the hold's margin keeps 10 seconds for a delay in Health's queue, and a longer one can let the tenant's controller manager mark a silent node before the hold makes it exit ([controller-manager-hold](decisions/controller-manager-hold.md)).
Look at the operator's CPU and its throttling, and at `controller_runtime_active_workers{controller="health-nodes"}` against `controller_runtime_max_concurrent_reconciles`.

### LodiaKubernetesEndOfSupport

Warning, once the end-of-support date of the minor of `status.kubernetes.version` has been within 30 days, or past, for an hour, a paused tenant included.
The date is the version table's, the end of life that [kubernetes.io/releases](https://kubernetes.io/releases/) gives the minor, and `Progressing`'s message names it from 60 days before it.
Set `spec.version` to a patch of the next minor ([upgrades](README.md#upgrades-and-windows)); Lodia forces no upgrade at the date ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md)).
A tenant that reports no version, or one whose minor the table lacks, has no series and never fires it.

## Sizing a management cluster

What one tenant takes of a node, counted from what Lodia and etcd-druid render, at the defaults of `defaults.resources` ([Memory limits](#memory-limits)); what a running control plane uses is in [Capacity](#capacity), and what the operator and the fleet ask of the management API server in [Scale](#scale).

### What a tenant takes

| pod | without / with `highAvailability` | CPU request | memory request |
|---|---|---:|---:|
| API server | 1 / 2, or `apiServer.replicas` | 130m | 304Mi |
| controller manager | 1 / 2 | 50m | 64Mi |
| scheduler | 1 / 2 | 20m | 32Mi |
| etcd member | 1 / 3 | 100m | 256Mi |
| the tenant | 4 / 9 pods | 300m / 700m | 656Mi / 1,568Mi |

A pod's request is the sum of its containers and native sidecars, or its init containers' where that is higher ([sidecar-containers.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/workloads/pods/sidecar-containers.md?plain=1#L140-L158)): the API server's is `kube-apiserver`'s with its sidecars `konnectivity-server` and `lodia-signer`, and `lodia-tunnel`'s 10m and 32Mi more in `gateway` mode, while `konnectivity-gate`, which runs before `kube-apiserver` starts, asks for less; an etcd member's is `etcd`'s and `etcd-backup-restore`'s ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/statefulset/builder.go#L172-L178)).
Without `highAvailability` nothing spreads a tenant's pods, so its four may share a node.
With it each component spreads over as many nodes as it has replicas and the etcd over three ([how they spread](README.md#a-tenant-namespace)), so a node holds at most one pod of each component of a tenant, 300m and 656Mi, and the tenant needs three nodes.

The pods that come and go:
- a Deployment's roll starts as many new pods as it has replicas before an old one goes, `maxSurge: 100%` and `maxUnavailable: 0`, so a rolling tenant holds up to twice its Deployments' pods and requests until the new ones are ready; changes Lodia starts roll at most `fleet.maxConcurrentRollouts` tenants at once, 5 by default, and an owner's edit rolls its tenant at once;
- an etcd roll adds none: the StatefulSet deletes a member before it creates its replacement, with `MaxUnavailableStatefulSet` off, as before 1.37 ([stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_set_control.go#L748-L760)), and on 1.37's path ([#L863-L894](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/statefulset/stateful_set_control.go#L863-L894));
- etcd-druid's compaction Job, one pod for a tenant whose class has a store, once the revisions since the last full snapshot reach its `eventsThreshold`, 1,000,000 in etcd-druid's chart, for up to 3 hours ([values.yaml](https://github.com/gardener/etcd-druid/blob/v0.39.2/charts/values.yaml#L67-L72), [reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/compaction/reconciler.go#L425-L436)): it requests 600m and 3Gi with no limit and restores the snapshots into an `emptyDir` on the node's disk ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/compaction/reconciler.go#L62-L65), [#L761-L769](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/compaction/reconciler.go#L761-L769));
- etcd-druid's copy Job, one pod for each `Backup`'s copy and each restore, which requests nothing and mounts Secrets alone ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdcopybackupstask/reconciler.go#L325-L356));
- a minor step's rehearsal, one pod beside the API server for a minute or so, 160m and 400Mi, with an `emptyDir` of up to twice the class's quota ([Capacity](#capacity)), at most `fleet.maxConcurrentRehearsals` across the fleet, 5 by default;
- no snapshot is a pod: the members' backup sidecars take them, and etcd-druid asks a sidecar for one over HTTP ([ondemandsnapshot.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdopstask/handler/ondemandsnapshot/ondemandsnapshot.go#L86-L125)).

With `apiServer.audit` each API server pod adds its copier's 20m and 16Mi, and requests 3Gi of `ephemeral-storage` for the audit files and its containers' logs on its node's disk ([Audit](#audit)).
At a fill's rate an audited replica takes about 2 to 3 GiB of its node's disk: on kind, a tenant's 100,000 creates of 10 KiB objects recorded at `Request` wrote 48.85 MiB/s of events for about 27 s, and the pod held up to about 2 GiB, at most 497 MiB of it the audit files and almost all the rest the `audit` container's own log, which the kubelet rotated only every 13 to 17 s.
Every one of these pods takes an address from its node's pod range: none runs on the host network.
Each etcd member mounts one claim, `ReadWriteOnce`, of the class's `storage.size` ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/statefulset/builder.go#L229-L254)); no other pod of a tenant mounts a claim, the Deployments, the rehearsal's copy and the Jobs mounting Secrets, ConfigMaps and `emptyDir`s alone.

### The limits that bind before memory

**The kubelet's `maxPods`**, 110 by default ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/apis/config/v1beta1/defaults.go#L193-L194)), counts every pod of the node, its DaemonSets' and the host network's included:
- EKS: the AMI sets it from the instance type, its network interfaces times their addresses less one, plus 2 for the VPC CNI's and kube-proxy's pods, which take no address; a managed node group without a custom AMI caps it at 110 below 30 vCPUs and at 250 above, in the node's user data, so another value needs a custom AMI ([choosing-instance-type.adoc](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/nodes/choosing-instance-type.adoc#L71-L89)), and an existing managed node group takes a changed value with its next AMI or launch template update ([cni-increase-ip-addresses.adoc](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/networking/cni-increase-ip-addresses.adoc#L49)); EKS Auto Mode takes the lower of 110 and the formula without the 2 ([choosing-instance-type.adoc](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/nodes/choosing-instance-type.adoc#L95-L98)).
  The formula ([eni_max_pods.go](https://github.com/awslabs/amazon-eks-ami/blob/v20261119/nodeadm/internal/kubelet/eni_max_pods.go#L77-L79)) gives 29 on an `m5.large`, 58 on an `m5.xlarge` or `m7i.xlarge`, and 234 on an `m7i.4xlarge`, capped at 110 in a managed node group ([instance-info.jsonl](https://github.com/awslabs/amazon-eks-ami/blob/v20261119/nodeadm/internal/kubelet/instance-info.jsonl#L545-L547), [#L709](https://github.com/awslabs/amazon-eks-ami/blob/v20261119/nodeadm/internal/kubelet/instance-info.jsonl#L709), [#L714](https://github.com/awslabs/amazon-eks-ami/blob/v20261119/nodeadm/internal/kubelet/instance-info.jsonl#L714)).
- GKE Standard: 110 by default, up to 512, set for a cluster or a node pool when it is created and never changed after; Autopilot chooses 8 to 256 itself ([flexible-pod-cidr](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/flexible-pod-cidr), updated 2026-12-03).
- AKS: 250 with Azure CNI Overlay, 110 with a pod subnet or kubenet, 30 with legacy Azure CNI, at most 250, set when the cluster or a node pool is created; an existing cluster takes another value only on a new node pool ([concepts-network-ip-address-planning](https://learn.microsoft.com/en-us/azure/aks/concepts-network-ip-address-planning), 2026-04-16).

**The node's pod range** gives every pod off the host network an address:
- where kube-controller-manager allocates the ranges, `--node-cidr-mask-size` gives each node an IPv4 /24 by default, 256 addresses, or an IPv6 /64 ([nodeipamcontroller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-controller-manager/app/options/nodeipamcontroller.go#L39-L41)), and a node's range never changes once set ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/validation/validation.go#L7693-L7700)), so a new mask reaches new nodes alone; the cluster's range, cut into them, bounds how many nodes there are;
- GKE gives each node a range of at least twice its maximum pods, a /24 for 110, a /23 for up to 256 and a /22 for 512, from the cluster's Pod range, whose size never changes after creation, so a /21 holds 8 nodes of 110 pods ([flexible-pod-cidr](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/flexible-pod-cidr), updated 2026-12-03); a new node pool can take an additional Pod range, discontiguous multi-Pod CIDR, which no existing node pool uses, while each node pool's per-node range stays fixed by its maximum pods ([multi-pod-cidr](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/multi-pod-cidr), updated 2026-12-03);
- EKS's VPC CNI gives pods the addresses of the instance's network interfaces, which its `maxPods` formula counts; prefix delegation assigns a Nitro instance /28 prefixes instead, from contiguous free space in its subnet, under the managed node group's cap of 110 or 250 all the same ([cni-increase-ip-addresses-procedure.adoc](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/networking/cni-increase-ip-addresses-procedure.adoc#L13-L16), [#L57](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/networking/cni-increase-ip-addresses-procedure.adoc#L57)), and AWS recommends new node groups for it rather than a roll of the existing ones ([cni-increase-ip-addresses.adoc](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/networking/cni-increase-ip-addresses.adoc#L50));
- AKS with Azure CNI Overlay gives each node a /24 of a private range, and with a pod subnet takes every pod's address from the VNet ([concepts-network-ip-address-planning](https://learn.microsoft.com/en-us/azure/aks/concepts-network-ip-address-planning), 2026-04-16).

A range of fewer addresses than `maxPods` binds before it.

**The attach limit** is how many volumes a CSI driver reports a node can attach, and the scheduler places no more there ([storage-limits.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/storage/storage-limits.md?plain=1#L64-L67)); an etcd member's claim takes one on its node, whatever its size:
- EBS, by aws-ebs-csi-driver v1.69.0: the instance type's attachments, less the root volume and the other EBS volumes the instance started with, and, where EBS volumes share attachments with network interfaces, less every network interface beyond the first ([node.go](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/v1.69.0/pkg/driver/node.go#L826-L859)), where the VPC CNI takes its pod addresses ([cni-increase-ip-addresses.adoc](https://github.com/awsdocs/amazon-eks-user-guide/blob/cecf8f2805a6cbf98b1042943260379e282b49e9/latest/ug/networking/cni-increase-ip-addresses.adoc#L17)); 32 on an `m7i.xlarge` or `m7i.4xlarge`, 64 on an `m7i.24xlarge` and 128 on an `m7i.48xlarge` ([volume_limits_table.go](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/v1.69.0/pkg/cloud/limits/volume_limits_table.go#L579-L587)), 39 on instance types before Nitro, and 27, shared, on a type the table lacks, such as every `m5` and `m6i` size but `metal` ([volume_limits.go](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/v1.69.0/pkg/cloud/limits/volume_limits.go#L77-L95)); `--volume-attach-limit` sets one for every node and `--reserved-volume-attachments` the attachments kept back ([options.go](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/v1.69.0/pkg/driver/options.go#L139-L140)).
- GCE persistent disk, by gcp-compute-persistent-disk-csi-driver v1.29.2: 127 on most machine types and 15 on `e2-micro`, `e2-small`, `e2-medium`, `f1-micro` and `g1-small`, each the documented limit less the boot disk; by vCPUs on the fourth generation, 15 on an `n4-standard-4` or `c4-standard-4` and 31 on an `n4-standard-16`; and the node label `node-restriction.kubernetes.io/gke-volume-attach-limit-override`, from 1 to 127, overrides it ([node.go](https://github.com/kubernetes-sigs/gcp-compute-persistent-disk-csi-driver/blob/v1.29.2/pkg/gce-pd-csi-driver/node.go#L117-L135), [#L929-L1012](https://github.com/kubernetes-sigs/gcp-compute-persistent-disk-csi-driver/blob/v1.29.2/pkg/gce-pd-csi-driver/node.go#L929-L1012), [constants.go](https://github.com/kubernetes-sigs/gcp-compute-persistent-disk-csi-driver/blob/v1.29.2/pkg/constants/constants.go#L149-L171)).
- Azure Disk, by azuredisk-csi-driver v1.36.3: the VM size's data disks, 16 for a size the table lacks, less `--reserved-data-disk-slot-num`, or `--volume-attach-limit` for every node ([nodeserver.go](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/nodeserver.go#L65), [#L835-L876](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/nodeserver.go#L835-L876), [#L910-L921](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/nodeserver.go#L910-L921), [azuredisk_option.go](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/azuredisk_option.go#L99-L100)): 4 on a `Standard_D2s_v5`, 8 on a `Standard_D4s_v5`, 12 on a `Standard_D4s_v6`, 16 on a `Standard_D8s_v5` and 32 from a `Standard_D16s_v5` up ([azure_dd_max_disk_count.go](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/azure_dd_max_disk_count.go#L1161), [#L1401-L1402](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/azure_dd_max_disk_count.go#L1401-L1402), [#L1567](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/azure_dd_max_disk_count.go#L1567), [#L1050](https://github.com/kubernetes-sigs/azuredisk-csi-driver/blob/v1.36.3/pkg/azuredisk/azure_dd_max_disk_count.go#L1050)).

Besides those overrides, the attach limit follows the instance type, which a node pool fixes.
A `local` volume attaches nothing, so no attach limit counts it, and binds its member to the node it is on, since the scheduler places the pod by the PersistentVolume's node affinity, and the member cannot run while that node is gone ([volumes.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/storage/volumes.md?plain=1#L646-L662), [#L693-L695](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/storage/volumes.md?plain=1#L693-L695)).

### How many tenants a node holds

A node holds as many tenants as each limit has room for, and the figures below leave the node's own pods out: take a tenant off for every four of them, and their requests off the node's allocatable CPU and memory.

| limit | a tenant without `highAvailability` | a tenant with it, on each of its nodes |
|---|---|---|
| `maxPods`, the pod range | 4 pods | at most 4 of its 9, on three nodes or more |
| the attach limit | 1 volume | 1 |
| allocatable CPU and memory | 300m and 656Mi | at most 300m and 656Mi |

| node | `maxPods` | tenants by pods | attach limit | tenants by volumes |
|---|---:|---:|---:|---:|
| the kubelet's default, GKE Standard's | 110 | 27 | | |
| EKS `m5.large` | 29 | 7, 6 less the VPC CNI's and kube-proxy's pods | 27, less the root volume and the interfaces beyond the first | at most 26 |
| EKS `m7i.xlarge` | 58 | 14 | 31 | 31 |
| EKS `m7i.4xlarge`, managed node group | 110 | 27 | 31 | 31 |
| GKE `n2-standard-4` | 110 | 27 | 127 | 127 |
| GKE `n4-standard-4` | 110 | 27 | 15 | 15 |
| AKS `Standard_D4s_v5`, Azure CNI Overlay | 250 | 62 | 8 | 8 |
| AKS `Standard_D16s_v5`, Azure CNI Overlay | 250 | 62 | 32 | 32 |

By requests, an `m7i.xlarge`'s 4 vCPUs and 16 GiB ([instance-info.jsonl](https://github.com/awslabs/amazon-eks-ami/blob/v20261119/nodeadm/internal/kubelet/instance-info.jsonl#L714)) hold 13 tenants by CPU and 24 by memory before what the node reserves and its own pods request, so CPU binds there before `maxPods`, and an `m5.large`'s 2 vCPUs and 8 GiB hold 6 and 12 ([instance-info.jsonl](https://github.com/awslabs/amazon-eks-ami/blob/v20261119/nodeadm/internal/kubelet/instance-info.jsonl#L545)).
With `highAvailability`, a pool of N nodes of `maxPods` P holds at most N × P / 9 tenants by pods and N × L / 3 by an attach limit L, while each node also holds the requests above.
Beside the tenants, leave the room of what comes and goes: the new pods of the rolls under way, the rehearsals' copies, and the compaction Jobs' 600m and 3Gi each.

## Capacity

One idle control plane, as the nightly conformance run measures it before the suite starts ([`TestConformance`](../test/e2e/README.md#nightly-conformance-and-the-idle-control-plane)): a `ControlPlane` of one replica at Kubernetes v1.37.0 with a dedicated etcd of one member, two nodes joined, the konnectivity agents and CoreDNS running and no workload, idle for 3 minutes.
CPU is the rate of the kubelet's `container_cpu_usage_seconds_total` over the next 5 minutes and memory its `container_memory_working_set_bytes` at their end, both from the management kubelet's `/metrics/resource` ([resource_metrics.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubelet/metrics/collectors/resource_metrics.go#L51-L63)).
After the suite the run reads each container's peak once, `container_memory_max_usage_bytes` from the management kubelet's `/metrics/cadvisor` ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/server/server.go#L516-L548), [prometheus.go](https://github.com/google/cadvisor/blob/lib/v0.60.5/lib/metrics/prometheus.go#L521-L528)): the highest memory of the container's cgroup since it started, `memory.peak` on cgroup v2 from kernel 5.19 ([memory.go](https://github.com/opencontainers/cgroups/blob/v0.0.7/fs2/memory.go#L165-L171)), which reads at intervals would miss between two.
A container started again during the run would have lost its peak, so the run fails then; the gate is left out, an init container whose cgroup is gone once it exits.
The figures per pod stand for a highly available control plane too: each API server replica holds its own watch cache of every object, each etcd member the whole keyspace, and the standby controller manager and scheduler idle.
Measured on 2026-10-26 by nightly run [40360016124](https://github.com/lodia-io/lodia/actions/runs/40360016124) at e5686f8, on GitHub's `ubuntu-24.04` runner for private repositories ([runners](https://docs.github.com/en/actions/reference/runners/github-hosted-runners)): amd64, 2 CPUs and 7.8 GiB, kernel 6.17.0-1022-azure, in kind v0.33.0 with its node image v1.37.0 (containerd 2.3.4) and etcd-druid v0.39.0.

| pod | container | CPU (millicores) | memory (MiB) |
|---|---|---:|---:|
| API server | `kube-apiserver` | 25.9 | 227.7 |
| | `konnectivity-server` | 5.6 | 11.5 |
| | `lodia-signer` | 0.1 | 10.2 |
| controller manager | `kube-controller-manager` | 9.3 | 55.4 |
| scheduler | `kube-scheduler` | 6.3 | 23.9 |
| etcd | `etcd` | 13.3 | 37.5 |
| | `backup-restore` | 1.8 | 26.2 |
| sum | | 62.3 | 392.5 |

The sum replaces phase 0's target for a single idle control plane, 0.5 CPU and 1 GiB with etcd.
CPU varies between runs more than memory: run [40334709578](https://github.com/lodia-io/lodia/actions/runs/40334709578) on the same runner measured 43.3 millicores and 387.7 MiB.
The nightly now runs on the public runner, 4 CPUs and 15.6 GiB, where run [40371428547](https://github.com/lodia-io/lodia/actions/runs/40371428547) measured 55.4 millicores and 422.9 MiB; the table stays run 40360016124's.
A highly available control plane's target stays 1.5 CPU and 2.5 GiB.
A management cluster sized for N tenants needs the sum of their requests on its control plane nodes, plus room to roll one Deployment of every tenant (the fleet limit bounds how many roll at once), plus etcd volumes with low fsync latency.

A minor step's rehearsal runs a copy of the API server for a minute or so, beside the API server it rehearses: experiment X4 measured 0.23 to 0.30 GiB and 1.3 to 3.5 core-seconds at its peak, up to 1.6 cores for half a second, for 38 to 61 s from its creation to its removal, and the next minor's image pulled once per node in 6 to 8 s.
Its requests and limits are the API server's, lodia-signer's and, for its etcd, `snapshot` and `restore`, those the tenant's `Etcd` runs its members with, with no `ephemeral-storage` limit, and its `emptyDir` holds the snapshot and the restored database, at most twice the class's quota on the node's disk ([rehearse-a-minor-step](decisions/rehearse-a-minor-step.md)).
At most `fleet.maxConcurrentRehearsals` copies run at once, 5 by default.

The operator: two replicas; memory grows with the number of tenants it caches (label-scoped, metadata-only for Secrets) and reads, as the synthetic fleet measures ([Scale](#scale)).
Health reads a tenant as JSON, and the tenant's administrator can have any server answer, an APIService naming a Service of their own included ([review checklist](review-checklist.md), item 10).
So what a read holds is fixed by the constants below and not by what a tenant sends:
- no object and no array of an answer reaches `encoding/json`, whose decoding multiplies the bytes it is given (an empty object becomes a struct, an invalid byte in a string three bytes, the key of a skipped field is unquoted and folded all the same): `internal/jsonscan` walks the body, which `json.Valid` has checked, and every value it hands over is a slice of it;
- a time is parsed from its string token with the layout of `metav1.Time` or `metav1.MicroTime`, and not through their `UnmarshalJSON`, which hands any token, an object or an array included, to `encoding/json` ([time.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/apis/meta/v1/time.go#L100-L110)); `TestNothingIsPassedToEncodingJSONButAScalarToken` fails on a call of an `UnmarshalJSON` in the package;
- a scalar is decoded, by `encoding/json` or `strconv`, only when Health keeps the field it fills and the raw size of its token is within that field's bound, checked before the decode; a field Health only compares with a word (a condition's `type` and `status`, a Status's `status`, a `failurePolicy`, a Service's `type`, a PersistentVolume's reclaim policy, a claim's phase) is compared on its raw token, and a string past its bound is none of the words and is neither decoded nor a stop nor a failed read, while a token that is no string fails the read at any size;
- a key is matched on its raw bytes and with its case, as Kubernetes' own decoder reads one ([json.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/runtime/serializer/json/json.go#L271)); a key with an escape is unquoted only up to 256 bytes, and any longer one is skipped without a copy;
- an error names the field and its bound and nothing of the value: a time that does not parse is "not a time", not the text of the parser's error; a failed answer whose body is no Status within these bounds is the error client-go builds for its status code, which quotes up to 2,048 bytes of a text body ([request.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L1339-L1363)), with its code, reason and `Retry-After` and a message of Lodia's own, `the answer is no Status Lodia can read`; a request that fails before the head of its answer is read, at a deadline or a reset, is net/http's error with its verb and path and none of its query, which carries the `continue` token of a later page, up to 36,883 bytes (`TestARequestThatFailsBeforeItsAnswerCarriesNoByteOfTheTokenItAsksWith`);
- the body of an answer is cut at 8 MiB, `tenantclient.MaxResponseBytes`, and its status line and headers at 64 KiB, `tenantclient.MaxResponseHeaderBytes`, where `net/http` reads up to 10 MiB of them ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L336-L341)); a kube-apiserver's are under 512 bytes (352 bytes of the biggest of eight answers on envtest of Kubernetes 1.35.0);
- a request is sent once, `MaxRetries(0)`: client-go sends a request again up to ten times on a 429 or a 5xx that carries `Retry-After` ([request.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L167)), and the next pass is Health's retry.

The raw bound of a field counts the bytes of a string between its quotes, in which every character may be escaped as `\uXXXX`, six bytes.
A token of the wrong kind, a field that is no string where Health keeps a string or a time that is no string, fails the read at any size, and a failed list of the Nodes leaves the last good one standing.
A string of a field Health keeps, past its bound, stops a list of the Leases or of the Nodes (`TooManyNodes`), makes a kind of a held restore "could not be listed", and fails any other read; a stop inside a page counts the items of that page read before it.
A word field's string past its bound is none of the words, and neither a stop nor a failed read.

| field | raw bound |
|---|---|
| a name, a namespace | 2,048 bytes, 253 decoded: a Lease or a Node with a longer name is not counted, and only a held restore's tally counts such an object, without naming it |
| a `resourceVersion`, a time | 64 bytes; the hold's patch carries the `resourceVersion` it read decoded and `json.Marshal`-escaped, which go1.27.4 builds on `encoding/json/v2` with v1's options, `EscapeForHTML` among them ([v2_encode.go](https://github.com/golang/go/blob/go1.27.4/src/encoding/json/v2_encode.go#L185-L187), [flags.go](https://github.com/golang/go/blob/go1.27.4/src/encoding/json/internal/jsonflags/flags.go#L51-L72), [exp.go](https://github.com/golang/go/blob/go1.27.4/src/internal/buildcfg/exp.go#L81-L89)): up to 192 bytes of invalid UTF-8, or 384 of `<`, `>` and `&`, which escape as six |
| a Status's `reason`, a cause's `reason` | 126 bytes, `RequestEntityTooLarge` with every character escaped, the longest of the 19 reasons that `IsNotFound` and, through `retry.RetryOnConflict`, `IsConflict` compare a reason with ([errors.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/api/errors/errors.go#L47-L67), [util.go](https://github.com/kubernetes/client-go/blob/v0.37.1/util/retry/util.go#L103-L105)), where `NamespaceTerminating`, the cause `apistatus.Refused` looks for, is 120 (`TestEveryReasonAnErrorIsComparedWithIsReadAsItselfWithEveryCharacterEscapedAndMaxReasonRawIsTheLongest`, `TestANamespaceBeingDeletedIsTheCauseRefusedLooksForWhateverTheEscapes`): a longer string makes the answer no Status Lodia can read |
| a condition's `type` and `status`, a Status's `status`, a `failurePolicy`, a Service's `type`, a PersistentVolume's reclaim policy, a claim's phase | 72 bytes, `LoadBalancer` with every character escaped, the longest word that a field read with `jsonscan.Word` is compared with, the reasons above being longer (`TestEveryWordAWordFieldIsComparedWithIsReadAsItselfWithEveryCharacterEscapedAndMaxWordRawIsTheLongest`): a longer string is none of the words and is not decoded |
| a `holderIdentity` | 512 bytes |
| a kubelet version | 384 bytes, 64 decoded: a longer version is not kept |
| a number | 11 bytes, the longest int32 |
| a `continue` token | 4,096 raw bytes, which Health sends back decoded with the next request: up to 12,288 bytes when every byte is invalid UTF-8, three decoded for one, and client-go builds its query again for each use of the request ([request.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L571-L582)), escaping every byte outside the unreserved set as three, so the query is at most 36,883 bytes (`TestWhatHealthSendsBackOfATokenAndAVersionAtTheirRawBoundsIsPinned`) |
| a Status's `message` | 1,024 bytes decoded, which it is cut to on a rune, from no more raw bytes than make them, so that a long denial is read as a short one is |

A webhook's `url` and an APIService's `service` are read for being there and never decoded.
A condition whose `type` is not `Ready` keeps nothing but being counted, whatever the length of its type: a Node's writer chooses it, and `ValidateNode` and `ValidateNodeUpdate` check no condition ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/apis/core/validation/validation.go#L7607-L7738)), so the API server keeps one of 316 bytes, the length the API's own convention for a condition's type allows ([types.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/apis/meta/v1/types.go#L1649-L1653)).
Each array it keeps is read one element at a time, up to a bound:

| array | bound | past it |
|---|---|---|
| items of the Leases of `kube-node-lease` | 500, the page's `limit` | the list stops, `TooManyNodes` |
| items of the Nodes | 100, the page's `limit` | the list stops, `TooManyNodes` |
| a Node's `conditions` | 64 | the list stops at that Node, `TooManyNodes` |
| items of each list of a held restore | 500 | the kind could not be listed |
| a webhook configuration's `webhooks` | 256 | the kind could not be listed |
| a failed request's `details.causes` | 64 | the rest are dropped |

A pass of `health-nodes` holds one decoded page of each list at a time: a page becomes its Lease versions or Node summaries before the next is read.
A list of webhook configurations counts one configuration at a time and keeps no webhook.

What one read holds at most is the larger of its two phases, the body being read and after it.
Its terms are of three kinds, and a figure is the terms and the margins added and rounded up:
- what Health's code bounds, argued exactly from the code and its constants: the body under `tenantclient.MaxResponseBytes` in `io.ReadAll`'s chunks and the slice it returns, what the types keep, the summaries a pass builds and the reads in flight at once;
- the transport's buffers whose size grows with a limit the client sets, with its source line: the head, its names and the trailers that follow it, which are one term;
  each is the most its limit allows but the tables of a map of more than 896 keys, which depend on the map's random seed, so that the term is a count at a stated chance, and no deterministic most of it exists: the directory of a map doubles with each split of keys that share a prefix of their hash, up to its 64 bits, and which keys share one is the seed's;
- a margin of 2 MiB for each connection, for everything else that the standard library and the runtime allocate on the way and no term itemizes: the readers and writers of 4 KiB, TLS's records, the request's writer and the structures of a response.
  It is a margin and no derived term: the measures below confirm that the terms and the margin hold everything they see.

The phases, each term with the source of what runs in it:
- while the body is read, up to 8 MiB:
  - `io.ReadAll`'s chunks and the slice it returns, 20.4 MiB.
    client-go reads the body with `io.ReadAll` ([request.go](https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L1159)).
    go1.27.4's starts with a chunk of 512 bytes, then 256, and grows each next chunk by half ([io.go](https://github.com/golang/go/blob/go1.27.4/src/io/io.go#L712), [L717](https://github.com/golang/go/blob/go1.27.4/src/io/io.go#L717), [L747](https://github.com/golang/go/blob/go1.27.4/src/io/io.go#L747)): the sizes do not depend on what the reader returns, and the 25th chunk is 2.7 MiB and the 26th 4.1 MiB.
    It closes a chunk once less than a sixteenth of it is free ([L742](https://github.com/golang/go/blob/go1.27.4/src/io/io.go#L742)), so a chunk is closed between 15/16 full and full, and it allocates the slice of the whole body while every chunk is alive ([L734](https://github.com/golang/go/blob/go1.27.4/src/io/io.go#L734)).
    A reader that fills every read closes the 24th chunk at 5.5 MiB of body and holds, at the cut, 5.5 MiB of closed chunks, the open chunk of 2.7 MiB and the slice of 8 MiB: 16.3 MiB.
    A reader that returns each chunk just past 15/16 full, as a body that arrives in pieces does, closes the 25th chunk at 7.75 MiB, before the cut, and opens the 26th: 8.3 MiB of closed chunks, 4.1 MiB open and the slice, 20.4 MiB.
    No chunk closes earlier than that, and the 27th, which opens at 11.6 MiB of body at the soonest, is past the cut, so 20.4 MiB is the most below it.
    `TestIoReadAllHoldsAtMostItsChunksAndTheSliceItReturnsAtTheCut` reads 1 to 8 MiB through the real `io.ReadAll` with each reader, finds the chunks' heap within 256 KiB of the sizes it offered, 16.27 and 20.38 MiB at 8 MiB, and nothing above 20.4 MiB.
    One read of each of the 47 shapes below reaches 20.5 to 20.6 MiB of heap in use in every run.
  - The head, the names it announces and the trailers that follow it, up to 3.5 MiB.
    net/http reads a response's head up to `tenantclient.MaxResponseHeaderBytes` into a map of one slot for each name and a shared slice of strings for the values, `make(MIMEHeader, hint)`, where `hint` is the count of lines in the bytes the reader has buffered, at most 1,000 ([reader.go](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L523-L610), [L630-L652](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L630-L652)).
    The tenant sets the hint by how it writes its first 4,096 bytes, and a line that repeats a key counts in it as a line of a key of its own does, so the argument takes the worst hint, 0 to 1,000, for the map and for the slice of values, whatever the keys the head has.
    `fixTrailer` makes a map of its own for the names a `Trailer` line lists, with no hint, and a copy of each name that is not already as it would be written ([fixTrailer](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L775-L820)); the count of those names it checks first is against `math.MaxInt64` for a response, which `ReadResponse` passes ([response.go L203](https://github.com/golang/go/blob/go1.27.4/src/net/http/response.go#L203)), so it limits none.
    Each `Trailer` line is a value of its own, a string `string(bytes.TrimLeft(v, " \t"))` of the line ([reader.go L579](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L579)) in the slice of values of the key, and `fixTrailer` reads every one ([transfer.go L800](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L800)): the names that are no copies point into these strings.
    A string of more than 32,768 bytes is a large object that takes whole pages of 8 KiB, so a tenant that splits the names at a comma into the lines that take most, 8 bytes of head for each line after the first, pays for the strings of the size classes just past each piece and for a slice of the values.
    The count reads the value on up to eight lines, each string in its size class and the slice that holds them, and takes the most over them: nine to sixteen lines hold no more (`TestMoreTrailerLinesThanTheCountReadsHoldNoMoreThanTheMostItFinds`, which holds the count of each of the two to its bytes).
    `TestTheTrailerValueTheCountSplitsIsTheMostOfEveryLengthOfItsPiecesOnEveryNumberOfLines` holds the most the strings of a value take on up to eight lines to a search over every length of every piece, for each length of the value to 2,500 bytes, a piece of one byte among them, and on two lines for every 211th length to 65,536.
    The trailers of a chunked answer are read once the body has ended, with no limit of their count, `math.MaxInt64` again for a response, and only when a CRLF CRLF is within the 4,096 bytes of the reader's buffer ([readTrailer](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L913-L977)), so a block of lines ended by a line feed, the last by a CRLF, holds at most 77 field lines of 3 bytes and the others of 4 within the 4,093 bytes that precede its last 3: 1,042 field lines.
    They are read into a map of their own, which `mergeSetHeader` copies into the map of the names the head announced ([L979-L985](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L979-L985)): one map then holds the names the head announced and the names of the trailers, none of which the head announced in the worst case, beside the map the trailers were read into, its slice of values and the copies of their names.
    While that map splits it holds the table it splits beside the two it makes, and the directory it replaces when the split doubles the directory ([table.go L1242-L1283](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/table.go#L1242-L1283), [map.go L382-L414](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/map.go#L382-L414)): the last split of the names' map, the one that is made while the trailers' read is alive, holds a table of 49,184 bytes and the directory it replaces at once, which the count adds at the depth of the map it counts: 128 bytes for a map of 17 to 32 tables and 256 for one of 33 to 64, up to 49,440 bytes in all, which the count's names' maps reach from 21,739 keys at 1e-14 and from 19,891 at 1e-24, up to 22,956 keys (`TestTheTableASplitHoldsIsTheOneOfTheNamesMapTheTrailersAreMergedInto`).
    A head and its trailers are therefore one term, and no bound of the trailers alone is given.
    The head takes its lines from `bufio.Reader.ReadLine`, which ends a line at a line feed with or without a carriage return ([reader.go](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L60-L81), [bufio.go](https://github.com/golang/go/blob/go1.27.4/src/bufio/bufio.go#L405-L438)), so a field line is 3 bytes at the least, a name of one byte, a colon and a line feed, and a name of a field is a token: 77 characters make 77 names of one byte and 5,929 of two ([reader.go](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L693-L719)).
    A name a `Trailer` lists is any bytes between commas: 256 names of one byte and 65,536 of two, and a name costs the head 2 bytes at the least, itself and its comma.
    The argument prices these, and there are fewer: textproto folds the case of a name, so that 77 token characters make 51 keys of one byte and 2,601 of two, and a `Trailer` value refuses control bytes ([reader.go L733-L745](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L733-L745)) and loses the spaces and tabs around a name, so that its names of one byte are 195.
    The count takes the names that cost least and not the names that exist, so it errs on the safe side.
    It prices the shortest head, too, 48 bytes besides the lines and the names, each of which the source needs:
    - `HTTP/1.1 200` and a line feed, 13 bytes: `ReadResponse` cuts the line at the space after the protocol and takes the code from the three bytes before the next space, if there is one, so that no reason is needed ([response.go L172-L187](https://github.com/golang/go/blob/go1.27.4/src/net/http/response.go#L172-L187)), and a line feed with no carriage return ends a line ([reader.go L60-L81](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L60-L81));
    - `Transfer-Encoding:chunked` and a line feed, 26 bytes: trailers are read only of a chunked answer, which takes one `Transfer-Encoding` value, `chunked`, of a head of HTTP/1.1 ([transfer.go L639-L664](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L639-L664), [L553](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L553), [fixTrailer](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L775-L820)), and a field line needs no space after its colon;
    - `Trailer:`, 8 bytes, whose value the names follow ([fixTrailer](https://github.com/golang/go/blob/go1.27.4/src/net/http/transfer.go#L775-L820)), each name with its comma but the last, since `foreachHeaderElement` takes the elements between commas and drops empty ones ([server.go L1594-L1608](https://github.com/golang/go/blob/go1.27.4/src/net/http/server.go#L1594-L1608));
    - a line feed that ends the `Trailer` line and one that ends the head, 2 bytes ([reader.go L553-L556](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L553-L556)); and no `Content-Type`, so that the header map has two keys besides its lines.
    Those are 13 + 26 + 8 + 2 = 49 bytes, and the count prices a comma after every name, which the last needs none of: 48 bytes besides the lines and the names, as `headFixed` takes them.
    Round 14's head, `HTTP/1.1 200 ` with a space after the code, parses alike and is a byte longer, and so is a `Trailer:A,B,` with a comma after the last name.
    The most a map of `k` keys takes, by go1.27.4's `internal/runtime/maps` and the allocator's size classes:
    - A slot is a key of 16 bytes and an element of 24, and a group 8 slots and a control word of 8 bytes, 328 bytes ([group.go](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/group.go#L125-L127)); a map of 8 keys or fewer is one group, 352 bytes, the size class that holds it.
    - A table holds 7/8 of its slots and doubles when it is full, at 8, 14, 28, 56, 112, 224 and 448 keys, up to 1,024 slots ([table.go](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/table.go#L20), [L116-L136](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/table.go#L116-L136), [L1208-L1233](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/table.go#L1208-L1233)).
      A table takes the size class of its groups ([sizeclasses.go](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/gc/sizeclasses.go#L98)): 704, 1,408, 2,688, 5,376, 10,880 and 21,760 bytes for 16 to 512 slots, and 49,152 for 1,024, whose 41,984 bytes are a large object that takes whole pages of 8 KiB ([mcache.go](https://github.com/golang/go/blob/go1.27.4/src/runtime/mcache.go#L246-L249)).
      With its structure of 32 bytes and a directory entry, a map of 449 keys takes 49,240 bytes, 109.7 a key, the dearest a key a single table takes.
    - A table of 1,024 slots splits at its 897th key into two of 1,024 ([table.go](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/table.go#L1242-L1288)): a map of 897 keys takes 98,432 bytes, 109.7 a key again.
    - Which table a key goes to is the hash's, and a map's seed is random for each map ([map.go](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/map.go#L288)), so the tenant cannot place its keys and the tables of a map of more than 896 keys are a random number.
      The map only grows, so a table with the keys of a prefix of `j` bits of the hash has split exactly when 897 keys or more have that prefix, and the tables are the leaves of that tree.
      The `k` keys fall on the 2^j prefixes of a depth as one multinomial, whose counts are negatively associated, so that the chance that `m + 1` given prefixes each have 897 keys or more is at most the product of their chances, `q^(m+1)`, with `q` the exact tail of one prefix, and the chance that any `m + 1` of the 2^j prefixes do is at most the union bound `C(2^j, m + 1) q^(m+1)`.
      The count takes for each depth the least `m` for which that bound is at most the chance stated, 1e-24 for the term, and at most `k / 897`.
      A map has one table more than those it has split, 49,152 bytes with its structure of 32, and its directory is 8 bytes for each entry of its depth.
      The chance that a map has more tables than counted at some depth is at most 1e-24 for each depth, 5e-24 for a map of up to 22,956 keys, whose depths past the fifth have no chance above 1e-80, and what it costs is one table, 0.047 MiB.
    - A map made with a hint of more than 8 starts with `hint * 8 / 7` slots, in tables of at most 1,024 ([map.go](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/maps/map.go#L283-L349)): a hint of 1,000, which a head of 1,000 lines or more gets, makes two tables of 1,024 slots, 98,432 bytes, for a head of a few keys, and a hint of 897 or more starts with two tables.
    `TestAMapOfHeadersHoldsAtMostWhatItsTablesTakeAtEverySplitPointAndOneKeyOnEachSideOfIt` finds every key count at which the bytes counted change, with no hint and with the hint of the keys it gets, the empty map and the maps of one and of eight keys among them.
    Under 897 keys the tables are no random number, and it holds the bytes counted exactly, by the bytes a map allocates, the least of 5 runs: with the hint of its keys what its tables take, with no hint that and the tables it grew through.
    From 897 keys it reads nine maps of that many keys and finds the median of their heap at most the bytes counted, within 2 KiB: the count is a bound, and a map's tables vary with its seed.
    The 2 KiB is room for what the heap in use varies by between two reads in a process with no new map in it: in 1,200 pairs of reads, with the race detector and without, the second was level with the first in 42%, 16 to 784 bytes above it in 56% and about 7,000 bytes below it in 2%, so that the median of nine moves only when five of its trials take such a step at once, while a table of 1,024 slots takes 49,152.
    `TestTheSizeClassesTheMapsAreBuiltFromAreTheAllocators` holds the size classes the sizes are rounded to by allocating each of them and one byte either side.
    The rest of a head's bytes are the keys' copies, up to 16 bytes each, an element of the slice of values, 16 bytes, which `make([]string, hint)` allocates once for the first `hint` lines and a line allocates after them, and the strings of the `Trailer` value in their size classes.
    `TestTheLeastAnHTTP1FieldLineAddsToAHeadIsItsCopiesAndAnElementOfTheSliceSinceTheMapGrowsInSteps` holds the 48 bytes of the key, the value and the slice's element: a head of 150 to 158 field lines of 16 bytes grows by 48 at the least with each line, the map's tables being allocated in steps that no one line shows.
    `TestTheSizesTheTermsAreBuiltFromAreTheSourcesOnThisPlatform` holds the copy of a name and of a value, 16 bytes each, and an element of the slice of values, 16, by allocating each alone, the least of 5 runs of 100 to 10,000 rounds, which allocations by other goroutines can only add to.
    Every test of this derivation that counts allocations or reads the heap runs in a `go test` of its own, a step of `make test` that sets `LODIA_HEALTH_TEST_WITHOUT_ENVTEST`, under the race detector like the package's other tests: `TestMain` then starts no envtest and no manager, the step runs those tests alone with `-run`, and the package's main run leaves them out with `-skip`.
    The step fails unless each of them printed its `--- PASS:` line there, read from `go test -v` beside its exit status, since a test binary that exits before its tests, or a guard that skips them all, prints `ok`.
    Outside the step each of them skips and names the step, so that a plain `go test` of the package passes without them and says why (`TestTheStepWithoutEnvtestRunsExactlyTheTestsThatSkipOutsideItAndTheMainRunLeavesThemOut` reads the Makefile and the source and finds the list the step and the main run share, and the tests that skip outside the step, the same).
    They are 28: 25 count allocations or read the heap, and three hold the quiet of the process they share and the guard that waits for it.
    The suite's process has the manager's goroutines, 42 of them, which allocate up to 3,400 times in 20 ms when the binary starts, so that what a test counts there is not its own.
    `TestATestOfTheStepWithoutEnvtestRunsBesideNoGoroutineOfTheSuite` finds the step's process beside 1 goroutine, with the race detector and without it, and `TestATallyBuildsNoNameForAnObjectThatDoesNotQualify` 6 allocations counting the names in ascending order and 8 in descending under the race detector, 6 and 6 without it.
    The tests share that process one after another, so that each body starts only when the goroutines of the earlier tests have ended (`TestAStepStartsABodyOnlyWhenTheGoroutinesOfEarlierTestsHaveEnded` holds the wait and `TestAGuardSkipsOutsideTheStepAndFailsInItWhenAnEarlierTestLeftGoroutinesBeside` the guard that skips outside the step and fails inside it when one is left), and the tests that open a tenant client close its idle connections when they end.
    `allocatedBy` reads at one proc, as `testing.AllocsPerRun` does ([allocs.go L24](https://github.com/golang/go/blob/go1.27.4/src/testing/allocs.go#L24)): at more, the runtime's own mark workers can take a `sudog` of 112 bytes from the heap between its two readings ([mgc.go L1000](https://github.com/golang/go/blob/go1.27.4/src/runtime/mgc.go#L1000), [proc.go L500](https://github.com/golang/go/blob/go1.27.4/src/runtime/proc.go#L500)), which a build of 75 KB or more reads as a byte too many a round.
    At one proc only the build allocates between the readings, and every run reads alike: `ReadMemStats` flushes every P's cache before it reads ([mstats.go L382](https://github.com/golang/go/blob/go1.27.4/src/runtime/mstats.go#L382)), which clears the tiny allocator's block ([mcache.go L326-L328](https://github.com/golang/go/blob/go1.27.4/src/runtime/mcache.go#L326-L328)), and in 224,320 readings none differed within a call; the least of 5 runs is a margin for an allocation of the runtime's own between two readings, which none of those readings showed (`TestAllocatedByRunsItsBuildsAtOneProcAndRestoresTheProcsAfterIt`).
    The trailers' own read is its map at the hint of 1,000, its slice of values, and a copy of each of the names: `TestABlockOfTrailersOfNamesNoAllocatorSharesIsReadInAllocationsEqualToItsParts` reads blocks of 292 and of 1,100 names of 12 bytes through `textproto` and finds the bytes it allocates equal to those parts, the least of 5 runs: 31,384 bytes for 292 names, a map of 21,848, a slice of 4,864 and copies of 4,672, and for 1,100, which has the reader's hint of 1,000 and 100 names past it, the map of two tables, the slice of 1,000 and 100 values more, and the copies.
    Each part is seen at its own size, so a part left out of the sum fails the test.
    The names are of 12 bytes so that each copy takes a block of 16 bytes of its own, in both builds: the tiny allocator packs objects of less than 16 bytes into blocks of 16, `mallocgcTiny` under the race detector ([malloc.go](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc.go#L1292)) and without it the copy that go1.27.4 specializes by size, which the race detector turns off ([malloc.go L1039](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc.go#L1039), [L1079-L1084](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc.go#L1079-L1084), [malloc_generated.go](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc_generated.go#L1126), [L1165](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc_generated.go#L1165)), and a name of one byte is no copy at all, since the runtime keeps one string for each byte ([string.go](https://github.com/golang/go/blob/go1.27.4/src/runtime/string.go#L160)).
    The 1,036 names of a block that fills the 4,093 bytes are 51 of one byte and 985 of two, which take 1,979 bytes where the term counts 16 for each of its 1,042 names, 16,672, and the race detector turns the packing off ([malloc.go](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc.go#L1346-L1351)), so that the 985 take 15,760 and the same read allocates 13,792 bytes more under it: the term counts the larger.
    `TestABlockOfTrailersIsMergedIntoAMapOfOneNameInAllocationsEqualToItsParts` merges the 292 names into a map of one name as `mergeSetHeader` does and finds the bytes it allocates, 43,016, equal to the tables the map grows through, 704 to 21,760 bytes, with their structures.
    The term is the count of the head's parts, which the tests hold, and room to spare.
    The count itemizes, for any head of up to 64 KiB, what its names, field lines and `Trailer` lines leave of it, at the most over every number of names, field lines, value lines and keys of the block of trailers:
    - the header map, its tables and directory, two keys more than its lines, and its slice of values, at the worst hint;
    - the map of the names the head announced and the trailers carry, its tables and directory, and the table its last split holds besides the two it makes with the directory it replaces;
    - the copies of the names, 16 bytes each;
    - the strings of the `Trailer` value, each in its size class, and the slice of them;
    - the trailers' own read, its map, its slice of values and the copies of its names;
    - the slices that the keys repeated by lines keep, in the head and in the block of trailers.
    The tables of each map are counted at the chance stated, 1e-24 for each depth: the seed of a map is random, so the number of tables a map of more than 896 keys has is a chance, and the count takes the least number that the chance of more is at most 1e-24 for, by the union bound above.
    An object of more than 512 bytes that holds pointers takes a header of 8 bytes before the allocator picks its size class ([mallocgcSmallScanHeader](https://github.com/golang/go/blob/go1.27.4/src/runtime/malloc.go#L1600-L1628), [MinSizeForMallocHeader](https://github.com/golang/go/blob/go1.27.4/src/internal/runtime/gc/malloc.go#L47), [roundupsize](https://github.com/golang/go/blob/go1.27.4/src/runtime/msize.go#L16-L36)), and each part of the count is priced so:
    - the slice of values, in the header map and in the trailers' read, is such an object: `make([]string, 896)` takes 16,384 bytes, where the 14,336 of its elements fill a size class and the header takes the next, so that the worst hint is 896;
    - the slice that a repeated key keeps is such an object past 512 bytes: 32 repeats make 33 values, which `append` has grown into a slice of capacity 71, 1,136 bytes of elements in an object of 1,152;
    - a table of groups is such an object, and it takes the size class that it takes without the header, for each of its sizes of 16 to 1,024 slots, so that the tables above stand;
    - the directory, 256 bytes at the most, the slice that holds the `Trailer` value's strings, 128 at the most, and the element of a key past the hint, 16, are not past 512, and the copies and the strings of the value hold no pointer.
    `TestASliceOfStringsTakesTheSizeClassOfItsBytesAndTheAllocatorsHeaderPastFiveHundredAndTwelve` allocates slices of strings at every size class and one string either side of it and finds the bytes the allocator takes equal to the count's, `TestASliceOfPointersTakesTheSizeClassOfItsBytesAndTheAllocatorsHeaderOfEightBytes` does so with slices of pointers, whose elements of 8 bytes tell a header of 8 from one of 16, `TestATableOfGroupsTakesTheSameSizeClassWithTheHeaderAndWithoutIt` holds the tables, and `TestTheWorstHintIsTheDearestOfEveryHintATenantCanSetByTheBytesTheAllocatorTakesForTheSlice` finds the worst hint by the bytes of the real `make` at the first and the last hint of each size class, and not by the function the count uses.
    A line that repeats a key appends a value to that key's slice: textproto gives a key's first value a slot of the shared slice, with a capacity of one, and appends every later one ([reader.go L595-L607](https://github.com/golang/go/blob/go1.27.4/src/net/textproto/reader.go#L595-L607)), so the key keeps the slice `append` grew ([growslice](https://github.com/golang/go/blob/go1.27.4/src/runtime/slice.go#L178), [nextslicecap](https://github.com/golang/go/blob/go1.27.4/src/runtime/slice.go#L326-L356): the capacity doubles below 256 and grows by a quarter and 192 elements past it), in the size class of its bytes with the header.
    A key repeated once keeps 32 bytes, twice 64, 32 times 1,152 and 1,023 times 24,576, where 16 bytes a value are 528 and 16,384: a line of 3 bytes buys up to 36 bytes of slice, 12 for each byte of head, where a line of a key of its own, 4 bytes, buys 32 and, at the steps of its map's tables, a table of 49,184 bytes.
    The count charges those tables only at their steps, so that between two steps a line that repeats buys more, and the count reads those shapes and does not argue them away.
    `TestAKeyRepeatedByLinesKeepsTheSliceAppendGrewToInTheBytesTheAllocatorTakesForIt` reads 1 to 1,400 repeats of a key through textproto, and up to 21,845, and finds the slice each keeps in the bytes the count holds, and each growth of it in the bytes the allocator takes.
    The block of trailers is read for every number of keys of its own, 1 to 1,042, the first 77 of one byte, 3 bytes a line, the others of two, 4 bytes, with the bytes they leave spent on lines that repeat them, each key repeated as often as is best, a choice held to a search over every number of repeats of each key (`TestTheMostRepeatedLinesBuyForTheKeysOfABlockIsTheBestChoiceOfHowOftenToRepeatEachOfThem`), a block repeating fewer keys than the 77 of one byte (`TestNoBlockRepeatsAsManyKeysAsThereAreKeysOfOneByteSoTheCostOfTheLastOfThemIsNone`).
    Its lines are of 4 bytes at the most, so that its 4,093 bytes hold 1,022 of them at the least and the reader's hint is 1,000 whatever the keys it has: the trailers' own read is its map at that hint, its slice of values and the copies of its keys (`TestABlockThatRepeatsTheKeysTheCountPicksKeepsTheSlicesTheCountAddsAndFillsItsBytesWithMoreThanAThousandLines` reads blocks through textproto and finds the slices of their repeated keys in the bytes the count adds).
    The head's lines that repeat a key are read to the head's 64 KiB, one-byte keys at 3 bytes a line and two-byte keys at 4, for every number of names and of lines of the rest, and the head the search finds equals the head found by every number of repeated bytes, at the same names and repeated bytes where lines that repeat keys win (`TestTheDearestHeadByTheBoundsOfItsRepeatedBytesIsTheDearestByEveryChoiceOfThem`), and what they buy is held to a second search by steps to 12,000 bytes, where the head repeats keys of all 77 of one byte (`TestAHeadThatRepeatsKeysBuysTheSameAsAnotherSearchByStepsWhenItSpendsEnoughBytesToUseEveryKeyOfOneByte`).
    `TestTheTailOfABinomialIsTheExactSumTheArgumentQuotes` holds the tail of one prefix to the exact sums, `TestTheCountOfPrefixesThatHoldAMapIsTheUnionBoundNotTheBinomialQuantile` the count to the union bound, one more than the quantile of a binomial at 16 prefixes of a chance of 0.1, and `TestTheDearestHeadIsTheMixTheArgumentNamesAndItsPartsAreTheOnesItQuotes` and `TestTheTermHoldsTheCountAtAChanceOfOneInAMillionAndAtOneInASeptillion` the parts of the count to their bytes at three chances.
    The count of these parts is 2.80 MiB at 1e-24 a depth, which `TestTheTermOfTheHeadAndItsTrailersIsTheCountAtOneInASeptillionADepthAndRoomToSpare` holds to that hundredth of a MiB, and to the term less a slack of 0.6 MiB.
    The term is 0.7 MiB over it.
    That is slack, room for the parts and the shapes of head that the count may miss, and no part of the count.
    What a head's read allocates besides the itemized parts is not itemized and falls under the margin of 2 MiB for each connection, as everything else that no term itemizes does.
    The count is a bound and not what a tenant reaches, since it takes the cheapest names and every table that can split.
    The heaviest heads the tests read through Health's client are held at 2.2 MiB at the most, each under the term:
    - `TestTheMostAHeadOfDistinctNamesAndFieldLinesWithItsTrailersHoldsIsFoundByScanningItsAnnouncedNames` reads the heads of distinct canonical names, from 0 announced names to the most a head carries, 21,865, in steps of 200, 110 heads, the rest of each head field lines, each followed by a block of 1,036 trailers none of whose names it announced, and finds each held at most its parts and the parts at most the term;
      the most held in 50 runs without the race detector was 2.053 to 2.061 MiB, at 13,800 to 15,200 announced names, on a plateau of about 2.03 MiB from 14,200 to 16,400 names, and 2.165 to 2.176 in 40 runs under it, which is 0.74 MiB under the count without the race detector and 0.63 MiB under it with the race detector;
    - `TestTheHeadTheScanFindsMostWithItsTrailersIsHeldAtMostItsPartsAndTheTerm` reads the head of 14,600 names and the 4,899 lines the rest of its 64 KiB buys from that plateau, which holds 2.035 MiB, 2.147 under the race detector, within 0.1 MiB of the most either way, and the gated measure of a cut answer reads the same head;
    - `TestAnHTTP1HeadWhoseBlockOfTrailersRepeatsKeysIsHeldAtMostItsPartsAndHeadAndTrailersHTTP1` reads a head of announced names and field lines that fills its 64 KiB, with a block of 200 trailers of which 30 are repeated 32 times, 1,160 lines, whose 30 slices of 1,152 bytes the response keeps, and finds it held at 1.32 to 1.37 MiB in 20 runs and 1.40 to 1.45 in 10 under the race detector, at most its parts;
    - `TestAnHTTP1HeadWhoseTrailerValueIsOnSeveralLinesIsHeldAtMostItsPartsAndHeadAndTrailersHTTP1` reads a head of announced names and field lines that fills its 64 KiB with the names on 5 `Trailer` lines, then the full block of 1,036 trailers, and finds it held at 1.39 to 1.48 MiB in 20 runs and 1.49 to 1.55 in 10 under the race detector, at most its parts;
    - `TestAnHTTP1HeadThatAnnouncesTheNamesOfTheDearestCountWithAFullBlockOfTrailersNoneOfThemAnnouncedIsHeldAtMostHeadAndTrailersHTTP1` reads the same on one `Trailer` line and finds it held at 1.34 to 1.45 MiB in 20 runs and 1.49 to 1.58 in 11 under the race detector, at most its parts;
    - `TestAnHTTP1HeadOfFieldLinesEndingInALineFeedIsHeldAtMostHeadAndTrailersHTTP1` reads a head of 65,534 bytes of 13,634 field lines ended by a line feed, 13,636 keys, held at 1.00 to 1.09 MiB in 20 runs and 1.17 to 1.22 in 11 under the race detector, and `TestAnHTTP1HeadOfNamesAndFieldLinesTogetherWithTheTrailerValueIsHeldAtMostHeadAndTrailersHTTP1` one of 51 field lines of one byte and a `Trailer` of 195 names of one byte and 21,636 of two, held at 1.58 MiB and 1.63 under it, each at most its parts.
  - No decompressor.
    The tenant clients set `DisableCompression`, so that net/http asks for no gzip and decodes none ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3021-L3038)), and no gzip reader, which net/http's pool keeps past the read, is made.
    `TestTheTenantClientsAskForNoCompression` finds no `Accept-Encoding` in a pass of either client, and `TestAGzipAnswerSentUnaskedIsAFailedReadThatKeepsNothingOfItsResponse` sends a gzip answer nobody asked for, a Lease and one of 9 MiB, and finds each read fail, as no JSON or at the cut, and its response unreachable after a collection.
  - The connection of each read in flight, and the margin.
    A read in flight has a connection of its own, and nothing of net/http's reader and writer of 4 KiB each ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2120)) is itemized: they are in the margin of 2 MiB.
    The tenant clients speak HTTP/1.1 only: `tenantclient.New` leaves `h2` out of `NextProtos`, and client-go configures HTTP/2 only for a transport whose `NextProtos` allows it ([http.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/util/net/http.go#L196-L208), [L131-L144](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/util/net/http.go#L131-L144)).
    `TestTheTenantClientsSpeakHTTP1EvenWhenTheServerOffersHTTP2First` reads with both clients from a TLS server that offers `h2` and finds every request HTTP/1.1.
    Each client's transport has `MaxConnsPerHost` equal to the most reads its pass has in flight at once: 1 for `health-nodes`, whose two lists go one after the other, and 7 for `health`, the lists of a held restore.
    net/http counts every connection of a host, dialing, in use and idle, and blocks a dial past the cap until a connection closes or is given back ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L218-L223), [L1661-L1688](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1661-L1688), [L1730-L1777](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1730-L1777)), so a client has at most that many connections to its host open at any time, whatever its server does.
    The cap counts each host on its own, so that a client that followed a redirect would have a cap for every host the tenant names, 17 connections for `health`'s cap of 7 against five hosts, and would send Health's client certificate to each.
    The clients follow no redirect: `CheckRedirect` is `noRedirects`, as the prober's is, and the redirected read is a failed read that names no byte of the `Location`.
    `TestTheTenantClientsFollowNoRedirectAndNameNoByteOfItsLocation` has a server redirect every read to five other hosts and finds one request to the server, none to the others, and no more connections across the six than the cap.
    `TestTheReadPastTheCapWaitsForAConnectionToBeGivenBackAndFailsAtItsDeadlineWhenNoneIs` holds the cap's reads in flight and finds the next read, the 3rd and the 8th, wait without reaching the server, fail at its deadline when no connection comes back, and take the connection given back when one does.
    A pass leaves no connection open when the server closes it after every answer or when its deadline cuts its reads, with the cap or without.
    net/http ends the connection of an answer with `Connection: close` in the read loop, which exits once the answer is read ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2536-L2544), [L2454-L2457](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2454-L2457)), and that of a read the request's end cuts before its answer in `persistConn.roundTrip`, which calls `cancelRequest`, and `closeLocked` counts the connection down and closes it ([L3130-L3139](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3130-L3139), [L2332-L2337](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2332-L2337), [L3173-L3195](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3173-L3195)); the read loop then exits on the closed connection.
    `TestAServerThatClosesAfterEveryAnswerLeavesNoConnectionOpenAfterAPass` and `TestAServerThatNeverAnswersLeavesNoConnectionOpenAfterAPassItsDeadlineCut` run 40 passes of each client against each and find none open after each, and every read answered by the first.
    A read the cap cuts closes its body before the end, and go1.27.4 drains a body closed so when it is chunked or of at most 256 KiB and its connection may stay: up to 256 KiB and a byte more within 50 ms, after the close has returned, and then it gives the connection back if the body ended and closes it otherwise ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2417-L2448), [L2628-L2637](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2628-L2637)).
    A tenant client cancels the request of an answer it did not read to its end before it closes the body: the read loop waits on the body's end and on the request's context together, and the cancel ends that wait, closes the connection and counts it down ([L2616](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2616), [L2641-L2643](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2641-L2643), [L2332-L2337](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2332-L2337), [L3173-L3195](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3173-L3195)), and the close returns once the loop has ended ([L2580-L2584](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2580-L2584), [L2483](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2483)), so nothing is drained and nothing of the answer outlives its read.
    The loop enters that wait as soon as it has handed the response over ([L2607-L2616](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2607-L2616)), and a cut comes 8 MiB of body later: only a loop kept off the CPU for the whole read would find the cancel and the close both ready, and it would take either, the drain among them ([Select statements](https://go.dev/ref/spec#Select_statements)).
    `TestAReadCutAtTheBoundClosesItsConnectionAndOneReadToItsEndOrWithNoBodyLeavesItToTheNext` cuts chunked answers 1 MiB and 100 KiB past the bound, the second of which go1.27.4 would drain and reuse, and finds the next read dial again; after a read to its end, and after an answer with no body closed unread, which net/http gives back before it returns the response ([L2547-L2557](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2547-L2557)), it finds the next read reuse the connection.
    The prober's request asks to close ([request.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/request.go#L215-L218)), so its connection never stays and is never drained ([L2536](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2536), [L2631-L2636](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2631-L2636)): the read loop lets the close return and then closes the connection, waiting on nothing ([L2456-L2457](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2456-L2457)), and holds the probe's response until it does, as long as the scheduler takes to run it and no longer, whatever the server does.
    Go's own server answers a request that asks to close with `Connection: close` ([server.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/server.go#L1404-L1405), [L1571-L1580](https://github.com/golang/go/blob/go1.27.4/src/net/http/server.go#L1571-L1580)), so `TestAProbeAnsweredWithABodyAndNoConnectionCloseReadsNothingMoreOfItAndClosesItsConnection` has a server of its own answer chunked without it, and finds the connection closed and none of what the server sends after the probe read.
    So the figures need no term for the drain but for a read loop kept off its wait for a whole cut read: that read keeps its head and its connection, up to 5.5 MiB, for up to 50 ms past it, beside what its worker reads next, which the figures do not count and no test can make happen; nor do they count a probe's head and connection from its close until its read loop runs on.
    The cap is held by the tests that make a read wait on it.
    An honest pass waits on the cap for no connection of its own:
    - the reads of a pass in flight at once are at most the cap.
      `health-nodes` reads the controller manager's Lease, the two lists and the Lease again for its write one after the other; `health` runs the seven lists at once or its two leader Leases one after the other.
      A list reads its pages one after another: `listPages` asks for the next after it has read the last, and does not use `pager.ListPager`, which fetches the next while it hands the last over.
      The reconcilers run controller-runtime v0.25.2's priority queue, which neither sets otherwise ([controller.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/controller/controller.go#L279-L286)), and it hands a key out once until `Done`: its `locked` set holds the keys handed out, skips them in `Get` and drops them in `Done` ([priorityqueue.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/controller/priorityqueue/priorityqueue.go#L150-L152), [L406-L412](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/controller/priorityqueue/priorityqueue.go#L406-L412), [L492-L495](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/controller/priorityqueue/priorityqueue.go#L492-L495)), so a reconciler has one request of a control plane at a time, and each reconciler has clients of its own.
      `TestAPassNeedsNoMoreConnectionsThanItsCapWhenTheCapIsLifted` lifts the cap and finds 1 and 7 reads in flight at most and as many sockets open, 40 passes of each client, and `TestAPassAgainstAKubeAPIServerFailsNoReadUnderTheCap` reads 40 passes of each client from a real kube-apiserver under the cap and fails none.
    - a read's connection is given back before the reader sees the end of its body.
      The read loop puts the connection in the idle pool, and only then lets the body's end return ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2479-L2483), [L2580-L2591](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2580-L2591), [L2616-L2627](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2616-L2627)); a request that waits is handed a connection as it is put back ([L1164-L1180](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1164-L1180)).
      So the next page or the next read of a pass takes the connection the read before it gave back: `TestThePagesOfAListTakeTheConnectionsOfThePagesBeforeThem` finds, over the six pages of the two lists, 1 dial and 5 reused connections, and a second pass over a held restore reusing 1 and dialing 6.
    - a wait can still come where the count holds a connection that no read uses: a connection that is going, or a dial that is still in flight.
      An answer with `Connection: close` ends its connection in the read loop after the reader has seen the end of the body, and net/http counts it down when the loop closes it ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L2456-L2457), [L3173-L3195](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3173-L3195)); a server that closes a connection it kept idle does the same once the client notices.
      A read that needs a connection then waits until the count is handed on ([L1744-L1762](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1744-L1762)), which the read loop does as it exits, and at the latest until its own deadline, since `getConn` returns once the request's context ends ([L1650-L1656](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1650-L1656)).
      net/http hands a connection that comes back to a read that is still dialing and lets that dial go on, counted until it ends, when its connection goes to the first read that waits for one ([L1164-L1166](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1164-L1166), [L1706-L1726](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1706-L1726)): a read can find the cap reached by the dial of another read and wait for it.
      `tenantclient.Options.dialContext` bounds a dial by `Timeout`, as the prober's `dial` does, since net/http dials on a context detached from the request's ([L1591-L1596](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L1591-L1596)), where client-go's dialer lets it run 30 s ([cache.go](https://github.com/kubernetes/client-go/blob/v0.37.1/transport/cache.go#L122)), and the transport's `TLSHandshakeTimeout`, which client-go sets to 10 s ([cache.go](https://github.com/kubernetes/client-go/blob/v0.37.1/transport/cache.go#L149)), is `Timeout` too: a place a dial holds is held for its connect and its handshake, each within `Timeout`, two Timeouts at most.
      A read that waits for a place can therefore fail at its deadline behind a dial that is slow, whether the dial ends in a connection or not, where a dial of its own would have been quick; and after a dial that fails it dials only then.
      `TestADialHeldPastTimeoutGivesItsPlaceBackAtTimeoutAndAReadBehindItDialsAfterwards` and `TestAHandshakeHeldPastTimeoutGivesItsPlaceBackAtTimeoutAndAReadBehindItDialsAfterwards` hold the cap's dials, and its handshakes with a server that never answers, past a `Timeout` of 500 ms, and find a read behind them fail at its deadline while they are held and begin its dial once they end at `Timeout`, not before; `TestTheTenantClientsBoundTheirHandshakeByTheTimeoutOfTheirReconciler` finds each reconciler give its client its own `Timeout`.
      `TestAReadPastTheCapWaitsForADialWhoseReadTookAnotherConnectionAndTakesTheConnectionOfThatDial` holds a dial whose read took another connection and finds the read past the cap fail at its deadline while the dial is held, and reach the server on the dial's connection when it ends, with no more connections open than the cap.
      Measured against a real kube-apiserver with `MaxConnsPerHost` set to 0, 40 passes of `health` had at most 7 sockets open in each of 40 runs without the race detector and in 38 of 40 under it, and 8 and 10 in the other two, beside a burner of 8 threads at a load average of 38 and 31: a read of an honest tenant can wait on the cap for a slow dial, and never for a connection that another read holds.
    Each connection takes the margin of 2 MiB once, and a client has at most its cap of them: the connections of a pass are those of its reads, and a tenant at rest has one of each client idle, never both.
    A client keeps one connection idle between passes, `MaxIdleConnsPerHost` of 1, `tenantclient.IdleConnections`, and closes the others as they are given back, for 90 s at most, client-go's `IdleConnTimeout` ([http.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/util/net/http.go#L123-L124)): every pass of a tenant at rest reuses it, a held restore's pass dials six, and `TestAPassLeavesOneConnectionIdleWhateverItHadInFlight` finds one connection open after each pass of either client.
    The fleet measures what an idle connection holds, 46 to 48 KiB of live heap and stacks, and what a handshake more costs, 0.6 ms of CPU ([Scale](#scale)).
    A kube-apiserver's `--goaway-chance`, which Lodia sets to 0.001 when it runs more than one replica (`internal/controller/workloads/render.go`), sets `Connection: close` on an HTTP/2 request only ([goaway.go](https://github.com/kubernetes/apiserver/blob/v0.37.1/pkg/server/filters/goaway.go#L67)), so it closes no connection of Health's.
    Over HTTP/1.1 a connection stays with the replica of a highly available tenant that it reached, through the Service, until it closes: when it has been idle for 90 s ([http.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/util/net/http.go#L123-L124)), when the replica ends it or when a read on it fails.
    A read on such a connection reads what a read on any replica would: Health's reads ask for no `resourceVersion`, and a Get or a List with none is a most recent read, consistent whichever replica serves it ([api-concepts](https://kubernetes.io/docs/reference/using-api/api-concepts/#resource-versions); a Get with none is served from etcd, [delegator.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator.go#L109-L114)).
    What the connections change is where the reads go: to the replicas they reached when they were dialed, which `--goaway-chance` does not move, as it moves an HTTP/2 client such as a kubelet ([README](README.md)).
- after it, the body, 8 MiB, and what the types keep, 2 MiB.
  The most is 1.85 MiB, 1.83 measured and 1.90 under the race detector, a page of 100 Nodes of 64 Ready conditions with every string at its raw bound and invalid UTF-8: a decoded string is cut to a copy of its kept length, which `TestACutStringHoldsNoneOfTheStringItWasCutFrom` holds, so a name takes 256 bytes, a kubelet version 80, a condition's status 224 and its type 8, and the conditions' slice 4 KiB a Node.
  The other kinds keep at most 0.4 MiB, and a failed answer's Status, a message of 1,024 raw bytes, a reason and 64 causes of 126, 0.03 MiB (`TestWhatTheTypesKeepAtTheRawBoundsIsUnderKeptAtMost`).

So a read holds 25.9 MiB while its body is read (20.4 + 3.5, then the margin of 2) and 10 MiB after: 25.9 MiB.
The memory of a pass follows from the reads it has in flight at once, each with a connection of its own, 25.9 MiB, of which the margin's 2:
- a pass of `health-nodes` reads the controller manager's Lease, then lists the Leases and then the Nodes, then sends the hold's write, whose patch carries the read's `resourceVersion`, 384 bytes at most, and reads its answer: one read at a time, 25.9 MiB, and the summaries the pass builds beside the sampling, up to `health.maxNodes` Lease versions and Node summaries, 4 MiB (3.72 MiB measured, with names of 253 bytes: a Lease version takes up to 112 bytes of map slot, its name of 256 and 24 bytes of the slice it is built from, a Node summary 72 bytes, 256 and 80, 3.8 MiB for 5,000 of each; `TestWhatAPassBuildsBesideTheSamplingIsUnderSummariesAtMost`): 29.9 MiB;
- a pass of `health` over a held restore lists seven kinds at once, each with a head and a connection of its own: seven reads, 181.3 MiB, and at most 10 such passes list at once, whatever the workers, 1.78 GiB;
- any other pass of `health` first runs its probes at once, three heads of at most 3.5 MiB, the probes' transports cutting them at 64 KiB as the clients' do, and five connections, the tunnel's two TLS sessions counted as two, 20.5 MiB, and then reads its two leader Leases one after the other, one read, 25.9 MiB: 25.9 MiB;
- a pass of PKI sends its requests one after another, so it holds one read at a time, 25.9 MiB; a pass of Tenant does too and holds beside its read the inventory it decodes, whose text and the copy of it that `tenantclient.ArrayOf` scans are 1 MiB each, `maxInventoryRaw`, and whose entries, up to 256 of five names of 253 bytes and the copies of the list a pass makes, are 0.4 MiB: 28.3 MiB; their 10 workers each by default hold 20 passes at once, 0.53 GiB, beside Health's below;
- the 100 workers of `health-nodes`, by default, hold 100 passes at once, 2.92 GiB at most, and the 100 workers of `health` 10 held restores and 90 other passes, 4.05 GiB: 6.97 GiB in all; `controllers.<name>.concurrentSyncs` scales each, by 29.9 MiB and 25.9 MiB a worker.

At the default `GOGC` the heap in use may grow to about twice the live heap; the operator's memory limit and `GOMEMLIMIT` are in [Scale](#scale).

Five tests measure the live heap and the heap in use at `GOGC=5`, so that the heap in use stays near the live heap, and a sixth the bytes of a page of Nodes; they run only when `LODIA_MEASURE_HEAP` is set.
They answer over TLS and HTTP/1.1, as the tenant clients speak it, so that the records of TLS and its buffers are in what they measure and the margin of 2 MiB for each connection has to cover them.
They read the heap beside envtest's manager, not in the step without it, and the heap they read is the process's: the manager's heap at the base is in what a measure subtracts, and what the rest of the process allocates or frees after the base moves a reading either way.
In two runs of the suite's process with the manager idle, read as the measures read it, at `GOGC=5`, in 40 windows of 3 s each, the heap in use rose 0.14 MB in the first window, while the manager started, and did not move within the others; after the collection that ends a window it stood from 2,008 bytes under its base to 3,936 over it, but in the 40th and last window of both runs, about two minutes after the manager started, 119,048 and 121,480 bytes, 0.11 and 0.12 MiB, under it.
The three measures held to a bound of the heap in use, the first three below, are held to a figure that has at least 4.25 MiB of room over what they read, which covers 0.14 MB more or 0.12 MiB less; the other two only report what they read and fail on their outcomes.
The first three fail when a read or a pass holds more heap in use than its structural figure, or ends in another outcome than the shape expects:
- `TestMeasureTheLiveHeapOfEveryReadOverAnAmplifyingResponse` answers each read with a response of 8 MiB in 47 shapes: nothing but empty objects where the read keeps an array, a body padded with bytes the types skip, a key of letters, of escapes and of invalid UTF-8, and a field past its bound in each of those;
- `TestMeasureTheLiveHeapOfAPassWhoseEveryReadIsAtItsWorst` runs a pass of `health-nodes`, with its Lease read, its two lists and its renewal, and a pass of `health` over a held restore, the seven lists answered as they come and together, every answer a body of 8 MiB;
- `TestMeasureTheLiveHeapOfAReadWhoseAnswerIsCutAtTheBoundWithHeadersAtTheirs` reads an answer of 16 MiB, which the cap cuts at 8 MiB, 100 times in a process, with the headers of a plain answer, with distinct names filling the bound, about 13,600 field lines ended by a line feed, and with the heaviest head the scan of the argument above found, 14,600 announced names and the field lines the rest of the 64 KiB buys in a chunked head, and, with that head, an answer of 8 MiB read whole, a full block of 1,036 trailers after it, which the cap does not cut and which ends in the Lease it decodes;
- `TestMeasureTheLiveHeapOfAPassOverAPageOf128000EmptyWebhooks` runs a pass over a held restore whose webhook lists answer 500 configurations of 256 empty webhooks;
- `TestMeasureTheLiveHeapOfPassesOverTenantsPaddedToTheirBounds` runs passes over a tenant padded to its bounds, with every page of Leases and of Nodes just under 8 MiB and the default `health.maxNodes`, one pass and 100 at once on 100 tenants;
- `TestMeasureTheBytesOfAPageOf100KubeletNodesWithAndWithoutGzip` lists 100 of the repository's kubelet Nodes from envtest's kube-apiserver with and without `Accept-Encoding: gzip` and logs the bytes of each, which [the decision](decisions/tenant-clients-speak-http1.md) gives as the cost of asking for no compression.
  Its command is the second below, and it gives 750,385 bytes with 20,839 to 23,707 gzipped in twelve runs, 32 to 36 times fewer, since the size gzip reaches follows the names and UIDs the API server draws.
  The uncompressed size carries the name of the test binary, which each Node's `managedFields` names as its manager: `go test`'s binary, `health.test`, gives 750,385 bytes, and a binary of a name five bytes longer 750,885.

The figure they compare is the heap in use.
The live heap is what the last collection marked, objects allocated during it included, so it can read above anything alive at once: in 1,200 cut answers with the headers at their bound it read up to 29.6 MiB, where the heap in use did not pass 21.6 MiB.

```
GOTOOLCHAIN=go1.27.4 LODIA_MEASURE_HEAP=1 KUBEBUILDER_ASSETS="$(go tool setup-envtest use 1.35.0 -p path)" go test -count=1 -v -run TestMeasureTheLiveHeap ./internal/controller/health/
```

```
GOTOOLCHAIN=go1.27.4 LODIA_MEASURE_HEAP=1 KUBEBUILDER_ASSETS="$(go tool setup-envtest use 1.35.0 -p path)" go test -count=1 -v -run '^TestMeasureTheBytesOfAPageOf100KubeletNodesWithAndWithoutGzip$' ./internal/controller/health/
```

These are measurements, not worst cases: the sampler reads the heap when it can, and a peak it misses is a peak it does not report, so each figure is a floor of what the read or the pass held, and the structural figures above are the ceiling.
The runs below are on go1.27.4, `go version go1.27.4 darwin/arm64`, on 16 cores of an Apple M4 Max; each is a process of its own, `-count=1`, and each cut shape runs 100 times in it.

| the measure | runs | live heap | heap in use | structural bound |
|---|---|---|---|---|
| one read, the most of 47 shapes | 12 | 8.1 to 20.4 MiB | 20.5 to 20.6 MiB | 25.9 MiB |
| a read whose answer of 16 MiB is cut | 1,200 | 12.5 to 28.5 MiB | 20.5 MiB | 25.9 MiB |
| the same, headers at their bound | 1,200 | 13.6 to 25.5 MiB | 21.6 MiB | 25.9 MiB |
| the same, the heaviest head | 1,200 | 18.1 to 26.2 MiB | 18.2 to 18.3 MiB | 25.9 MiB |
| a read of an answer of 8 MiB whole, the heaviest head and a full block of trailers | 1,200 | 18.6 to 18.7 MiB | 18.7 to 18.9 MiB | 25.9 MiB |
| one pass of `health-nodes`, the Lease read, the two lists one after the other and the renewal | 12 | 12.2 to 20.3 MiB | 20.2 to 20.3 MiB | 29.9 MiB |
| one pass of `health` over a held restore, seven answers as they come | 12 | 50.3 to 106.8 MiB | 78.4 to 130.9 MiB | 181.3 MiB |
| the same, its seven lists answered together | 12 | 69.5 to 103.1 MiB | 94.4 to 143.2 MiB | 181.3 MiB |
| one pass of `health` over 500 configurations of 256 empty webhooks, named with 253 bytes, one list or both | 12 | 1.3 to 1.8 MiB or 1.0 to 2.5 MiB | 2.8 to 3.6 MiB or 3.0 to 4.5 MiB | |
| the same, named with 2,048 bytes | 12 | 1.6 to 3.0 MiB or 4.1 to 5.6 MiB | 3.1 to 4.4 MiB or 5.9 to 7.0 MiB | |
| one pass over a tenant padded to its bounds, 62 responses | 12 | 5.4 to 21.5 MiB | 13.4 to 29.7 MiB | 29.9 MiB |
| 100 passes at once on 100 tenants | 12 | 0.76 to 0.83 GiB, 7.7 to 8.5 MiB a pass | 0.88 to 0.94 GiB | 2.92 GiB |

The 100 passes at once open 100 connections to one listener, whose listen queue is 128 (`kern.ipc.somaxconn`); the runs above ran one at a time.
The closest any measure came to its bound is 0.2 MiB, the pass over a tenant padded to its bounds, at 29.7 MiB of 29.9 in one run whose pass took 5.8 s, where the other eleven took 1.2 to 1.4 s and held 13.4 to 24.7 MiB; of the three held to a bound, the cut answer with the headers at their bound came closest, 4.26 MiB, at 21.64 MiB of 25.9.
No run put a pass at the ceiling of its reads, since their chunks do not all peak together.
A first pass of `health-nodes` over 5,000 Nodes and their 5,000 Leases, the most `health.maxNodes` counts by default, took 231, 250 and 240 ms in three runs on go1.27.4, and a pass over 5,001 Nodes, which stops at the bound, 245, 251 and 243 ms (`TestATenantOfMaxNodesNodesIsCountedWholeAtTheOperatorsTimeout`, on envtest, on 16 cores of an Apple M4 Max, one run at a time).
The race detector slows it elevenfold, to 2.78, 2.74 and 2.75 s for 5,000 Nodes and 2.73, 2.67 and 2.70 s for 5,001, in three runs of `TestATenantOfMaxNodesNodesIsCountedWholeUnderTheRaceDetector`, which counts the same tenant with a `Timeout` of a minute, against the operator's of 5 s.
That first test is built without the race detector, and `make test` runs it in a step of its own.
Between passes it keeps at most `health.maxNodes` Lease versions and Node summaries per tenant ([review checklist](review-checklist.md), item 10).
The tenant's administrator can have any server answer the lists, so the pass bounds every string it keeps itself:
- a Lease or a Node named with more than 253 bytes is not kept; no real object has such a name ([validation.go](https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/util/validation/validation.go#L190-L191));
- a Lease version keeps a digest of its `resourceVersion`, 64 bits, whatever the form of the version;
- a Node summary keeps a kubelet version only up to 64 bytes and a Ready status only if it is `True`, `False` or `Unknown`: the tenant's administrator writes both, and [`ValidateNodeUpdate`](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/apis/core/validation/validation.go#L7666-L7738) checks neither.

With every string at its bound a Lease version takes a name of 253 bytes and a map slot of 48 bytes (key header, digest and time), and a Node summary 72 bytes, a name of 253 bytes and a kubelet version of 64.
A tenant at the default `health.maxNodes` of 5,000 keeps 5,000 of each, 3.4 MiB of live heap (3.43 to 3.44) as `TestWhatASamplingKeepsRestsOnItsOwnBoundsAndNotOnWhatTheServerAnswers` measures in three runs with names of 253 bytes and versions at their raw bounds: what the lists answer does not change it.
A tenant has two clients of Health's, `health-nodes`' and `health`'s, and each keeps one connection idle between passes: 2 in all, each 2 MiB by the rule of the derivation.
Tenant's client and PKI's keep one each for the 90 s after a pass, which each makes every 10 minutes.
A tenant at rest keeps at most 4 MiB of summaries, 4 MiB of connections and 0.1 MiB of the copies of its access Secrets and of the clients Tenant and PKI keep, 8.1 MiB, and 4 MiB of connections more for 90 s of every 10 minutes.
The copies of its five Secrets hold 13,766 to 13,948 bytes on envtest's PKI (`TestMeasureWhatTheCopiesOfATenantsAccessSecretsHold`, 200 tenants, three runs, live heap after a collection) and each of the two clients 10,560 to 10,606 bytes, 10.3 KiB, the kubeconfig it was built from, 2,148 to 2,156 bytes, included (`TestMeasureWhatAKeptClientOfATenantHolds`, 200 tenants, three runs): 34 KiB in all, 10.0 MiB at 300 tenants.
The connections of a pass are those 2 and the ones it dials: the figure of a pass counts them with its reads, and the figure at rest counts them idle, so that no connection is counted twice.

## Scale

`test/fleet` runs the operator, every controller as `operator.Setup` registers them and in a process of its own, against envtest's API server and a fleet of gateway `ControlPlane`s on one Gateway, every connection to a tenant dialed to stand-ins through `Inputs.Dial`, and reports what the operator asks of the API server, how often it passes each tenant and what it holds.
One knob sets the size of the fleet, the other the share of its tenants that hang in one phase:

```
make fleet FLEET_TENANTS=1000 FLEET_HANGING=0.1
```

A run needs a checkout, the Go of `go.mod`, setup-envtest's assets of Kubernetes 1.35.0, which `go tool setup-envtest` fetches on the first run, 157 MB, and etcd's release binary at `versions.EtcdVersion`, which `make fleet` fetches into `work/etcd`, 25 MB, for the one member the samples read; it needs no Docker and no kube context, since envtest starts a kube-apiserver and an etcd of its own and nothing reads a kubeconfig.
It writes the report, the operator's log and the stand-ins' log to `work/fleet/`.
At 300 tenants its process tree held 4.4 GiB at the most, the kube-apiserver 2.6 GiB of it, and took up to 13 cores while it created the fleet and in the wave and about one at rest, on 16 cores of an Apple M4 Max with `GOMAXPROCS=8`.
At 1,000 tenants on Linux the kube-apiserver held 6.0 GiB at the most, etcd 0.9 GiB and the operator 1.6 GiB, so a run of 1,000 wants 16 GiB of memory; it took 26 minutes on 16 vCPUs.
`nightly-fleet` runs 300 tenants every night on GitHub's `ubuntu-24.04` runner, 4 CPUs, 16 GB and 14 GB of disk ([runners](https://docs.github.com/en/actions/reference/runners/github-hosted-runners)), 3.6 times the memory the tree takes, and any number on demand; a run of 1,000 is by hand.

| stand-in | for | leaves out |
|---|---|---|
| one TLS listener that tells the tenant and the path from the name a handshake asks for, and presents the certificate PKI wrote for that path | each tenant's API server behind its Service and the Gateway, lodia-tunnel and konnectivity-server | the network and the Gateway's listener; HTTP/2, which PKI's and Tenant's clients would speak to a kube-apiserver |
| leader Leases renewed every 2 s, three node Leases renewed every 10 s and three kubelet Nodes | the tenant's controller manager, scheduler and kubelets | tenants of many nodes |
| a store of what PKI and Tenant apply, under the field manager that applies it, with every Deployment and DaemonSet rolled out, and the discovery envtest serves | the tenant's API server and controllers | validation, admission and the merges of several field managers |
| Deployments and StatefulSets whose status follows their spec | the management cluster's controllers and kubelets | pods |
| an etcd-druid that serves a new `Etcd`, and a request to reconcile one, with a ready status, and writes new timestamps into every status every 15 s | etcd-druid | the etcd's pods, volumes and snapshots |
| a Gateway that accepts every route | the Gateway's implementation | `attachedRoutes` and the data path |
| one etcd member that every sample reads, after the two Secret reads of `etcddruid.Engine.Dial` | each tenant's etcd | TLS to etcd |
| the operator as its ServiceAccount, bound to the chart's ClusterRoles, under the API server's priority and fairness | the operator's identity | leader election and the scrape of Lodia's collector |

A run creates the fleet and waits until every `ControlPlane` is Ready; it measures the fleet at rest over a minute, one period of the etcd sampler, once the idle connections of the creation have closed, and fails if that minute holds a read of a Secret, then the idle connections, one `ControlPlane` updated and every one at once, a batch of gateway tenants beside the routes of the fleet, with the operator stopped the lists that a gateway tenant's pass, a slot's count and an operator's first grant and first route write take, a restart, a wave of a new revision with a slot for every tenant, the most a wave writes at once, a share of the tenants hanging on every path, a tenth of them, at most 100, answering their lists of Leases and Nodes at Health's bounds, and 10 minutes of a wave at the default slots.
Between them it waits until the operator has settled: for 5 s, no controller but the periodic ones has a request ready in its queue and the operator sends no write, so that the passes of each tenant's timers, Health's, the etcd sampler's, and Tenant's and PKI's every 10 minutes, which are picked up as they fall due and write nothing, do not keep a large fleet from settling.
The requests of a change, one update, every update, a restart and the wave at the default slots, are given also less what the tenants of the fleet send at rest in as long, by the rate of a tenant at rest times the tenants the fleet has then, one for one tenant's namespace, since the periodic reads of the window are not the change's; the subtraction is made for each kind of request, and a kind the window sent less of than its rest nets nothing, not less than nothing.
The operator serves what it counts, its requests by verb and resource, its passes by controller, its heap and its CPU, and the test reads its resident set with `ps`.
The runs below are on go1.26.11, one at a time: on Linux, a VM of 16 vCPUs and 64 GB, `n2-standard-16`, Ubuntu 24.04, with `GOMAXPROCS=8`, 1 run of 100 tenants and 2 of 1,000; on 16 cores of an Apple M4 Max with `GOMAXPROCS=8`, 2 runs of 300; and on the nightly runner, 2 runs of 300 at its 4 CPUs.
The Datastore controller has since read its `ControlPlane` from the API server at the top of each pass and locked its status applies on that read ([independent-controllers](decisions/independent-controllers.md)): the table's last two rows are from a run of 300 on the runner after that, on go1.27.4, and the other rows' requests are from before it, one fewer for each pass of the Datastore controller.
Workloads has since applied konnectivity's own Service, `<cp>-konnectivity`, beside the API server's on each pass that is not held ([api-exposure](decisions/api-exposure.md)), one `patch services` more for each such pass: in a run of 20 tenants on the Mac, one update took 20 requests where it took 19 just before, and every update 400 where it took 380, so every row's requests are from before it, one fewer for each pass of Workloads that is not held; a `ControlPlane` was 11,498 bytes of JSON in both runs.
A window of a few seconds can hold more of the periodic reads of Secrets than their average at rest: the 18 to 20 requests of one update on the runner and at 1,000 tenants on Linux, and the runner's 5,400 to 5,760 of every update, hold 2 and 359 such reads more.
Each nightly run writes its report into the summary of its workflow run.

| | 100 tenants, Linux | 300 tenants, the Mac | 300 tenants, the runner | 1,000 tenants, Linux |
|---|---|---|---|---|
| every `ControlPlane` Ready after the creation | 27 s | 42 to 45 s | 1 min 59 s to 2 min 17 s | 4 min 39 s to 4 min 42 s |
| requests to the API server at rest | not measured | not measured | 0.0 to 0.1 a second over a minute, watches only, and no read of a Secret (the `fleet` job at 22e953b and 4f97d79) | not measured |
| passes at rest | 20 a second of `health` and of `health-nodes`, 1.7 of `datastore-sample` | 60, and 5.0 | 60, and 5.0 | 200, and 16.7 |
| a tenant passed by `health` and by `health-nodes` at rest | every 5.0 s, 5.02 s at the most | every 5.0 s, 5.02 to 5.05 s at the most | every 5.0 s, 5.05 to 5.06 s at the most | every 5.0 s, 5.04 to 5.06 s at the most |
| the operator at rest: resident set, heap in use, live heap, stacks | 171 MiB, 85 MiB, 38 MiB, 10 MiB | 346 to 398 MiB, 198 to 219 MiB, 94 to 97 MiB, 18 to 20 MiB | 343 MiB, 223 to 225 MiB, 92 to 94 MiB, 19 to 20 MiB | 877 to 886 MiB, 641 to 684 MiB, 288 to 297 MiB, 40 to 42 MiB |
| idle connections at rest, one for each client of each tenant, and what each holds of live heap and stacks | 200; 49 KiB | 600; 42 to 48 KiB | 600; 53 KiB | 2,000; 26 to 43 KiB |
| a handshake more, when every answer closes its connection, in the operator's CPU | 1.43 ms | 0.51 to 0.65 ms | 0.81 to 0.87 ms | 1.68 to 1.70 ms |
| a `ControlPlane`, as JSON | 10,604 bytes, 4,712 of status and 5,209 of `managedFields` | the same | the same | the same |
| one `ControlPlane` updated, a label | one pass of PKI, Lifecycle, Workloads and the Datastore controller; 18 requests besides the reads of the window at rest | the same | the same, 18 to 20 | the same, 18 to 20 |
| every `ControlPlane` updated at once: settled in, requests besides those at rest | 2 s, 1,821 | 3 s, 5,400 | 11 s, 5,400 to 5,760 | 22 s, 18,002 to 18,004 |
| a batch of gateway tenants beside the routes of the fleet: every route Accepted, every one Ready, the median and the most | 5 beside 300 routes: 0.5 s; 2.5 s | 15 beside 900: 0.5 and 1.0 s; 2.5 and 3.0 s | 15 beside 900: 4.1 to 4.2 and 5.2 to 5.6 s; 8.7 to 8.8 and 9.8 s | 50 beside 3,000: 10.0 to 10.6 and 11.5 to 12.2 s; 15.2 to 15.8 and 17.8 to 17.9 s |
| a list of every `ControlPlane` from the cache with copies, a gateway tenant's pass | 0.74 ms, 0.9 MiB allocated | 0.64 to 0.66 ms, 2.8 MiB | 1.03 to 1.50 ms, 2.8 MiB | 8.85 to 9.73 ms, 9.2 MiB |
| the same without copies, a slot's count | 0.03 ms, 0.1 MiB allocated | 0.02 ms, 0.2 MiB | 0.02 to 0.04 ms, 0.2 MiB | 0.23 to 0.25 ms, 0.7 MiB |
| an uncached list of every `ControlPlane`, an operator's first grant | 58 ms, 1.1 MiB on the wire, 4.3 MiB allocated | 67 to 68 ms, 3.2 MiB, 13.2 MiB | 103 to 106 ms, 3.2 MiB, 13.2 MiB | 585 to 592 ms, 10.7 MiB, 43.7 MiB |
| an uncached list of every `TLSRoute`, an operator's first route write on a Gateway | 37 ms, 315 routes, 0.6 MiB on the wire, 2.8 MiB allocated | 37 to 38 ms, 945 routes, 1.7 MiB, 8.4 MiB | 58 to 67 ms, 945 routes, 1.7 MiB, 8.4 MiB | 351 to 354 ms, 3,150 routes, 5.6 MiB, 28.1 MiB |
| a restart: settled in, requests besides those at rest, heap in use at the most | 3 s, 2,878, 118 MiB | 3 s, 8,598 to 8,602, 243 MiB | 16 s, 7,927 to 7,942, 272 to 273 MiB | 43 to 44 s, 24,298 to 24,422, 911 to 927 MiB |
| a wave with a slot for every tenant: every tenant on the revision and Ready, settled | 9 s, 54 s | 14 to 23 s, 59 s to 1 min 8 s | 1 min 5 s to 1 min 7 s, 1 min 50 s to 1 min 52 s | 2 min 26 s to 2 min 27 s, 3 min 12 s |
| the wave's status writes, and its most in a second | 915, 114 | 2,938 to 2,994, 344 to 357 | 2,839 to 2,848, 62 to 67 | 9,822 to 9,863, 109 to 116 |
| the wave's peak: resident set, heap in use, live heap | 228 MiB, 139 MiB, 78 MiB | 450 to 483 MiB, 339 to 349 MiB, 186 to 195 MiB | 553 to 580 MiB, 416 to 420 MiB, 231 to 246 MiB | 1,443 to 1,511 MiB, 1,190 to 1,260 MiB, 646 to 671 MiB |
| a wave at the default 5 slots, from its second minute to its tenth: tenants granted a minute, requests a second besides those at rest | 5.0, 11.9 | 5.0, 12.8 to 13.5 | 5.0, 10.6 to 11.4 | 5.0, 11.0 to 11.1 |
| a tenth of the tenants hanging: an honest tenant passed by `health`, by `health-nodes`, the median and the most | 11 of 105: 5.0 and 5.1 s; 5.0 s | 32 of 315: 5.0 s; 5.0 s | 32 of 315: 5.0 and 5.1 to 5.2 s; 5.0 and 5.1 s | 105 of 1,050: 5.0 and 5.5 to 5.6 s; 5.0 and 5.2 to 5.3 s |
| a tenth of the tenants at Health's bounds: resident set, heap in use at the most | 385 MiB, 244 MiB | 804 to 877 MiB, 233 to 374 MiB | 533 to 548 MiB, 344 to 382 MiB | 1,590 to 1,596 MiB, 978 to 1,282 MiB |
| with the Datastore controller's read at the top of its pass, the requests besides those at rest: of one update, of every update, of a restart, and a second in a wave at the default 5 slots | not measured | not measured | 19, 5,700, 7,978, 12.6 | not measured |
| the Datastore controller's status applies that conflicted: at rest, on one update, on every update, on a restart; in a wave with a slot for every tenant; in a wave at the default 5 slots, from its second minute to its tenth | not measured | not measured | none; 13, of 1,685 passes of the Datastore controller; 74, of about 300 | not measured |

What the numbers answer:
- **Secret reads.**
  Tenant, `health`, `health-nodes` and `etcddruid.Engine.Dial` read the access Secrets from memory for as long as their `resourceVersion` stays ([decision](decisions/one-client-for-a-tenant.md)), so that a tenant at rest sends the API server no read of a Secret: the runner's 300 tenants sent it none over a minute at rest, in 0.0 to 0.1 requests a second in all, watches only.
  PKI's passes over each tenant every 10 minutes read: its two lists of the namespace's Secrets without the cache, the labelled ones whole and every one's metadata, about 3.3 a second at 1,000 tenants, none of which the minute at rest held.
- **What a change costs.**
  One `ControlPlane` updated costs one pass each of PKI, Lifecycle, Workloads and the Datastore controller, 19 requests to the API server besides the reads of its window at rest and PKI's three bindings in the tenant, one of them the Datastore controller's read of the `ControlPlane`; `health` and `health-nodes` pass only on what they read, and Tenant only on its inputs.
  Every `ControlPlane` updated at once costs the same 19 for each, 5,700 at 300 tenants on the runner; at 1,000 tenants the 18 of before that read cost 18,000, settled in 22 s.
  A restart costs each tenant a pass of every controller and of each periodic one as it starts, and 23 to 27 requests besides those of as long at rest, of which 4 to 8 reads of Secrets; it settled in 43 to 44 s at 1,000 tenants.
  A wave costs each tenant about 29 passes of PKI, Lifecycle, Workloads, the Datastore controller and Tenant, and 9.4 status writes; with a slot for every tenant the 1,050 were on the new revision in 2 min 26 s to 2 min 27 s and free of their slots 45 to 46 s later, the settling.
- **The Datastore controller's lock.**
  Its status applies carry the `resourceVersion` of its read at the top of the pass, so a status write of another controller between the two conflicts, and the pass runs again a second later, with no error unless it has another ([independent-controllers](decisions/independent-controllers.md)).
  At 300 tenants on the runner none conflicted at rest, on one update, on every update or on a restart; 13 of the Datastore controller's 1,685 passes conflicted in a wave with a slot for every tenant, and 74 of its about 300 from the second minute to the tenth of a wave at the default 5 slots.
  That wave granted 5 tenants a minute, as before the read, and sent 12.6 requests a second besides those at rest, against 10.6 to 11.4 in the runner's runs before it.
- **A gateway tenant's pass.**
  Its list of every `ControlPlane` from the cache with copies took 8.9 to 9.7 ms and allocated 9.2 MiB at 1,050 tenants, 9 KiB a tenant; Workloads' mappers of route, Gateway and `ControlPlane` events take the same list for each event.
- **Route writes.**
  A route's write reads the route under its name from the API server and the routes that may hold its hostname from the cache's index, and waits until the cache holds what it wrote, one at a time on a Gateway ([api-exposure](decisions/api-exposure.md)): an operator lists every `TLSRoute` from the API server for its first write on a Gateway, and again after a write whose outcome is unknown or that its cache did not show within 10 seconds, 351 to 354 ms for 3,150 routes.
  Its cost does not grow with the fleet, but the writes of one Gateway still go one after another: a batch of 50 tenants, 150 writes beside 3,000 routes, had every route Accepted 11.5 to 12.2 s after it began, about 77 to 81 ms a write, and the creation of 1,000 tenants, 3,000 writes, every one Ready 4 min 39 s to 4 min 42 s after it began, about 93 to 94 ms a write with the API server busier.
- **A slot of the fleet.**
  A grant counts the fleet from the cache without copies, 0.23 to 0.25 ms at 1,050 tenants, and waits until the cache holds it; an operator lists every `ControlPlane` from the API server for its first grant, and again after a grant whose outcome is unknown or that its cache did not show within 10 seconds, 585 to 592 ms, 10.7 MiB on the wire and 43.7 MiB allocated at 1,050 tenants ([upgrades-and-maintenance-windows](decisions/upgrades-and-maintenance-windows.md)).
  With a slot for every tenant the wave of 1,050 granted them in 2 min 26 s to 2 min 27 s, one list of the fleet in all.
  At the default 5 slots the wave granted 5 tenants a minute at every size, each slot freed at the end of its settling, 45 s, so a wave of 1,000 tenants takes about 3.3 hours; the 1,000 tenants that waited were passed by Lifecycle every 30 s, 35 passes a second, each counting the fleet from the cache, which sends the API server nothing: the wave's 11.0 to 11.1 requests a second besides those of the 1,050 tenants at rest, 10.6 to 13.5 at 100 and 300 tenants, held no list of the fleet: they were the writes and reads of the 5 tenants rolling at a time, 0.9 status writes a second among them.
- **Tenants that do not answer.**
  A pass of `health` over a tenant that hangs holds its worker for one `Timeout`: its probes run at once, and once that of the in-namespace Service fails it reads nothing more in the tenant.
  Its 100 workers by default hold the hanging tenants of a tenth of the fleet, 50 on average and 100 when they hang together: with 105 of 1,050 hanging an honest tenant was passed every 5.0 s at the median and 5.5 to 5.6 s at the most, within the 10 s of a `health.period` and a `Timeout` that Lifecycle's settling counts for each pass.
  A pass of `health-nodes` over a tenant that hangs holds its worker for the `Timeout` of its read of the controller manager's Lease, and comes back a `health.period` after it ends, as a pass of `health` does, so its 100 workers by default hold the same: 50 hanging tenants on average and 100 when they hang together.
  With 105 of 1,050 hanging it sampled an honest tenant every 5.0 s at the median and 5.2 to 5.3 s at the most, within the 12.6 s the hold keeps for a delay in Health's queue ([controller-manager-hold](decisions/controller-manager-hold.md)).
  `controllers.health.concurrentSyncs` and `controllers.healthNodes.concurrentSyncs` set them ([README](README.md)); each worker costs 25.9 MiB and 29.9 MiB of the worst case below.
- **The status.**
  A `ControlPlane` is 10.6 KB of JSON, half of it `managedFields`, under a hundredth of etcd's limit on an object; at rest the controllers write no status, since each writes only a change, and a wave writes 9.4 statuses a tenant, 109 to 116 in its busiest second with every tenant in a slot and about one a second at the default 5 slots.
  Splitting `status` into an object of its own would spare the watchers of the `ControlPlane` a copy of 10.6 KB for each of those writes and cost a second object, its writes and its ownership for every tenant: keep `status` where it is, and look again when a field of it grows with a tenant's nodes or objects.

The operator's memory:
- At rest on Linux the operator holds about 0.64 MiB of heap in use for each tenant beside about 20 MiB of its own, and 0.79 MiB of resident set beside about 90 MiB; macOS keeps memory the heap gave back in the resident set, which makes its figure larger.
- An idle connection holds 26 to 53 KiB of live heap and stacks, measured by the drop when every answer closes its connection, and a handshake more costs 0.5 to 1.7 ms of CPU.
  Each tenant client keeps one connection idle between passes and closes the others as they are given back, for client-go's 90 s at most: 2 for a tenant at rest, about 0.1 MiB, where 9 were possible before, and a held restore's pass dials six, 3 to 10 ms of CPU each pass; keeping none would cost every tenant two handshakes every 5 s, about 0.7 of a CPU at 1,000 tenants by the measure there; Tenant's client and PKI's keep one each for 90 s after a pass every 10 minutes.
  By the rule of [Capacity](#capacity), 2 MiB for each connection, a tenant at rest keeps at most 8.1 MiB, and 12.1 MiB for 90 s of every 10 minutes.
  The runner's live heap at rest at 300 tenants was 104.7 MiB in the `fleet` job at 22e953b and 111.9 MiB at 4f97d79, beside the 91.6 and 93.8 MiB of the two runs of the runner's column above, which were taken before Tenant and PKI kept a client for each tenant and the access Secrets' copies were kept.
  Two runs of nearly the same code spread by 7.2 MiB, so a point sample of the live heap cannot attribute the rise.
  The two structural measures of [Capacity](#capacity), `TestMeasureWhatTheCopiesOfATenantsAccessSecretsHold` and `TestMeasureWhatAKeptClientOfATenantHolds`, put the copies and the clients at 34 KiB a tenant, 10.0 MiB at 300 tenants.
- Each pass of `health-nodes` reads its two lists one after the other, which halves the worst case of 100 passes at once at Health's bounds: 2.92 GiB, 29.9 MiB a pass, where the two lists at once make 5.45 GiB; the 100 passes measured 0.88 to 0.94 GiB of heap in use ([Capacity](#capacity)).
  It costs a tenant of 5,000 Nodes about 25 ms every 30 s: a first pass over it took 295 to 305 ms, and 270 to 285 ms with the two lists at once, three runs each on go1.26.11.
  Fewer workers would cost every tenant the samples that hanging tenants delay, and a shared bound on responses in flight would still leave the heads and the margins of every read in flight, 5.5 MiB each, unbounded, and let as many slow tenants as it has places stall every other read.
- The chart's requests fit about 100 tenants, by the run of 100 on Linux above: 512 MiB of memory, over a resident set of 171 MiB at rest and 385 MiB at the most with a tenth of the tenants at Health's bounds, and 300 millicores, over 0.23 of a CPU at rest; it sets no CPU limit.
  Its memory limit, 10 GiB, covers what does not grow with the fleet, Health's worst case at its default workers, 6.97 GiB, and Tenant's and PKI's, 0.53 GiB ([Capacity](#capacity)), beside the resident set of those 100 tenants at its most, 7.9 GiB in all, with more than a quarter of room; `GOMEMLIMIT`, 9 GiB, is a GiB under the limit, for what the Go runtime does not count, and above that sum.
  A platform with more tenants sets `resources` and `goMemLimit` by the table below, from the runs above, the resident set at its most with a tenth of the tenants at Health's bounds and the CPU at rest with room, and the limit over Health's worst case, Tenant's and PKI's and that resident set with at least a quarter of room; one that raises `controllers.healthNodes.concurrentSyncs`, `controllers.health.concurrentSyncs`, `controllers.tenant.concurrentSyncs` or `controllers.pki.concurrentSyncs` raises the limit by 29.9, 25.9, 28.3 or 25.9 MiB for each worker.
  The room is the limit over that sum less one, from the highest resident set of a row's runs: 27.0% at 100 tenants (385 MiB), 31.6% at 300 (the Mac's 877 MiB; 35.3% for the runner's 642.6 MiB, the higher of its two runs at 22e953b and 4f97d79) and 32.5% at 1,000 (1,596 MiB).

| tenants | memory request | CPU request | memory limit | `goMemLimit` |
|---|---|---|---|---|
| about 100, the chart's | 512 MiB | 300m | 10 GiB | 9GiB |
| 300 | 1 GiB | 750m | 11 GiB | 10GiB |
| 1,000 | 2.5 GiB | 3 | 12 GiB | 11GiB |

## Upgrading Lodia

Name the version, since Helm resolves a chart that no `--version` names to the newest release and skips pre-releases, and every release is one for now ([constraints.go](https://github.com/Masterminds/semver/blob/v3.5.0/constraints.go#L521-L526)):

```sh
helm upgrade lodia oci://ghcr.io/lodia-io/charts/lodia --version 0.1.0-alpha.3 -n lodia-system
```

The chart upgrades the CRDs first (served versions are only added, never removed, within a major), then the operator.
A tenant renders with the new release once Lifecycle grants it the operator revision: in its window, `fleet.maxConcurrentRollouts` tenants at a time, each keeping its slot until it has rolled out and stayed `Ready` for the settling time, or at once when its owner edits its spec or sets a new `lodia.io/maintain-requested-at` ([the rules](decisions/upgrades-and-maintenance-windows.md#decision)).
A release that breaks tenants stops once as many are `MaintenanceFailed` as the limit, and the next release, a rollback included, reaches them at once.
The release notes hold the chart's reference, the four digests and GitHub's list of the merged pull requests by their titles, a breaking change marked with `!` ([releases-and-support](decisions/releases-and-support.md)).
Rolling back the chart is safe while the CRDs did not add a stored version; to the tenants it is one more revision.
A `ControlPlane` stored with an `extraArgs` flag the new schema refuses keeps that list while it is unchanged, and the next change to the list must drop the flag.

## Support policy

| what | supported |
|---|---|
| Tenant Kubernetes versions | the minors the Kubernetes project maintains, today 1.35, 1.36 and 1.37; a minor leaves Lodia's version table with the first release after it leaves upstream support, and stays renderable for one more release, only as the source of an upgrade; tenants are warned in `Progressing`'s message from 60 days before its end-of-support date, and by [`LodiaKubernetesEndOfSupport`](#lodiakubernetesendofsupport) from 30 days before |
| Management cluster | a maintained minor with the CEL features the CRDs use: 1.35 or newer today |
| Lodia versions | until 1.0, the latest minor gets fixes; from 1.0, the two latest minors |
| API versions | `v1alpha1` may change incompatibly until the maintainers declare it frozen, and only by addition from then on; a later version keeps its shape and converts with no webhook ([one-controlplane-per-cluster](decisions/one-controlplane-per-cluster.md#consequences)) |
