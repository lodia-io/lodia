# A platform may approve kubelets' certificates itself, and may only shorten their life

Decided 2026-12-08.

## Decision

- `controllerManager.extraArgs` may turn off `csrapproving`, the controller that approves the certificate of every kubelet.
  Then an approver of the platform's decides ([the guide](../operate/kubelet-certificates.md)).
- `cluster-signing-duration` may be from 10 minutes, the least that a request may ask for ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/apis/certificates/validation/validation.go#L214-L216)), to 720 hours, which is what Lodia sets without it.
- There is no field of Lodia's for either, and no approver.

## Why

- A machine that has left a cluster keeps its access for as long as its kubelet runs.
  Kubernetes approves each renewal without a look at the Node ([sarapprove.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/certificates/approver/sarapprove.go#L62-L117)).
  A kubelet that restarts even registers its deleted Node again ([kubelet_node_status.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kubelet_node_status.go#L49-L83)).
- Lodia cannot know which machines still belong to a tenant.
  The platform that owns them can.
- A flag of upstream's needs no care from minor to minor, and a field would.
- After a rotation of the kubelet signer, the old one is trusted for 30 days unless somebody asks for less ([a-new-ca-signs-at-once](a-new-ca-signs-at-once.md)).
  A certificate that lived longer could stop working before its kubelet renews it.
- The flag is the only place for a lifetime: a kubelet asks for none, and an approver cannot change a request ([strategy.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/registry/certificates/certificates/strategy.go#L104-L110)).

## Rejected

- **A list in Lodia's API of the nodes that may renew:** the platform would have to add each node when it joins, and take it out with its machine.
- **A longer life:** nothing needs it, and a rotation would cut such nodes off.
- **An identity that the cloud vouches for**, as on [GKE](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/shielded-gke-nodes): it needs a cloud behind every machine.
- **Nodes that the control plane creates, not the kubelet**, as on [GKE](https://docs.cloud.google.com/kubernetes-engine/security/control-plane-node-creation), too: upstream has no controller for it, and a machine without its Node would still renew its certificate.
- **Join tokens that end soon:** they stop only a kubelet whose certificate has expired already.
- **Deleting the machine before its Node**, as [Cluster API](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0-rc.1/core/reconcilers/machine/machine_controller.go#L624-L666) does: it helps only where the machine goes together with its node.

## Consequences

- An approval cannot be taken back ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/certificates/validation/validation.go#L301-L309)).
  So beside the automatic approver, a platform's could refuse only by being faster.
- With `csrapproving` off and no approver at work, no node joins, and running ones fall out as their certificates end.
- After a kubelet signer or a node's certificate leaked, the approval stays on: [the new signer signs](a-new-ca-signs-at-once.md) only once no API server takes a certificate of the old one.
  A request filed before that and approved later still gets one, so [the guide](../guides/rotate-credentials.md#when-the-nodes-have-to-join-again) has the open ones deleted.
- A node whose certificate ends while Health [holds the controller manager](controller-manager-hold.md) cannot come back before that ends, since the controller manager is what signs.
  The shorter the life, the shorter the cut that a node survives.

## Code

- `api/v1alpha1/controlplane_types.go` — the rules on `controllers` and `cluster-signing-duration`, held by `test/api/validation_test.go`.
- `internal/certs/certs.go` — `KubeletClientLifetime`, the 720 hours, from which a rotation counts its 30 days.
- `internal/controller/workloads/render.go` — the flag, held by `TestTheControllerManagerSignsForTheLifetimeExtraArgsGivesElseForLodias`.
