// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// The labels, annotations and finalizers Lodia's controllers and its users share, each with its writer.
const (
	// ControlPlaneLabel marks every object Lodia creates for a control plane; its value is the ControlPlane's name.
	// Every controller writes it on its objects; the operator's cache holds only labelled objects, and a platform's log collector routes the tenant's containers by it with ComponentLabel and the pod's namespace.
	ControlPlaneLabel = "lodia.io/control-plane"

	// ManagedByLabel: ManagedBy marks every object Lodia creates inside a tenant cluster, not kube-apiserver's kube-system/extension-apiserver-authentication, of which Tenant writes two keys.
	ManagedByLabel = "app.kubernetes.io/managed-by"
	ManagedBy      = "lodia"

	// ComponentLabel, written by the builder on the control plane's pods, names their component; etcd's NetworkPolicy admits the pods of APIServerComponent and RehearsalComponent by it, and a platform's log collector routes the tenant's containers by it with ControlPlaneLabel and the container's name.
	ComponentLabel = "app.kubernetes.io/name"

	// ControlPlaneUIDLabel, written by the builder, on an etcd claim keeps a ControlPlane recreated under the same name from starting on the old one's data; on the ConfigMap of a ControlPlane's public discovery documents it names the ControlPlane the documents are served for.
	ControlPlaneUIDLabel = "lodia.io/control-plane-uid"

	// DefaultClassAnnotation "true", set by the platform, makes a DatastoreClass the default.
	DefaultClassAnnotation = "lodia.io/is-default-class"

	// DatastoreClassAnnotation, written by the builder on an Etcd and its claims, records the class the Etcd was rendered from.
	DatastoreClassAnnotation = "lodia.io/datastore-class"

	// DatastoreClassGenerationAnnotation, written by the builder on an Etcd, records the generation of the class it was rendered from.
	DatastoreClassGenerationAnnotation = "lodia.io/datastore-class-generation"

	// DatastoreClassUIDAnnotation, written by the builder on an Etcd, records the UID of the class it was rendered from.
	DatastoreClassUIDAnnotation = "lodia.io/datastore-class-uid"

	// EtcdFormedAnnotation, written by the builder on an Etcd once DatastoreReady has seen a ready member of it, and kept from then on, tells an etcd that lost its quorum from one that never had it, for which the first Deployments wait.
	// Its value is the Etcd's UID, so a mark copied onto another Etcd counts for nothing.
	EtcdFormedAnnotation = "lodia.io/etcd-formed"

	// EtcdBirthAnnotation, written by the builder on the StatefulSet of a tenant's etcd, holds a JSON object whose from says what the first cluster begins from.
	// It is decided once, as the StatefulSet is created, and is missing where a volume of the etcd was left then, since the members start on what that holds.
	EtcdBirthAnnotation = "lodia.io/etcd-birth"

	// EtcdMembersAnnotation, written by the builder on the StatefulSet of a tenant's etcd, holds how many members are wanted, 1 or 3.
	EtcdMembersAnnotation = "lodia.io/etcd-members"

	// EtcdBornAnnotation, written by the members' controller on the StatefulSet of a tenant's etcd in the patch that first writes EtcdFormedAnnotation there, holds the ID of the first cluster that went on record.
	// A first cluster is begun only while it is missing.
	EtcdBornAnnotation = "lodia.io/etcd-born"

	// EtcdSeedingAnnotation, written by the members' controller on the StatefulSet of a tenant's etcd, holds a start that is under way as a JSON object: what the cluster begins from, the member that begins it, and the id of each EtcdStartAnnotation given for it.
	EtcdSeedingAnnotation = "lodia.io/etcd-seeding"

	// EtcdSaysAnnotation, written by the members' controller on the StatefulSet of a tenant's etcd, holds what each member says and how the last start ended, as a JSON object.
	// Each write wakes the builder, so it is written only when something in it changes.
	EtcdSaysAnnotation = "lodia.io/etcd-says"

	// EtcdStartAnnotation, written by the members' controller on a pod of a tenant's etcd, holds the permission for that member to begin without data, as a JSON object that the pod reads from a file.
	EtcdStartAnnotation = "lodia.io/etcd-start"

	// EtcdDataAnnotation "true", written by the members' controller on the claim of a tenant's etcd once its member has answered, says that the volume has held data.
	// No member votes without it, and it goes with the claim.
	EtcdDataAnnotation = "lodia.io/etcd-data"

	// EtcdReconcileRequestedAnnotation, written by the builder on an Etcd together with etcd-druid's druid.gardener.cloud/operation: reconcile, records the request as "<generation>/<operator revision>/<run ID>", the run ID being that of etcd-druid's status.lastOperation when the request landed, empty when it had written none; the request is served once etcd-druid's annotation is gone and a reconcile succeeded under another run ID.
	EtcdReconcileRequestedAnnotation = "lodia.io/etcd-reconcile-requested"

	// RestartTimeAnnotation, written by the builder, is a time, RFC 3339 in UTC.
	// On a Secret it is that of the last write for which a component that does not follow it while it runs has to restart.
	// In a component's pod template it is the newest of its Secrets' times, and status.components.<component>.restartTime has it once every pod does.
	RestartTimeAnnotation = "lodia.io/restart-time"

	// MaintainRequestedAtAnnotation, set by the platform on a ControlPlane, asks Lodia for the maintenance pending now, outside the window: each new value once, recorded in status.maintenance.lastHandled.
	MaintainRequestedAtAnnotation = "lodia.io/maintain-requested-at"

	// DeletionConfirmedAnnotation "true", set by the platform on a ControlPlane, on a Backup a restore could use, or on the CustomResourceDefinition controlplanes.lodia.io or backups.lodia.io, confirms its deletion: the chart's admission policies controlplanes.lodia.io, controlplanes-crd.lodia.io, backups.lodia.io and backups-crd.lodia.io refuse a delete of any of them without it, and no controller of Lodia reads or writes it.
	// Lodia's Cluster API provider sets it when its Cluster is deleted.
	DeletionConfirmedAnnotation = "lodia.io/deletion-confirmed"

	// OperatorRevisionAnnotation, written by the builder on its Deployments and on the Etcd, records the operator revision they were rendered with.
	OperatorRevisionAnnotation = "lodia.io/operator-revision"

	// MemberRestoreDetectionTimeAnnotation, written by the builder in the pod templates of the API server, the controller manager and the scheduler, is the status.memberRestore.detectionTime each restarts for; status.memberRestore.completionTime comes once every replica of the three runs it.
	MemberRestoreDetectionTimeAnnotation = "lodia.io/member-restore-detection-time"

	// DatastoreFinalizer, held by the builder, keeps a ControlPlane until its etcd is deleted, its snapshots deleted or kept as its class says, and its claims reclaimed; and keeps <cp>-etcd-backup, whose keys delete the snapshots, until the ControlPlane's own goes.
	DatastoreFinalizer = "lodia.io/datastore"

	// KeepSnapshotsAnnotation "true", set by a person on a ControlPlane or a Backup, keeps its snapshots in the store when it is deleted: the builder and the backup reconciler read it when they decide whether the prefix goes, and the deletion then finishes without it.
	KeepSnapshotsAnnotation = "lodia.io/keep-snapshots"

	// RestoresAnnotation, written by the builder and by the backup reconciler on a Backup, lists, comma separated, the UIDs of the ControlPlanes that restore from it whose restore the Backup's deletion waits for; each write is a patch locked on the Backup's resourceVersion.
	RestoresAnnotation = "lodia.io/restores"

	// SealedUIDAnnotation, written by the backup reconciler once a Backup is Completed, holds the Backup's UID.
	// A Backup that carries it under another UID, or without its Completed status, is a copy that came back without the status saying where its data is, and is never sealed again.
	SealedUIDAnnotation = "lodia.io/sealed-uid"

	// DecidedUIDAnnotation, written by the builder on a CredentialRotation once a Secret names the object or Lodia has refused it, holds the object's UID.
	// An object that carries it asks for nothing again, whatever UID it holds, since a restore through the API gives every object a new UID and no status.
	// Once set, the admission policy credentialrotations.lodia.io refuses to change or remove it.
	DecidedUIDAnnotation = "lodia.io/decided-uid"

	// RestoreSourceFinalizer, held by the backup reconciler, keeps a sealed Backup and its <backup>.encryption-config until every ControlPlane that still needs it, registered on it once its copy is marked as going, has an encryption configuration of its own and a completed restore, or lacks one once those keys are gone, and until its copy in the store is deleted or kept; one deleted before it is Completed waits for its copy alone.
	RestoreSourceFinalizer = "lodia.io/restore-source"

	// TokenRenewalTimeAnnotation, written by the component credential reconciler on a ComponentCredential's Secret, is when, RFC 3339 in UTC, the token in it is replaced.
	TokenRenewalTimeAnnotation = "lodia.io/token-renewal-time"

	// ComponentCredentialFinalizer, held by the component credential reconciler from its first write in the tenant, keeps a ComponentCredential until its ServiceAccount and binding are deleted there and its Secret in the namespace, or until its ControlPlane is gone.
	ComponentCredentialFinalizer = "lodia.io/component-credential"
)
