// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"maps"
	"slices"
)

// The labels, annotations and finalizers Lodia's controllers and its users share, each with its writer.
const (
	// ControlPlaneLabel marks every object Lodia creates for a control plane; its value is the ControlPlane's name.
	// Every controller writes it on its objects; the operator's cache holds only labelled objects, and a platform's log collector routes the tenant's containers by it with ComponentLabel and the pod's namespace.
	ControlPlaneLabel = "lodia.io/control-plane"

	// ManagedByLabel: ManagedBy marks every object Lodia creates inside a tenant cluster, not kube-apiserver's kube-system/extension-apiserver-authentication, of which PKI writes one key.
	ManagedByLabel = "app.kubernetes.io/managed-by"
	ManagedBy      = "lodia"

	// ComponentLabel, written by Workloads on the control plane's pods, names their component; the Datastore controller's etcd NetworkPolicy admits the pods of APIServerComponent and RehearsalComponent by it, and a platform's log collector routes the tenant's containers by it with ControlPlaneLabel and the container's name.
	ComponentLabel = "app.kubernetes.io/name"

	// ControlPlaneUIDLabel on an etcd claim, written by the Datastore controller, keeps a ControlPlane recreated under the same name from starting on the old one's data; on the ConfigMap of a ControlPlane's public discovery documents, written by Workloads, it names the ControlPlane the documents are served for.
	ControlPlaneUIDLabel = "lodia.io/control-plane-uid"

	// EtcdCertificatesLabel, written by PKI, marks an etcd certificate Secret with its generation, which the Datastore controller counts.
	EtcdCertificatesLabel = "lodia.io/etcd-certificates"

	// DefaultClassAnnotation "true", set by the platform, makes a DatastoreClass the default.
	DefaultClassAnnotation = "lodia.io/is-default-class"

	// DatastoreClassAnnotation, written by the Datastore controller on an Etcd and its claims, records the class the Etcd was rendered from.
	DatastoreClassAnnotation = "lodia.io/datastore-class"

	// DatastoreClassGenerationAnnotation, written by the Datastore controller on an Etcd, records the generation of the class it was rendered from.
	DatastoreClassGenerationAnnotation = "lodia.io/datastore-class-generation"

	// DatastoreClassUIDAnnotation, written by the Datastore controller on an Etcd, records the UID of the class it was rendered from.
	DatastoreClassUIDAnnotation = "lodia.io/datastore-class-uid"

	// EtcdFormedAnnotation, written by the Datastore controller on an Etcd once DatastoreReady has seen a ready member of it, and kept from then on, tells an etcd that lost its quorum from one that never had it.
	// Its value is the Etcd's UID, so a mark copied onto another Etcd counts for nothing.
	EtcdFormedAnnotation = "lodia.io/etcd-formed"

	// EtcdReconcileRequestedAnnotation, written by the Datastore controller on an Etcd together with etcd-druid's druid.gardener.cloud/operation: reconcile, records the request as "<generation>/<operator revision>/<run ID>", the run ID being that of etcd-druid's status.lastOperation when the request landed, empty when it had written none; the request is served once etcd-druid's annotation is gone and a reconcile succeeded under another run ID.
	EtcdReconcileRequestedAnnotation = "lodia.io/etcd-reconcile-requested"

	// DataHashAnnotation, written by PKI on every Secret it writes but a ComponentCredential's, holds DataHash of the Secret's data, so that Workloads hashes a restart-only Secret into a pod template from its metadata alone.
	DataHashAnnotation = "lodia.io/data-hash"

	// ClientTrustReductionTimeAnnotation, written by PKI on <cp>-client-ca, is the time, RFC 3339 in UTC, of the last pass whose write dropped from the stored bundle a self-issued certificate, the client CA's or another, expired or not, or any other certificate not yet expired, but for a request CA 24 h 5 min or more after its successor's issuance, unless the time on <cp>-cakey-kubeconfig-requests has come, the end of a rotation of the request CA, when every request CA the write drops counts, or that found no stored bundle or one without the annotation, or a second past the later of the stored time and ClientTrustPublishedTimeAnnotation when that is later; every other write carries it on.
	ClientTrustReductionTimeAnnotation = "lodia.io/client-trust-reduction-time"

	// ClientTrustPublishedTimeAnnotation, written by PKI on <cp>-client-ca, is the time, RFC 3339 in UTC, of the last pass that found client-ca-file of the tenant's kube-system/extension-apiserver-authentication holding the bundle's certificates alone, or wrote them there; every other write carries it on.
	ClientTrustPublishedTimeAnnotation = "lodia.io/client-trust-published-time"

	// MaintainRequestedAtAnnotation, set by the platform on a ControlPlane, asks Lifecycle for the maintenance pending now, outside the window: each new value once, recorded in status.maintenance.lastHandled.
	MaintainRequestedAtAnnotation = "lodia.io/maintain-requested-at"

	// DeletionConfirmedAnnotation "true", set by the platform on a ControlPlane, on a Backup a restore could use, or on the CustomResourceDefinition controlplanes.lodia.io or backups.lodia.io, confirms its deletion: the chart's admission policies controlplanes.lodia.io, controlplanes-crd.lodia.io, backups.lodia.io and backups-crd.lodia.io refuse a delete of any of them without it, and no controller of Lodia reads or writes it.
	// Lodia's Cluster API provider sets it when its Cluster is deleted.
	DeletionConfirmedAnnotation = "lodia.io/deletion-confirmed"

	// OperatorRevisionAnnotation, written by Workloads on its Deployments and by the Datastore controller on the Etcd, records the operator revision they were rendered with.
	OperatorRevisionAnnotation = "lodia.io/operator-revision"

	// MemberRestoreDetectionTimeAnnotation, written by Workloads in the pod templates of the API server, the controller manager and the scheduler, is the status.memberRestore.detectionTime each rolls for, which status.components.<component>.memberRestoreDetectionTime reports once every replica runs it.
	MemberRestoreDetectionTimeAnnotation = "lodia.io/member-restore-detection-time"

	// DatastoreFinalizer, held by the Datastore controller, keeps a ControlPlane until its etcd is deleted, its snapshots deleted or kept as its class says, and its claims reclaimed; and keeps <cp>-etcd-backup, whose keys delete the snapshots, until the ControlPlane's own goes.
	DatastoreFinalizer = "lodia.io/datastore"

	// KeepSnapshotsAnnotation "true", set by a person on a ControlPlane or a Backup, keeps its snapshots in the store when it is deleted: the Datastore controller and the backup reconciler read it when they decide whether the prefix goes, and the deletion then finishes without it.
	KeepSnapshotsAnnotation = "lodia.io/keep-snapshots"

	// RestoresAnnotation, written by the backup reconciler of the Datastore controller and by the Datastore controller on a Backup, lists, comma separated, the UIDs of the ControlPlanes that restore from it whose restore the Backup's deletion waits for; each write is a patch locked on the Backup's resourceVersion.
	RestoresAnnotation = "lodia.io/restores"

	// SealedUIDAnnotation, written by the backup reconciler of the Datastore controller once a Backup is Completed, holds the Backup's UID.
	// A Backup that carries it under another UID, or without its Completed status, is a copy that came back without the status saying where its data is, and is never sealed again.
	SealedUIDAnnotation = "lodia.io/sealed-uid"

	// DecidedUIDAnnotation, written by the PKI controller on a CredentialRotation once it has decided the object, by starting or taking over a rotation or refusing the object, holds the object's UID.
	// An object that carries it asks for nothing again, whatever UID it holds, since a restore through the API gives every object a new UID and no status.
	// Once set, the admission policy credentialrotations.lodia.io refuses to change or remove it.
	DecidedUIDAnnotation = "lodia.io/decided-uid"

	// RestoreSourceFinalizer, held by the backup reconciler of the Datastore controller, keeps a sealed Backup and its <backup>.encryption-config until every ControlPlane that still needs it, registered on it once its copy is marked as going, has an encryption configuration of its own and a completed restore, or lacks one once those keys are gone, and until its copy in the store is deleted or kept; one deleted before it is Completed waits for its copy alone.
	RestoreSourceFinalizer = "lodia.io/restore-source"

	// TokenRenewalTimeAnnotation, written by PKI on a ComponentCredential's Secret, is when, RFC 3339 in UTC, the token in it is replaced.
	TokenRenewalTimeAnnotation = "lodia.io/token-renewal-time"

	// ComponentCredentialFinalizer, held by PKI from its first write in the tenant, keeps a ComponentCredential until its ServiceAccount and binding are deleted there and its Secret in the namespace, or until its ControlPlane is gone.
	ComponentCredentialFinalizer = "lodia.io/component-credential"
)

// DataHash is the hex SHA-256 over a Secret's keys in order, each key and its value prefixed by its length.
func DataHash(data map[string][]byte) string {
	var b []byte
	for _, key := range slices.Sorted(maps.Keys(data)) {
		b = binary.BigEndian.AppendUint64(b, uint64(len(key)))
		b = append(b, key...)
		b = binary.BigEndian.AppendUint64(b, uint64(len(data[key])))
		b = append(b, data[key]...)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
