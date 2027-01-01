// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/versions"
)

// restoreTaskPrefix stands before a UID, as backupTaskPrefix does.
const restoreTaskPrefix = "restore-"

func ownTaskMeta(cp *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       cp.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}
}

// restoreFirst is why no Etcd starts, since one without the data of cp's Backup would start empty.
func (r *Part) restoreFirst(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass, rendered *etcddruid.Store) (*metav1.Condition, error) {
	name := cp.Spec.RestoreFrom.BackupRef.Name
	backup := &lodiav1alpha1.Backup{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, backup); err != nil {
		if apierrors.IsNotFound(err) {
			return new(notReady(lodiav1alpha1.ReasonBackupNotFound, "no Backup "+name)), nil
		}
		return nil, fmt.Errorf("read Backup %s: %w", name, err)
	}
	if reason, message := unsealed(backup); reason != "" {
		return new(notReady(reason, message)), nil
	}
	if message := incompatible(cp, backup, rendered); message != "" {
		return new(notReady(lodiav1alpha1.ReasonBackupIncompatible, message)), nil
	}
	// No Etcd has a store, and the class is not to be pointed back at that one, since others may run on it.
	return new(notReady(lodiav1alpha1.ReasonRestoreFailed, fmt.Sprintf(
		"DatastoreClass %s has no backup store, while Backup %s was sealed in %s: create the ControlPlane again with a DatastoreClass of its own for that store, or from another Backup",
		class.Name, name, storeOf(backup.Status.Snapshots.SnapshotLocation)))), nil
}

// unsealed is the reason and the message of a Backup that cannot be restored yet, or ever.
func unsealed(backup *lodiav1alpha1.Backup) (string, string) {
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	switch {
	case ready == nil:
		return lodiav1alpha1.ReasonWaitingForBackup, "Backup " + backup.Name + " has no Ready yet"
	case ready.Status == metav1.ConditionTrue && ready.Reason == lodiav1alpha1.ReasonCompleted:
		if backup.Annotations[lodiav1alpha1.SealedUIDAnnotation] == string(backup.UID) {
			return "", ""
		}
		return lodiav1alpha1.ReasonWaitingForBackup, fmt.Sprintf("Backup %s is Completed, and its %s does not name its UID yet", backup.Name, lodiav1alpha1.SealedUIDAnnotation)
	case restore.Failed(backup, ready):
		return lodiav1alpha1.ReasonRestoreFailed, restore.Unusable(backup, ready)
	}
	return lodiav1alpha1.ReasonWaitingForBackup, fmt.Sprintf("Backup %s is %s: %s", backup.Name, ready.Reason, ready.Message)
}

func incompatible(cp *lodiav1alpha1.ControlPlane, backup *lodiav1alpha1.Backup, rendered *etcddruid.Store) string {
	recorded, _ := versions.Minor(backup.Status.KubernetesVersion)
	minor, _ := versions.Minor(cp.Spec.Version)
	network := backup.Status.Networking
	differs := func(field string, spec, recorded any) string {
		return fmt.Sprintf("spec.networking.%s is %v, and Backup %s was taken of a network with %v: create the ControlPlane again with that", field, spec, backup.Name, recorded)
	}
	quota := backup.Status.QuotaBackendBytes
	switch {
	case minor != recorded:
		return fmt.Sprintf("Backup %s was taken at Kubernetes %q, and spec.version %s is of another minor: create the ControlPlane again at the Backup's", backup.Name, backup.Status.KubernetesVersion, cp.Spec.Version)
	case !slices.Equal(cp.Spec.Networking.ServiceCIDRs, network.ServiceCIDRs):
		return differs("serviceCIDRs", cp.Spec.Networking.ServiceCIDRs, network.ServiceCIDRs)
	case !slices.Equal(cp.Spec.Networking.PodCIDRs, network.PodCIDRs):
		return differs("podCIDRs", cp.Spec.Networking.PodCIDRs, network.PodCIDRs)
	case cp.Spec.Networking.ClusterDomain != network.ClusterDomain:
		return differs("clusterDomain", cp.Spec.Networking.ClusterDomain, network.ClusterDomain)
	case rendered.Quota().Cmp(*quota) < 0:
		return fmt.Sprintf("Backup %s comes from an etcd with quota %s; this ControlPlane's class gives %s: create the ControlPlane again with a DatastoreClass of at least %s",
			backup.Name, quota.String(), rendered.Quota().String(), quota.String())
	}
	return ""
}

// restores says that cp has a restore ahead of it, or under way.
func restores(cp *lodiav1alpha1.ControlPlane) bool {
	return cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && cp.Status.Restore == (lodiav1alpha1.RestoreStatus{})
}

func (r *Part) gateFirstEtcd(ctx context.Context, p *pass) (err error) {
	switch {
	// Claims of this ControlPlane's hold the data of an Etcd that it had.
	case p.current != nil || len(p.claims) > 0:
	case p.cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}):
		p.awaited = caPredates(p.cp, p.certificates.ClusterCAIssued)
	default:
		p.awaited, err = r.restoreFirst(ctx, p.cp, p.class, p.rendered)
	}
	return err
}

// clockSkew is how far the operator's clock may be from the API server's, which gives a creationTimestamp.
const clockSkew = time.Minute

// caPredates refuses an empty etcd under a cluster CA that is older than the ControlPlane
// (docs/decisions/etcd-data-belongs-to-a-uid.md).
func caPredates(cp *lodiav1alpha1.ControlPlane, issued time.Time) *metav1.Condition {
	switch {
	case issued.IsZero():
		return new(notReady(lodiav1alpha1.ReasonWaitingForCertificates,
			"the first Etcd waits for the cluster CA: CertificatesReady says what is missing"))
	case issued.Add(clockSkew).Before(cp.CreationTimestamp.Time):
		return new(notReady(lodiav1alpha1.ReasonCAPredatesControlPlane, fmt.Sprintf(
			"the cluster CA in Secret %s is of %s, older than this ControlPlane (%s): its Secrets came back without its data, and its nodes would join an empty cluster; if the management cluster was lost, restore its etcd; else create the ControlPlane again from a Backup, or, to start empty, create a CredentialRotation with credential ClusterCA",
			cp.Name+"-cakey-cluster", issued.UTC().Format(time.RFC3339), cp.CreationTimestamp.UTC().Format(time.RFC3339))))
	}
	return nil
}
