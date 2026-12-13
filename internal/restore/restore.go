// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package restore holds what more than one controller reads to restore a
// ControlPlane and to release it (docs/decisions/restore-replaces-the-source.md).
package restore

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Source is the ControlPlane that cp replaces, also while that one is being
// deleted. It is nil until cp's restore is complete.
func Source(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*lodiav1alpha1.ControlPlane, error) {
	if cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) {
		return nil, nil
	}
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := reader.List(ctx, list, client.InNamespace(cp.Namespace)); err != nil {
		return nil, err
	}
	for i := range list.Items {
		if list.Items[i].UID == cp.Status.Restore.SourceRef.UID {
			return &list.Items[i], nil
		}
	}
	return nil, nil
}

// Final says whether the backup reconciler is done with a Backup that failed.
func Final(backup *lodiav1alpha1.Backup, ready *metav1.Condition) bool {
	if ready == nil || ready.Status != metav1.ConditionFalse {
		return false
	}
	switch ready.Reason {
	case lodiav1alpha1.ReasonNoBackupStore, lodiav1alpha1.ReasonFailed:
		return true
	case lodiav1alpha1.ReasonControlPlaneNotFound:
		// A Backup that has not started waits for its ControlPlane.
		return backup.Status.StartTime != nil
	}
	return false
}

// Failed says whether Datastore and PKI stop waiting for a Backup and ask a
// person to restore another. An object of another owner's is enough for that,
// although the Backup goes on once that object is gone.
func Failed(backup *lodiav1alpha1.Backup, ready *metav1.Condition) bool {
	if Final(backup, ready) {
		return true
	}
	return ready != nil && ready.Status == metav1.ConditionFalse &&
		(ready.Reason == lodiav1alpha1.ReasonSealLost || ready.Reason == lodiav1alpha1.ReasonObjectsControlledElsewhere)
}

func RestoresOf(reader client.Reader) handler.MapFunc {
	return func(ctx context.Context, backup client.Object) []reconcile.Request {
		list := &lodiav1alpha1.ControlPlaneList{}
		if err := reader.List(ctx, list, client.InNamespace(backup.GetNamespace())); err != nil {
			logf.FromContext(ctx).Error(err, "list the ControlPlanes restored from a Backup", "backup", backup.GetName())
			return nil
		}
		var requests []reconcile.Request
		for i := range list.Items {
			if list.Items[i].Spec.RestoreFrom.BackupRef.Name == backup.GetName() {
				requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
			}
		}
		return requests
	}
}
