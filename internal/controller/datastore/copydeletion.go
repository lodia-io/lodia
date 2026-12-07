// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/objectstore"
)

// restoresOf is the set of ControlPlane UIDs lodia.io/restores registers on
// backup.
func restoresOf(backup *lodiav1alpha1.Backup) []types.UID {
	value := backup.Annotations[lodiav1alpha1.RestoresAnnotation]
	if value == "" {
		return nil
	}
	var uids []types.UID
	for uid := range strings.SplitSeq(value, ",") {
		uids = append(uids, types.UID(uid))
	}
	return uids
}

// setRestores writes the set uids into backup's lodia.io/restores, sorted,
// and removes the annotation once the set is empty.
func setRestores(backup *lodiav1alpha1.Backup, uids []types.UID) {
	slices.Sort(uids)
	uids = slices.Compact(uids)
	if len(uids) == 0 {
		delete(backup.Annotations, lodiav1alpha1.RestoresAnnotation)
		return
	}
	values := make([]string, len(uids))
	for i, uid := range uids {
		values[i] = string(uid)
	}
	metav1.SetMetaDataAnnotation(&backup.ObjectMeta, lodiav1alpha1.RestoresAnnotation, strings.Join(values, ","))
}

// patchRestores writes the set of restores registered on backup, as read
// live, through a patch locked on its resourceVersion, which conflicts once
// the Backup changed since that read.
func patchRestores(ctx context.Context, c client.Client, manager string, backup *lodiav1alpha1.Backup, uids []types.UID) error {
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	setRestores(backup, uids)
	return c.Patch(ctx, backup, patch, client.FieldOwner(manager))
}

// copyMarked says whether a Backup's copy is marked as going: CopyDeleted is
// there, whatever its status and reason, so that no restore registers on a
// copy kept after its deletion began, or on a prefix already empty.
func copyMarked(backup *lodiav1alpha1.Backup) bool {
	return meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionCopyDeleted) != nil
}

// dropRestores drops from lodia.io/restores the UID of a ControlPlane that is
// gone or whose restore is complete, decided from a list taken after the
// Backup's live read, whose resourceVersion locks the patch: a drop retried
// on a fresh read with an old list could drop a registration made meanwhile,
// so a conflict ends the pass, which the first result says.
func (r *BackupReconciler) dropRestores(ctx context.Context, backup *lodiav1alpha1.Backup) (bool, error) {
	registered := restoresOf(backup)
	if len(registered) == 0 {
		return false, nil
	}
	controlPlanes := &lodiav1alpha1.ControlPlaneList{}
	if err := r.Reader.List(ctx, controlPlanes, client.InNamespace(backup.Namespace)); err != nil {
		return false, err
	}
	kept := slices.DeleteFunc(slices.Clone(registered), func(uid types.UID) bool {
		i := slices.IndexFunc(controlPlanes.Items, func(cp lodiav1alpha1.ControlPlane) bool { return cp.UID == uid })
		return i < 0 || controlPlanes.Items[i].Status.Restore != (lodiav1alpha1.RestoreStatus{})
	})
	if len(kept) == len(registered) {
		return false, nil
	}
	err := patchRestores(ctx, r.Client, BackupFieldManager, backup, kept)
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return true, nil
	}
	return false, err
}

// copyDecision is whether a deleted Backup's copy goes: keep says why it
// stays when there is a reason worth saying, and namespaceUID is what the
// decision read live for a copy that goes.
type copyDecision struct {
	goes         bool
	keep         string
	namespaceUID types.UID
}

// decideCopy decides whether the copy goes: not once CopyDeleted is True or
// for a Backup that never started; and then only on S3, as status.snapshots
// records the provider, from the Backup's own clean prefix in its namespace,
// read live, with the class the copy was written under recorded, and without
// lodia.io/keep-snapshots. A copy goes whatever its class's reclaimPolicy
// says: a Backup is what a person keeps on purpose, and deletes through the
// gate.
func (r *BackupReconciler) decideCopy(ctx context.Context, backup *lodiav1alpha1.Backup) (copyDecision, error) {
	location := backup.Status.Snapshots.SnapshotLocation
	switch {
	case meta.IsStatusConditionTrue(backup.Status.Conditions, lodiav1alpha1.ConditionCopyDeleted), backup.Status.StartTime == nil:
		return copyDecision{}, nil
	case backup.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] == "true":
		return copyDecision{keep: lodiav1alpha1.KeepSnapshotsAnnotation + ` is "true"`}, nil
	case location.Provider != "S3":
		return copyDecision{keep: fmt.Sprintf("Lodia deletes copies on S3 and S3-compatible stores, not on %s", location.Provider)}, nil
	case location.DatastoreClassName == "":
		return copyDecision{keep: "the Backup recorded no class whose credentials could delete it"}, nil
	}
	namespace := &corev1.Namespace{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: backup.Namespace}, namespace); err != nil {
		return copyDecision{}, fmt.Errorf("read Namespace %s: %w", backup.Namespace, err)
	}
	own := string(namespace.UID) + "/backups/" + string(backup.UID)
	if !objectstore.CleanPrefix(location.Prefix) {
		return copyDecision{keep: fmt.Sprintf("the prefix begins with / or a .. segment, or holds a control character, U+FFFE or U+FFFF, or is not spelled as path.Clean spells it, the spelling the sidecar writes under, and only a prefix so spelled, without a leading / or .. segment and with no control character, U+FFFE or U+FFFF, that ends in %s is this Backup's own", own)}, nil
	}
	if location.Prefix != own && !strings.HasSuffix(location.Prefix, "/"+own) {
		return copyDecision{keep: fmt.Sprintf("the prefix does not end in %s, this Backup's own", own)}, nil
	}
	return copyDecision{goes: true, namespaceUID: namespace.UID}, nil
}

// markCopy registers on the Backup every ControlPlane of its waiting set
// that a live list finds missing: those of the namespace not being deleted
// whose restoreFrom names it and whose restore is not recorded. Only on a
// pass whose list finds none missing does it write the mark, CopyDeleted
// False Deleting, under the resourceVersion of the Backup's live read, which
// the list follows, so that a registration by a restore lands before the mark,
// which then counts it, or meets the mark and is refused. It deletes nothing:
// the store is called on a later pass.
func (r *BackupReconciler) markCopy(ctx context.Context, backup *lodiav1alpha1.Backup) (ctrl.Result, error) {
	controlPlanes := &lodiav1alpha1.ControlPlaneList{}
	if err := r.Reader.List(ctx, controlPlanes, client.InNamespace(backup.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	registered := restoresOf(backup)
	missing := false
	for _, cp := range controlPlanes.Items {
		if cp.DeletionTimestamp.IsZero() && cp.Spec.RestoreFrom.BackupRef.Name == backup.Name && cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) && !slices.Contains(registered, cp.UID) {
			registered, missing = append(registered, cp.UID), true
		}
	}
	if missing {
		if err := patchRestores(ctx, r.Client, BackupFieldManager, backup, registered); !apierrors.IsConflict(err) && client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	if _, err := r.copyDeleted(ctx, backup, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting,
		fmt.Sprintf("the copy at %s is marked as going, and no restore may start from it any more; it goes once the restores registered before the mark no longer need it", where(backup.Status.Snapshots.SnapshotLocation))); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

// copyDeleted applies CopyDeleted beside Ready, under the resourceVersion of
// the Backup's live read; the first result says the API server refused it as
// computed from a stale copy.
func (r *BackupReconciler) copyDeleted(ctx context.Context, backup *lodiav1alpha1.Backup, status metav1.ConditionStatus, reason, message string) (bool, error) {
	desired := backup.Status.DeepCopy()
	meta.SetStatusCondition(&desired.Conditions, metav1.Condition{
		Type: lodiav1alpha1.ConditionCopyDeleted, Status: status, Reason: reason, Message: message, ObservedGeneration: backup.Generation,
	})
	return r.applyStatus(ctx, backup, desired)
}

// deleteCopy deletes a marked Backup's copy: once its tasks backup-<UID> are
// deleted and gone and no pod of its copy task is left, read live, since the
// copy Job writes into the Backup's prefix; with the Secret of the class
// status.snapshots names, read live, the class's region laid over it, while
// that class and Secret name the store the copy is in, as a restore compares
// them; call by call. It says when the copy is found gone, which the pass
// writes as CopyDeleted True Deleted, and otherwise what holds it.
func (r *BackupReconciler) deleteCopy(ctx context.Context, backup *lodiav1alpha1.Backup, decided copyDecision) (ctrl.Result, bool, error) {
	recorded := backup.Status.Snapshots
	at := where(recorded.SnapshotLocation)
	keep := fmt.Sprintf(`, or keep the copy with %s: "true"`, lodiav1alpha1.KeepSnapshotsAnnotation)
	holds := func(reason, message string, requeueAfter time.Duration) (ctrl.Result, bool, error) {
		conflict, err := r.copyDeleted(ctx, backup, metav1.ConditionFalse, reason, message)
		return ctrl.Result{RequeueAfter: max(requeueAfter, requeueOnConflict(conflict))}, false, err
	}
	key := client.ObjectKey{Namespace: backup.Namespace, Name: backupTaskPrefix + string(backup.UID)}
	var waiting []string
	for kind, task := range map[string]client.Object{"EtcdOpsTask": r.Druid.SnapshotTaskObject(), "EtcdCopyBackupsTask": r.Druid.CopyTaskObject()} {
		gone, err := r.taskGone(ctx, task, key)
		if err != nil {
			return ctrl.Result{}, false, err
		}
		if !gone {
			waiting = append(waiting, kind+" "+key.Name)
		}
	}
	slices.Sort(waiting)
	writers, err := r.Druid.Writers(ctx, r.Reader, backup.Namespace, key.Name)
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if waiting = append(waiting, writers...); len(waiting) > 0 {
		return holds(lodiav1alpha1.ReasonDeleting, fmt.Sprintf("the copy at %s goes once nothing writes there, and %s still may", at, strings.Join(waiting, ", ")), time.Minute)
	}
	class := &lodiav1alpha1.DatastoreClass{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: recorded.DatastoreClassName}, class); err != nil {
		if apierrors.IsNotFound(err) {
			return holds(lodiav1alpha1.ReasonDatastoreClassNotFound, fmt.Sprintf("DatastoreClass %s, whose credentials delete the copy at %s, is gone: create it again with that store%s", recorded.DatastoreClassName, at, keep), time.Minute)
		}
		return ctrl.Result{}, false, fmt.Errorf("read DatastoreClass %s: %w", recorded.DatastoreClassName, err)
	}
	store := class.Spec.Backup.Store
	source := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: store.SecretRef.Namespace, Name: store.SecretRef.Name}, source); err != nil {
		if apierrors.IsNotFound(err) {
			return holds(lodiav1alpha1.ReasonSecretNotFound, fmt.Sprintf("Secret %s/%s, the credentials of DatastoreClass %s that delete the copy at %s, is missing: restore it%s", store.SecretRef.Namespace, store.SecretRef.Name, class.Name, at, keep), time.Minute)
		}
		return ctrl.Result{}, false, fmt.Errorf("read Secret %s/%s: %w", store.SecretRef.Namespace, store.SecretRef.Name, err)
	}
	credentials := credentialsData(source, store.Region)
	named := lodiav1alpha1.SnapshotLocation{Provider: store.Provider, Endpoint: store.Endpoint, Bucket: store.Bucket, Prefix: path.Join(store.Prefix, string(decided.namespaceUID), "backups", string(backup.UID))}
	fromSecret, err := secretStoreFields(store.Provider, credentials)
	if err != nil {
		fromSecret = nil
	}
	if field, was, is := storeMoved(recorded, lodiav1alpha1.BackupSnapshotLocation{SnapshotLocation: named, FromSecret: fromSecret}); was != "" || err != nil {
		names := "names " + is
		if field != "" {
			names = fmt.Sprintf("has its Secret's %s %s, the copy %s", field, is, was)
		}
		if err != nil {
			names = "has a Secret whose keys cannot be read: " + err.Error()
		}
		return holds(lodiav1alpha1.ReasonStoreMoved, fmt.Sprintf("DatastoreClass %s %s, and the copy is at %s: point the class back at that store%s", class.Name, names, at, keep), time.Minute)
	}
	progress, err := r.Store.Delete(ctx, recorded.SnapshotLocation, credentials)
	var refused *objectstore.Refused
	switch {
	case errors.Is(err, objectstore.ErrBusy):
		return holds(lodiav1alpha1.ReasonDeleting, fmt.Sprintf("the copy at %s goes once a call to a store is free", at), 10*time.Second)
	case errors.As(err, &refused):
		logf.FromContext(ctx).Info("the store refuses to delete the copy", "location", at, "deleted", progress.Deleted, "code", refused.Code, "message", refused.Message, "cause", refused.Err)
		return holds(lodiav1alpha1.ReasonRefused, fmt.Sprintf("the store refuses to delete the copy at %s: %s; set the store, the credentials of DatastoreClass %s or the store's policy right%s", at, refused.Error(), class.Name, keep), time.Minute)
	case err != nil:
		message := fmt.Sprintf("deleting the copy at %s failed and is retried: %s", at, objectstore.Quote(err))
		logf.FromContext(ctx).Info("deleting the copy failed", "location", at, "deleted", progress.Deleted)
		err = fmt.Errorf("delete the copy at %s: %w", at, err)
		if _, reportErr := r.copyDeleted(ctx, backup, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, message); reportErr != nil {
			err = errors.Join(err, reportErr)
		}
		return ctrl.Result{}, false, err
	case !progress.Empty:
		logf.FromContext(ctx).Info("deleting the copy", "location", at, "deleted", progress.Deleted)
		return holds(lodiav1alpha1.ReasonDeleting, "deleting the copy at "+at, time.Second)
	}
	logf.FromContext(ctx).Info("deleted the copy", "location", at, "deleted", progress.Deleted)
	conflict, err := r.copyDeleted(ctx, backup, metav1.ConditionTrue, lodiav1alpha1.ReasonDeleted, fmt.Sprintf("the copy at %s is deleted", at))
	return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err == nil && !conflict, err
}

// taskGone deletes the task key names, read live, and says whether it is
// gone: etcd-druid keeps a copy task until its Job is gone.
func (r *BackupReconciler) taskGone(ctx context.Context, task client.Object, key client.ObjectKey) (bool, error) {
	if err := r.Reader.Get(ctx, key, task); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	if task.GetDeletionTimestamp().IsZero() {
		if err := client.IgnoreNotFound(r.Delete(ctx, task, client.Preconditions{UID: new(task.GetUID())})); err != nil {
			return false, err
		}
	}
	return false, nil
}
