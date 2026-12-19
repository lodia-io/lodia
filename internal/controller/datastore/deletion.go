// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/objectstore"
)

// finalize writes status.snapshots away once the prefix is kept or empty, so that a pass that runs again after a conflict finds nothing left to delete.
func (r *Reconciler) finalize(ctx context.Context, cp *lodiav1alpha1.ControlPlane, l *lock) (time.Duration, error) {
	if !controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
		// A person removed it. In a foreground deletion the copy would then keep the ControlPlane, its owner.
		return 0, r.releaseCopy(ctx, cp.Namespace, cp.Name, controlledBy(cp))
	}
	// Live: for a deleted Etcd that the cache still holds, the claims of the one that has its name now would be labelled and reclaimed.
	etcd, err := r.Druid.Get(ctx, r.Reader, cp)
	if err != nil {
		return 0, err
	}
	foreign := etcd != nil && !etcd.ControlledBy(cp)
	if foreign {
		etcd = nil
	}
	rollout, err := r.Druid.Rollout(ctx, r.Reader, etcd)
	if err != nil {
		return 0, err
	}
	report := func(message string, snapshots lodiav1alpha1.SnapshotLocation) error {
		deleting := notReady(lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted: "+message)
		backup := lastBackupReady(cp)
		if c := unstored(etcd); c != nil {
			backup = *c
		}
		return r.applyStatus(ctx, cp, l, datastoreStatus(cp, etcd, rollout, false), snapshots, cp.Status.Restore, deleting, backup)
	}
	snapshots := snapshotsStatus(cp, etcd)
	switch {
	case etcd != nil:
		if err := report("the Etcd goes first, then its snapshots and its claims as the class says", snapshots); err != nil {
			return 0, err
		}
		// A claim that has no label yet can only be this Etcd's: VolumesExist kept that from being created while anything else stood there.
		class, _ := etcd.Class()
		if err := r.labelClaims(ctx, cp, class); err != nil {
			return 0, err
		}
		if !etcd.Deleting() {
			logf.FromContext(ctx).Info("deleting the Etcd", "etcd", etcd.Name())
			return 0, client.IgnoreNotFound(r.Druid.Delete(ctx, r.Client, etcd))
		}
		return 10 * time.Second, nil
	case foreign:
		message := fmt.Sprintf("Etcd %s is not this ControlPlane's, so its store and the claims its StatefulSet uses are left alone", contract.EtcdName(cp.Name))
		if err := report(message, snapshots); err != nil {
			return 0, err
		}
		logf.FromContext(ctx).Info("leaving the Etcd and the claims its StatefulSet uses alone, the ControlPlane does not control it", "etcd", contract.EtcdName(cp.Name))
		return 0, r.release(ctx, cp)
	}
	if snapshots == (lodiav1alpha1.SnapshotLocation{}) {
		if err := report("the Etcd is gone, and its claims go as the class says", snapshots); err != nil {
			return 0, err
		}
	} else {
		decided, err := r.decide(ctx, cp, snapshots)
		if err != nil {
			return 0, err
		}
		if decided.keep != "" {
			logf.FromContext(ctx).Info("keeping the snapshots", "location", where(snapshots), "why", decided.keep)
			if err := report(fmt.Sprintf("its snapshots at %s stay, since %s; its claims go as the class says", where(snapshots), decided.keep), lodiav1alpha1.SnapshotLocation{}); err != nil {
				return 0, err
			}
		} else if requeueAfter, err := r.deleteSnapshots(ctx, cp, snapshots, decided, report); requeueAfter != 0 || err != nil {
			return requeueAfter, err
		}
	}
	if err := r.reclaimClaims(ctx, cp); err != nil {
		return 0, err
	}
	return 0, r.release(ctx, cp)
}

func (r *Reconciler) release(ctx context.Context, cp *lodiav1alpha1.ControlPlane) error {
	if err := r.releaseCopy(ctx, cp.Namespace, cp.Name, controlledBy(cp)); err != nil {
		return err
	}
	// A conflict is a change since the read, which brings the next pass.
	if err := r.setFinalizer(ctx, cp, false); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return err
	}
	return nil
}

// decision lets the snapshots go where keep is empty.
type decision struct {
	keep         string
	class        *lodiav1alpha1.DatastoreClass
	namespaceUID types.UID
}

func (r *Reconciler) decide(ctx context.Context, cp *lodiav1alpha1.ControlPlane, location lodiav1alpha1.SnapshotLocation) (decision, error) {
	if cp.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] == "true" {
		return decision{keep: lodiav1alpha1.KeepSnapshotsAnnotation + ` is "true"`}, nil
	}
	if location.Provider != "S3" {
		return decision{keep: fmt.Sprintf("Lodia deletes snapshots on S3 and S3-compatible stores, not on %s", location.Provider)}, nil
	}
	namespaceUID, err := r.namespaceUID(ctx, cp)
	if err != nil {
		return decision{}, err
	}
	// A person can edit the Etcd's store, so the prefix has to end in the UIDs as read live.
	own := string(namespaceUID) + "/controlplanes/" + string(cp.UID)
	if !objectstore.CleanPrefix(location.Prefix) {
		return decision{keep: fmt.Sprintf("the prefix begins with / or a .. segment, or holds a control character, U+FFFE or U+FFFF, or is not spelled as path.Clean spells it, the spelling the sidecar writes under, and only a prefix so spelled, without a leading / or .. segment and with no control character, U+FFFE or U+FFFF, that ends in %s is this ControlPlane's own", own)}, nil
	}
	if location.Prefix != own && !strings.HasSuffix(location.Prefix, "/"+own) {
		return decision{keep: fmt.Sprintf("the prefix does not end in %s, this ControlPlane's own", own)}, nil
	}
	if location.DatastoreClassName == "" {
		return decision{keep: "the Etcd recorded no class whose credentials could delete them"}, nil
	}
	class := &lodiav1alpha1.DatastoreClass{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: location.DatastoreClassName}, class); err != nil {
		if apierrors.IsNotFound(err) {
			return decision{keep: fmt.Sprintf("DatastoreClass %s, which they were written under, is gone", location.DatastoreClassName)}, nil
		}
		return decision{}, fmt.Errorf("read DatastoreClass %s: %w", location.DatastoreClassName, err)
	}
	if policy := class.Spec.Storage.ReclaimPolicy; policy != "Delete" {
		return decision{keep: fmt.Sprintf("DatastoreClass %s's storage.reclaimPolicy is %s", class.Name, policy)}, nil
	}
	return decision{class: class, namespaceUID: namespaceUID}, nil
}

// deleteSnapshots makes one call to the store in a pass, and returns a requeue until a call finds the prefix empty.
func (r *Reconciler) deleteSnapshots(ctx context.Context, cp *lodiav1alpha1.ControlPlane, location lodiav1alpha1.SnapshotLocation, decided decision, report func(string, lodiav1alpha1.SnapshotLocation) error) (time.Duration, error) {
	at := where(location)
	keep := fmt.Sprintf(`, or keep the snapshots with %s: "true"`, lodiav1alpha1.KeepSnapshotsAnnotation)
	task := client.ObjectKey{Namespace: cp.Namespace, Name: restoreTaskPrefix + string(cp.UID)}
	gone, err := r.Druid.CopyGone(ctx, r.Client, r.Reader, task)
	if err != nil {
		return 0, err
	}
	var waiting []string
	if !gone {
		waiting = append(waiting, "EtcdCopyBackupsTask "+task.Name)
	}
	writers, err := r.Druid.Writers(ctx, r.Reader, cp.Namespace, contract.EtcdName(cp.Name), task.Name)
	if err != nil {
		return 0, err
	}
	if waiting = append(waiting, writers...); len(waiting) > 0 {
		message := fmt.Sprintf("its snapshots at %s go once nothing writes there, and %s still may: a pod stuck terminating on a lost node goes with its forced deletion%s", at, strings.Join(waiting, ", "), keep)
		return 10 * time.Second, report(message, location)
	}
	if err := r.refreshCopy(ctx, cp, decided.class, location, decided.namespaceUID); err != nil {
		return 0, err
	}
	name := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	credentials := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, credentials); err != nil {
		if apierrors.IsNotFound(err) {
			return time.Minute, report(fmt.Sprintf("its snapshots at %s cannot be deleted: Secret %s, whose keys delete them, is gone; it holds no finalizer of Lodia's only if a person removed it%s", at, name, keep), location)
		}
		return 0, fmt.Errorf("read Secret %s: %w", name, err)
	}
	progress, err := r.Store.Delete(ctx, location, credentials.Data)
	var refused *objectstore.Refused
	switch {
	case errors.Is(err, objectstore.ErrBusy):
		return 10 * time.Second, report(fmt.Sprintf("its snapshots at %s go once a call to a store is free", at), location)
	case errors.As(err, &refused):
		logf.FromContext(ctx).Info("the store refuses to delete the snapshots", "location", at, "deleted", progress.Deleted, "code", refused.Code, "message", refused.Message, "cause", refused.Err)
		return time.Minute, report(fmt.Sprintf("the store refuses to delete its snapshots at %s: %s; set the store, its credentials in %s or its policy right%s", at, refused.Error(), name, keep), location)
	case err != nil:
		message := fmt.Sprintf("deleting its snapshots at %s failed and is retried: %s", at, objectstore.Quote(err))
		logf.FromContext(ctx).Info("deleting the snapshots failed", "location", at, "deleted", progress.Deleted)
		err = fmt.Errorf("delete the snapshots at %s: %w", at, err)
		if reportErr := report(message, location); reportErr != nil && !errors.As(reportErr, new(conflicted)) {
			err = errors.Join(err, reportErr)
		}
		return 0, err
	case !progress.Empty:
		logf.FromContext(ctx).Info("deleting the snapshots", "location", at, "deleted", progress.Deleted)
		return time.Second, report("deleting its snapshots at "+at, location)
	}
	logf.FromContext(ctx).Info("deleted the snapshots", "location", at, "deleted", progress.Deleted)
	return 0, report(fmt.Sprintf("its snapshots at %s are deleted, and its claims go as the class says", at), lodiav1alpha1.SnapshotLocation{})
}

// refreshCopy brings rotated keys of the class into the copy.
// A person revokes the old ones once every sidecar has the new
// (docs/install/backups.md),
// and a deletion has no sidecar left.
func (r *Reconciler) refreshCopy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass, location lodiav1alpha1.SnapshotLocation, namespaceUID types.UID) error {
	if class.Spec.Backup == (lodiav1alpha1.EtcdBackup{}) {
		return nil
	}
	named := r.Druid.Location(cp, class.Spec.Backup, namespaceUID)
	if named.DatastoreClassName = location.DatastoreClassName; named != location {
		return nil
	}
	store := class.Spec.Backup.Store
	source := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: store.SecretRef.Namespace, Name: store.SecretRef.Name}, source); err != nil {
		return client.IgnoreNotFound(err)
	}
	// None is created, which a namespace that is being deleted would refuse.
	existing := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)}, existing); err != nil {
		return client.IgnoreNotFound(err)
	}
	data := credentialsData(source, store.Region)
	if !metav1.IsControlledBy(existing, cp) || maps.EqualFunc(data, existing.Data, bytes.Equal) {
		return nil
	}
	// With the keys of another account the prefix would look empty, and the snapshots would stay.
	// Two accounts of a store whose bucket names are per account look the same here (docs/install/backups.md).
	if !sameStore(location.Provider, existing.Data, data) {
		logf.FromContext(ctx).Info("leaving the credentials copy as it is: the class's Secret names another store", "secret", existing.Name)
		return nil
	}
	err := r.Apply(ctx, copyApply(cp, data, held(existing)).WithUID(existing.UID), client.FieldOwner(FieldManager), client.ForceOwnership)
	if apierrors.IsConflict(err) {
		return conflicted{err}
	}
	return err
}

func sameStore(provider lodiav1alpha1.StoreProvider, a, b map[string][]byte) bool {
	was, wasErr := secretStoreFields(provider, a)
	is, isErr := secretStoreFields(provider, b)
	return wasErr == nil && isErr == nil && equality.Semantic.DeepEqual(was, is)
}

func (r *Reconciler) releaseCopy(ctx context.Context, namespace, name string, releases func(*metav1.OwnerReference) (bool, error)) error {
	copied := &metav1.PartialObjectMetadata{}
	copied.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: lodiav1alpha1.EtcdBackupSecret.Name(name)}, copied); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer) {
		return nil
	}
	if release, err := releases(metav1.GetControllerOfNoCopy(copied)); !release || err != nil {
		return err
	}
	patch := client.MergeFromWithOptions(copied.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(copied, lodiav1alpha1.DatastoreFinalizer)
	err := client.IgnoreNotFound(r.Patch(ctx, copied, patch, client.FieldOwner(FieldManager)))
	if apierrors.IsConflict(err) {
		return conflicted{err}
	}
	return err
}

func controlledBy(cp *lodiav1alpha1.ControlPlane) func(*metav1.OwnerReference) (bool, error) {
	return func(controller *metav1.OwnerReference) (bool, error) {
		return controller != nil && controller.UID == cp.UID, nil
	}
}

func (r *Reconciler) goneController(ctx context.Context, namespace, name string) func(*metav1.OwnerReference) (bool, error) {
	return func(controller *metav1.OwnerReference) (bool, error) {
		if controller == nil {
			return true, nil
		}
		// Live: the cache can lack a ControlPlane that was created again, and its copy would be let go.
		cp := &lodiav1alpha1.ControlPlane{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, cp); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, fmt.Errorf("read ControlPlane %s/%s: %w", namespace, name, err)
		}
		return cp.UID != controller.UID, nil
	}
}

func where(location lodiav1alpha1.SnapshotLocation) string {
	store := string(location.Provider)
	if location.Endpoint != "" {
		store += " " + location.Endpoint
	}
	return store + " " + location.Bucket + "/" + location.Prefix
}
