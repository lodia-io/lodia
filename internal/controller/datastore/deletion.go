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
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectwrite"
)

// Finalize takes the next step of the deletion of cp.
// Each step that a later one goes by is answered first, and taken once it is on record.
// So where the snapshots are is known once the Etcd that names the place is gone, and a pass that runs again after a conflict finds nothing left to delete.
func (r *Part) Finalize(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory) *Built {
	if !controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
		// A person removed it. In a foreground deletion the copy would then keep the ControlPlane, its owner.
		return &Built{Err: r.releaseCopy(ctx, cp.Namespace, cp.Name, controlledBy(cp))}
	}
	// Live: for a deleted Etcd that the cache still holds, the claims of the one that has its name now would be labelled and reclaimed.
	etcd, err := r.Druid.Get(ctx, r.Reader, cp)
	if err != nil {
		return &Built{Err: err}
	}
	foreign := etcd != nil && !etcd.ControlledBy(cp)
	if foreign {
		etcd = nil
	}
	rollout, err := r.Druid.Rollout(ctx, r.Reader, r.Reader, &memory.engine, etcd)
	if err != nil {
		return &Built{Err: err}
	}
	// Nothing is applied any more, so no refusal hides what the deletion waits for.
	writes.Whole(lodiav1alpha1.ConditionDatastoreReady)
	out := &Built{generation: cp.Generation, known: true, datastore: datastoreStatus(cp, etcd, rollout)}
	switch snapshots := snapshotsStatus(cp, etcd); {
	case etcd != nil && cp.Status.Snapshots != snapshots:
		out.snapshots = &snapshots
		out.deletes("the Etcd goes first, then its snapshots and its claims as the class says")
	case etcd != nil:
		out.deletes("the Etcd goes first, then its snapshots and its claims as the class says")
		out.Again, out.Err = r.deleteEtcd(ctx, cp, etcd)
	case foreign:
		logf.FromContext(ctx).Info("leaving the Etcd, its store and the claims its StatefulSet uses alone, the ControlPlane does not control it", "etcd", contract.EtcdName(cp.Name))
		out.deletes(fmt.Sprintf("Etcd %s is not this ControlPlane's, so its store and the claims its StatefulSet uses are left alone", contract.EtcdName(cp.Name)))
		out.Released, out.Err = r.release(ctx, cp)
	case snapshots != (lodiav1alpha1.SnapshotLocation{}):
		r.clearSnapshots(ctx, cp, snapshots, out)
	default:
		out.deletes("the Etcd is gone, and its claims go as the class says")
		if out.Err = r.reclaimClaims(ctx, cp); out.Err == nil {
			out.Released, out.Err = r.release(ctx, cp)
		}
	}
	return out
}

func (b *Built) deletes(message string) {
	b.found.Awaited = new(notReady(lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted: "+message))
}

func (r *Part) deleteEtcd(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store) (time.Duration, error) {
	// A claim that has no label yet can only be this Etcd's: VolumesExist kept that from being created while anything else stood there.
	class, _ := etcd.Class()
	if _, err := r.labelClaims(ctx, cp, class); err != nil {
		return 0, err
	}
	if !etcd.Deleting() {
		logf.FromContext(ctx).Info("deleting the Etcd", "etcd", etcd.Name())
		return 0, client.IgnoreNotFound(r.Druid.Delete(ctx, r.Client, etcd))
	}
	return 10 * time.Second, nil
}

// clearSnapshots answers that there are none once they are gone, or stay.
func (r *Part) clearSnapshots(ctx context.Context, cp *lodiav1alpha1.ControlPlane, snapshots lodiav1alpha1.SnapshotLocation, out *Built) {
	decided, err := r.decide(ctx, cp, snapshots)
	if err != nil {
		out.Err = err
		return
	}
	if decided.keep != "" {
		logf.FromContext(ctx).Info("keeping the snapshots", "location", where(snapshots), "why", decided.keep)
		out.deletes(fmt.Sprintf("its snapshots at %s stay, since %s; its claims go as the class says", where(snapshots), decided.keep))
		out.snapshots = &lodiav1alpha1.SnapshotLocation{}
		return
	}
	message, empty, again, err := r.deleteSnapshots(ctx, cp, snapshots, decided)
	if message != "" {
		out.deletes(message)
	}
	if empty {
		out.snapshots = &lodiav1alpha1.SnapshotLocation{}
	}
	out.Again, out.Err = again, err
}

// release says whether the finalizer is off, or the ControlPlane gone.
func (r *Part) release(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (bool, error) {
	if err := r.releaseCopy(ctx, cp.Namespace, cp.Name, controlledBy(cp)); err != nil {
		return false, err
	}
	_, err := r.setFinalizer(ctx, cp, func(next *lodiav1alpha1.ControlPlane) {
		controllerutil.RemoveFinalizer(next, lodiav1alpha1.DatastoreFinalizer)
	})
	err = client.IgnoreNotFound(err)
	return err == nil, err
}

// Gone lets the copy of the credentials go that a ControlPlane which is gone has left.
func (r *Part) Gone(ctx context.Context, key types.NamespacedName) error {
	return r.releaseCopy(ctx, key.Namespace, key.Name, r.goneController(ctx, key.Namespace, key.Name))
}

// decision lets the snapshots go where keep is empty.
type decision struct {
	keep         string
	class        *lodiav1alpha1.DatastoreClass
	namespaceUID types.UID
}

func (r *Part) decide(ctx context.Context, cp *lodiav1alpha1.ControlPlane, location lodiav1alpha1.SnapshotLocation) (decision, error) {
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

// deleteSnapshots makes one call to the store in a pass, and says when to come back until a call finds the prefix empty.
// Its message is what the deletion waits for, and empty beside an error that tells nothing new.
func (r *Part) deleteSnapshots(ctx context.Context, cp *lodiav1alpha1.ControlPlane, location lodiav1alpha1.SnapshotLocation, decided decision) (message string, empty bool, again time.Duration, err error) {
	at := where(location)
	keep := fmt.Sprintf(`, or keep the snapshots with %s: "true"`, lodiav1alpha1.KeepSnapshotsAnnotation)
	task := client.ObjectKey{Namespace: cp.Namespace, Name: restoreTaskPrefix + string(cp.UID)}
	gone, err := r.Druid.CopyGone(ctx, r.Client, r.Reader, task)
	if err != nil {
		return "", false, 0, err
	}
	var waiting []string
	if !gone {
		waiting = append(waiting, "EtcdCopyBackupsTask "+task.Name)
	}
	writers, err := r.Druid.Writers(ctx, r.Reader, cp.Namespace, contract.EtcdName(cp.Name), task.Name)
	if err != nil {
		return "", false, 0, err
	}
	if waiting = append(waiting, writers...); len(waiting) > 0 {
		message := fmt.Sprintf("its snapshots at %s go once nothing writes there, and %s still may: a pod stuck terminating on a lost node goes with its forced deletion%s", at, strings.Join(waiting, ", "), keep)
		return message, false, 10 * time.Second, nil
	}
	if err := r.refreshCopy(ctx, cp, decided.class, location, decided.namespaceUID); err != nil {
		return "", false, 0, err
	}
	name := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	credentials := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, credentials); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("its snapshots at %s cannot be deleted: Secret %s, whose keys delete them, is gone; it holds no finalizer of Lodia's only if a person removed it%s", at, name, keep), false, time.Minute, nil
		}
		return "", false, 0, fmt.Errorf("read Secret %s: %w", name, err)
	}
	progress, err := r.Store.Delete(ctx, location, credentials.Data)
	var refused *objectstore.Refused
	switch {
	case errors.Is(err, objectstore.ErrBusy):
		return fmt.Sprintf("its snapshots at %s go once a call to a store is free", at), false, 10 * time.Second, nil
	case errors.As(err, &refused):
		logf.FromContext(ctx).Info("the store refuses to delete the snapshots", "location", at, "deleted", progress.Deleted, "code", refused.Code, "message", refused.Message, "cause", refused.Err)
		return fmt.Sprintf("the store refuses to delete its snapshots at %s: %s; set the store, its credentials in %s or its policy right%s", at, refused.Error(), name, keep), false, time.Minute, nil
	case err != nil:
		logf.FromContext(ctx).Info("deleting the snapshots failed", "location", at, "deleted", progress.Deleted)
		return fmt.Sprintf("deleting its snapshots at %s failed and is retried: %s", at, objectstore.Quote(err)), false, 0, fmt.Errorf("delete the snapshots at %s: %w", at, err)
	case !progress.Empty:
		logf.FromContext(ctx).Info("deleting the snapshots", "location", at, "deleted", progress.Deleted)
		return "deleting its snapshots at " + at, false, time.Second, nil
	}
	logf.FromContext(ctx).Info("deleted the snapshots", "location", at, "deleted", progress.Deleted)
	return fmt.Sprintf("its snapshots at %s are deleted, and its claims go as the class says", at), true, 0, nil
}

// refreshCopy brings rotated keys of the class into the copy.
// A person revokes the old ones once every sidecar has the new
// (docs/install/backups.md),
// and a deletion has no sidecar left.
func (r *Part) refreshCopy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass, location lodiav1alpha1.SnapshotLocation, namespaceUID types.UID) error {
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
	secret, err := copyContent(cp, data, held(existing))
	if err != nil {
		return err
	}
	secret.SetUID(existing.UID)
	return consistency.Locked(r.Apply(ctx, client.ApplyConfigurationFromUnstructured(secret), client.FieldOwner(r.Manager), client.ForceOwnership))
}

func sameStore(provider lodiav1alpha1.StoreProvider, a, b map[string][]byte) bool {
	was, wasErr := secretStoreFields(provider, a)
	is, isErr := secretStoreFields(provider, b)
	return wasErr == nil && isErr == nil && equality.Semantic.DeepEqual(was, is)
}

func (r *Part) releaseCopy(ctx context.Context, namespace, name string, releases func(*metav1.OwnerReference) (bool, error)) error {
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
	return consistency.Locked(client.IgnoreNotFound(r.Patch(ctx, copied, patch, client.FieldOwner(r.Manager))))
}

func controlledBy(cp *lodiav1alpha1.ControlPlane) func(*metav1.OwnerReference) (bool, error) {
	return func(controller *metav1.OwnerReference) (bool, error) {
		return controller != nil && controller.UID == cp.UID, nil
	}
}

func (r *Part) goneController(ctx context.Context, namespace, name string) func(*metav1.OwnerReference) (bool, error) {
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
