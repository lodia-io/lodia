// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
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
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectwrite"
)

// Finalize takes the next step of the deletion of cp.
// Each step that a later one goes by is answered first, and taken once it is on record.
// So where the snapshots are is known once the Etcd that names the place is gone, and a pass that runs again after a conflict finds nothing left to delete.
func (r *Part) Finalize(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, apiServersEnded bool, refused []apistatus.Refusal) *Built {
	if !controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
		// A foreground deletion goes on without it, and a copy that a former leader has applied since would keep the ControlPlane, its owner.
		copied, err := r.KeptCopy(ctx, r.Client, client.ObjectKeyFromObject(cp))
		return &Built{Err: errors.Join(err, r.ReleaseCopy(ctx, copied))}
	}
	if memory.deletedSince.IsZero() {
		memory.deletedSince = r.Clock.Now()
	}
	// Live: for a deleted Etcd that the cache still holds, the claims of the one that has its name now would be labelled and reclaimed.
	etcd, err := r.Druid.Get(ctx, r.Reader, cp)
	if err != nil {
		return &Built{Err: err}
	}
	// Nothing is applied any more, so no refusal hides what the deletion waits for.
	writes.Whole(lodiav1alpha1.ConditionDatastoreReady)
	out := &Built{generation: cp.Generation, known: true}
	switch {
	case etcd != nil && etcd.ControlledBy(cp):
		r.endEtcd(ctx, cp, etcd, memory, apiServersEnded, out)
	case etcd != nil:
		memory.log.Info(ctx, r.Clock.Now(), "leaving the Etcd, its store and the claims its StatefulSet uses alone", errors.New("the ControlPlane does not control it"), "etcd", contract.EtcdName(cp.Name))
		out.deletes(fmt.Sprintf("Etcd %s is not this ControlPlane's, so its store and the claims its StatefulSet uses are left alone", contract.EtcdName(cp.Name)))
		out.Released, out.Err = r.release(ctx, cp)
	case cp.Status.Snapshots != (lodiav1alpha1.SnapshotLocation{}):
		r.clearSnapshots(ctx, cp, memory, out)
	default:
		out.deletes("the Etcd is gone, and its claims go as the class says")
		if out.Err = r.reclaimClaims(ctx, cp, memory); out.Err == nil {
			out.Released, out.Err = r.release(ctx, cp)
		}
	}
	out.tellRefused(append(refused, refusedIn(out.Err)...))
	return out
}

func (b *Built) deletes(message string) {
	b.found.Awaited = new(notReady(lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted: "+message))
}

// tellRefused ends the message with the refusals, and has the pass come back, since no event tells of the end of one.
// In Found.Refused its reason would take the place of Deleting, by which Ready quotes the message.
func (b *Built) tellRefused(refused []apistatus.Refusal) {
	if len(refused) == 0 {
		return
	}
	b.Again = consistency.Soonest(b.Again, time.Minute)
	if b.found.Awaited != nil {
		b.found.Awaited.Message += "; " + strings.Join(apistatus.Refusals("the API server refuses Lodia's write of ", refused), "; ")
	}
}

// unwritten is a write that failed, with its object.
type unwritten struct {
	error
	object string
}

func (u unwritten) Unwrap() error { return u.error }

func writeOf(object string, err error) error {
	if err == nil {
		return nil
	}
	return unwritten{err, object}
}

func refusedIn(err error) []apistatus.Refusal {
	if joined, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err); ok {
		var refused []apistatus.Refusal
		for _, each := range joined.Unwrap() {
			refused = append(refused, refusedIn(each)...)
		}
		return refused
	}
	if write, ok := errors.AsType[unwritten](err); ok && apistatus.Refused(write) {
		return []apistatus.Refusal{{Object: write.object, Why: apistatus.Why(write)}}
	}
	return nil
}

// endEtcd deletes the Etcd once it is on record where its snapshots are, each of its claims has its label, and the API servers have ended.
// They cannot without a member that is ready, so it waits for them only while there is one.
func (r *Part) endEtcd(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, memory *Memory, apiServersEnded bool, out *Built) {
	out.snapshots = new(snapshotsStatus(etcd))
	// A claim that has no label yet can only be this Etcd's: VolumesExist kept that from being created while anything else stood there.
	_, unlabelled := r.labelClaims(ctx, cp, etcd.Class())
	rollout, unread := r.Druid.Rollout(ctx, r.Client, r.Reader, &memory.engine, etcd)
	if out.datastore = cp.Status.Datastore; unread == nil {
		out.datastore = datastoreStatus(cp, etcd, rollout)
	}
	out.Err = errors.Join(unlabelled, unread)
	left := memory.deletedSince.Add(contract.PodsEndWithin).Sub(r.Clock.Now())
	waits := !etcd.Deleting() && !apiServersEnded && left > 0 && (unread != nil || etcd.ReadyMembers(rollout) > 0)
	if waits {
		out.deletes("the API servers end first, within two minutes, and the Etcd goes after them")
	} else {
		out.deletes("the Etcd goes, then its snapshots and its claims as the class says")
	}
	switch {
	case etcd.Deleting() || unlabelled != nil || cp.Status.Snapshots != *out.snapshots:
	case waits:
		out.Again = left
	default:
		err := client.IgnoreNotFound(r.Druid.Delete(ctx, r.Client, etcd))
		if err == nil {
			logf.FromContext(ctx).Info("deleting the Etcd", "etcd", etcd.Name())
		}
		out.Err = errors.Join(out.Err, writeOf("Etcd "+etcd.Name(), err))
	}
}

// clearSnapshots answers that there are none once they are gone, or stay.
func (r *Part) clearSnapshots(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory, out *Built) {
	decided, err := r.decide(ctx, cp)
	if err != nil {
		out.Err = err
		return
	}
	at := where(cp.Status.Snapshots)
	if decided.keep != "" {
		memory.log.Info(ctx, r.Clock.Now(), "keeping the snapshots", errors.New(decided.keep), "location", at)
		out.deletes(fmt.Sprintf("its snapshots at %s stay, since %s; its claims go as the class says", at, decided.keep))
		out.snapshots = &lodiav1alpha1.SnapshotLocation{}
		return
	}
	message, empty, again, err := r.deleteSnapshots(ctx, cp, memory, decided)
	if message == "" && len(refusedIn(err)) > 0 {
		message = "its snapshots at " + at + " go, then its claims as the class says"
	}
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
	// Live: the cache can lack one that a former leader has just applied.
	copied, err := r.KeptCopy(ctx, r.Reader, client.ObjectKeyFromObject(cp))
	if err != nil {
		return false, err
	}
	if err := r.ReleaseCopy(ctx, copied); err != nil {
		return false, err
	}
	_, err = r.setFinalizer(ctx, cp, func(next *lodiav1alpha1.ControlPlane) {
		controllerutil.RemoveFinalizer(next, lodiav1alpha1.DatastoreFinalizer)
	})
	err = client.IgnoreNotFound(err)
	return err == nil, writeOf("ControlPlane "+cp.Name, err)
}

// decision lets the snapshots go where keep is empty.
type decision struct {
	keep         string
	class        *lodiav1alpha1.DatastoreClass
	namespaceUID types.UID
}

const unclean = `the prefix begins with /, or holds an empty segment, a "." or a "..", or a character that a store may refuse`

func (r *Part) decide(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (decision, error) {
	location := cp.Status.Snapshots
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
		return decision{keep: unclean}, nil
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
func (r *Part) deleteSnapshots(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory, decided decision) (message string, empty bool, again time.Duration, err error) {
	location := cp.Status.Snapshots
	at := where(location)
	keep := fmt.Sprintf(`, or keep the snapshots with %s: "true"`, lodiav1alpha1.KeepSnapshotsAnnotation)
	task := client.ObjectKey{Namespace: cp.Namespace, Name: restoreTaskPrefix + string(cp.UID)}
	gone, err := r.Druid.CopyGone(ctx, r.Client, r.Reader, task)
	if err != nil {
		return "", false, 0, writeOf("EtcdCopyBackupsTask "+task.Name, err)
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
		message := fmt.Sprintf("its snapshots at %s go once nothing writes there, and %s still may; delete a pod by force only once its node is gone for good%s", at, strings.Join(waiting, ", "), keep)
		return message, false, 10 * time.Second, nil
	}
	byClass, err := r.refreshCopy(ctx, cp, memory, decided)
	if err != nil {
		return "", false, 0, err
	}
	name := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	credentials := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, credentials); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("its snapshots at %s cannot be deleted: Secret %s, whose keys delete them, is gone; create it again with the store's keys%s", at, name, keep), false, time.Minute, nil
		}
		return "", false, 0, fmt.Errorf("read Secret %s: %w", name, err)
	}
	progress, err := r.Store.Delete(ctx, location, credentials.Data)
	var refused *objectstore.Refused
	switch {
	case errors.Is(err, objectstore.ErrBusy):
		return fmt.Sprintf("its snapshots at %s go once a call to a store is free", at), false, 10 * time.Second, nil
	case errors.As(err, &refused):
		memory.log.Info(refusedCall(ctx, progress, refused), r.Clock.Now(), "the store refuses to delete the snapshots", refused, "location", at)
		mend := "in Secret " + name
		if byClass {
			mend = "of DatastoreClass " + decided.class.Name
		}
		return fmt.Sprintf("the store refuses to delete its snapshots at %s: %s; mend the store, its policy or the credentials %s%s", at, apistatus.Line(refused.Error()), mend, keep), false, time.Minute, nil
	case err != nil:
		return fmt.Sprintf("deleting its snapshots at %s failed and is retried: %s", at, apistatus.Line(objectstore.Quote(err))), false, 0, fmt.Errorf("delete the snapshots at %s, after %d objects: %w", at, progress.Deleted, err)
	case !progress.Empty:
		logf.FromContext(ctx).Info("deleting the snapshots", "location", at, "deleted", progress.Deleted)
		return "deleting its snapshots at " + at, false, time.Second, nil
	}
	logf.FromContext(ctx).Info("deleted the snapshots", "location", at, "deleted", progress.Deleted)
	return fmt.Sprintf("its snapshots at %s are deleted, and its claims go as the class says", at), true, 0, nil
}

// refusedCall has the logger of ctx hold what differs at each call: among the values of a line, a faillog.Log would take it for another step.
func refusedCall(ctx context.Context, progress objectstore.Progress, refused *objectstore.Refused) context.Context {
	return logf.IntoContext(ctx, logf.FromContext(ctx).WithValues("deleted", progress.Deleted, "cause", refused.Err))
}

// refreshCopy brings rotated keys of the class into the copy.
// A person revokes the old ones once every sidecar has the new
// (docs/install/backups.md),
// and a deletion has no sidecar left.
// It says whether the copy goes by the class, so that a pass would write over what a person mends in the copy.
func (r *Part) refreshCopy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory, decided decision) (bool, error) {
	class := decided.class
	if class.Spec.Backup == (lodiav1alpha1.EtcdBackup{}) {
		return false, nil
	}
	location := cp.Status.Snapshots
	named := r.Druid.Location(cp, class.Spec.Backup, decided.namespaceUID)
	if named.DatastoreClassName = location.DatastoreClassName; named != location {
		return false, nil
	}
	store := class.Spec.Backup.Store
	source := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: store.SecretRef.Namespace, Name: store.SecretRef.Name}, source); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	// None is created, which a namespace that is being deleted would refuse.
	existing := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)}, existing); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	data := credentialsData(source, store.Region)
	if ours := metav1.IsControlledBy(existing, cp); !ours || maps.EqualFunc(data, existing.Data, bytes.Equal) {
		return ours, nil
	}
	// With the keys of another account the prefix would look empty, and the snapshots would stay.
	// Two accounts of a store whose bucket names are per account look the same here (docs/install/backups.md).
	if !sameStore(location.Provider, existing.Data, data) {
		memory.log.Info(ctx, r.Clock.Now(), "leaving the credentials copy as it is", errors.New("the class's Secret names another store"), "secret", existing.Name)
		return false, nil
	}
	secret, err := copyContent(cp, data, held(existing))
	if err != nil {
		return false, err
	}
	secret.SetUID(existing.UID)
	return true, writeOf("Secret "+existing.Name, consistency.Locked(r.Apply(ctx, client.ApplyConfigurationFromUnstructured(secret), client.FieldOwner(contract.BuilderFieldManager), client.ForceOwnership)))
}

func sameStore(provider lodiav1alpha1.StoreProvider, a, b map[string][]byte) bool {
	was, wasErr := secretStoreFields(provider, a)
	is, isErr := secretStoreFields(provider, b)
	return wasErr == nil && isErr == nil && equality.Semantic.DeepEqual(was, is)
}

type secretField struct {
	key   string
	value **string
}

// secretFields are the keys by which etcd-backup-restore@v0.46.0 finds a store, and never key material.
func secretFields(provider lodiav1alpha1.StoreProvider, fields *lodiav1alpha1.StoreSecretFields) []secretField {
	switch provider {
	case "S3":
		return []secretField{{"endpoint", &fields.Endpoint}, {"region", &fields.Region}}
	case "GCS":
		return []secretField{{"storageAPIEndpoint", &fields.StorageAPIEndpoint}}
	case "ABS":
		return []secretField{{"storageAccount", &fields.StorageAccount}, {"domain", &fields.Domain}}
	case "Swift":
		return []secretField{{"authURL", &fields.AuthURL}, {"tenantName", &fields.TenantName}, {"domainName", &fields.DomainName}}
	}
	return nil
}

// secretStoreFields reads the keys of a store as the sidecar does.
// For every provider but GCS that is from a .json file, if there is one, and else each from the key of its name
// (etcd-backup-restore@v0.46.0 pkg/snapstore/s3_snapstore.go#L106-L139).
func secretStoreFields(provider lodiav1alpha1.StoreProvider, data map[string][]byte) (*lodiav1alpha1.StoreSecretFields, error) {
	fields := &lodiav1alpha1.StoreSecretFields{}
	wanted := secretFields(provider, fields)
	file := ""
	if provider != "GCS" {
		file = jsonKey(data)
	}
	if file != "" {
		parsed := &lodiav1alpha1.StoreSecretFields{}
		if err := objectstore.ReadJSON(data, file, parsed); err != nil {
			return nil, err
		}
		for i, field := range secretFields(provider, parsed) {
			*wanted[i].value = *field.value
		}
	} else {
		for _, field := range wanted {
			if value, ok := data[field.key]; ok {
				*field.value = new(string(value))
			}
		}
	}
	if *fields == (lodiav1alpha1.StoreSecretFields{}) {
		return nil, nil
	}
	return fields, nil
}

// jsonKey is the first in name order, as the sidecar finds the file
// (etcd-backup-restore@v0.46.0 pkg/snapstore/utils.go#L221-L235).
func jsonKey(data map[string][]byte) string {
	for _, key := range slices.Sorted(maps.Keys(data)) {
		if path.Ext(key) == ".json" {
			return key
		}
	}
	return ""
}

// KeptCopy is the copy of the class's credentials that Lodia's finalizer keeps, or nil.
func (r *Part) KeptCopy(ctx context.Context, reader client.Reader, key types.NamespacedName) (*metav1.PartialObjectMetadata, error) {
	copied := &metav1.PartialObjectMetadata{}
	copied.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	if err := reader.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.EtcdBackupSecret.Name(key.Name)}, copied); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer) {
		return nil, nil
	}
	return copied, nil
}

// ReleaseCopy asks for no owner: a name has one ControlPlane at a time, so whoever else owns the copy is gone.
func (r *Part) ReleaseCopy(ctx context.Context, copied *metav1.PartialObjectMetadata) error {
	if copied == nil {
		return nil
	}
	released := copied.DeepCopy()
	controllerutil.RemoveFinalizer(released, lodiav1alpha1.DatastoreFinalizer)
	patch := client.MergeFromWithOptions(copied, client.MergeFromWithOptimisticLock{})
	return writeOf("Secret "+copied.Name, consistency.Locked(client.IgnoreNotFound(r.Patch(ctx, released, patch, client.FieldOwner(contract.BuilderFieldManager)))))
}

func where(location lodiav1alpha1.SnapshotLocation) string {
	store := string(location.Provider)
	if location.Endpoint != "" {
		store += " " + location.Endpoint
	}
	return store + " " + location.Bucket + "/" + location.Prefix
}
