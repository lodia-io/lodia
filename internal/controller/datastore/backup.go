// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statusapply"
)

const (
	BackupName         = "backup"
	BackupFieldManager = "lodia/" + BackupName

	// backupTaskPrefix stands before a UID, within the length that
	// etcddruid.Engine.CopyTo takes.
	backupTaskPrefix = "backup-"
)

// BackupReconciler seals a Backup in its source's etcd and copies the source's
// snapshots under the Backup's own prefix
// (docs/decisions/backups-are-sealed.md).
type BackupReconciler struct {
	client.Client
	// Reader must not be a cache.
	Reader     client.Reader
	Events     events.EventRecorder
	Druid      *etcddruid.Engine
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock
	Store      Store
}

func (r *BackupReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + BackupName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(BackupName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
		For(&lodiav1alpha1.Backup{}).
		Owns(r.Druid.SnapshotTaskObject()).
		Owns(r.Druid.CopyTaskObject()).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(r.backupsOf)).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.restoredKeys), builder.WithPredicates(predicate.NewPredicateFuncs(func(secret client.Object) bool {
			cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
			return ok && secret.GetName() == lodiav1alpha1.EncryptionConfigSecret.Name(cp)
		}))).
		Complete(r)
}

func (r *BackupReconciler) backupsOf(ctx context.Context, obj client.Object) []reconcile.Request {
	cp, ok := obj.(*lodiav1alpha1.ControlPlane)
	if !ok {
		return nil
	}
	backups := &lodiav1alpha1.BackupList{}
	if err := r.List(ctx, backups, client.InNamespace(cp.Namespace)); err != nil {
		logf.FromContext(ctx).Error(err, "list the Backups of a ControlPlane", "controlPlane", cp.Name)
		return nil
	}
	var requests []reconcile.Request
	for i := range backups.Items {
		backup := &backups.Items[i]
		// A Backup that is Ready waits for nothing from its source. One that is
		// being deleted waits for those that restore from it.
		source := backup.Spec.ControlPlaneRef.Name == cp.Name && !meta.IsStatusConditionTrue(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
		if source || cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && cp.Spec.RestoreFrom.BackupRef.Name == backup.Name {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(backup)})
		}
	}
	return requests
}

func (r *BackupReconciler) restoredKeys(ctx context.Context, secret client.Object) []reconcile.Request {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: secret.GetNamespace(), Name: secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]}, cp); err != nil {
		if !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "read the ControlPlane of an encryption configuration", "secret", secret.GetName())
		}
		return nil
	}
	if cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}) {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: cp.Namespace, Name: cp.Spec.RestoreFrom.BackupRef.Name}}}
}

// +kubebuilder:rbac:groups=lodia.io,resources=backups,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=backups/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=backups/finalizers,verbs=update
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcdopstasks;etcdcopybackupstasks,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile writes one status in a pass at most, under the resourceVersion that
// it read, so that a write from a stale copy drops no field that was recorded.
func (r *BackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	backup := &lodiav1alpha1.Backup{}
	if err := r.Reader.Get(ctx, req.NamespacedName, backup); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if conflict, err := r.dropRestores(ctx, backup); err != nil || conflict {
		return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err
	}
	if !backup.DeletionTimestamp.IsZero() {
		return r.release(ctx, backup)
	}
	// From the first pass on, since the API server refuses a finalizer that is
	// added once the deletion has started
	// (k8s.io/apimachinery@v0.37.1 pkg/api/validation/objectmeta.go#L126-L131).
	if !controllerutil.ContainsFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer) {
		if conflict, err := r.setFinalizer(ctx, backup, true); err != nil || conflict {
			return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err
		}
	}
	status := backup.Status.DeepCopy()
	report := func(conditionStatus metav1.ConditionStatus, reason, message string, requeueAfter time.Duration) (ctrl.Result, error) {
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: lodiav1alpha1.ConditionReady, Status: conditionStatus, Reason: reason, Message: message, ObservedGeneration: backup.Generation,
		})
		conflict, err := r.applyStatus(ctx, backup, status)
		switch {
		case err != nil:
			return ctrl.Result{}, err
		case conflict:
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	completed := ready != nil && ready.Status == metav1.ConditionTrue && ready.Reason == lodiav1alpha1.ReasonCompleted
	mark, marked := backup.Annotations[lodiav1alpha1.SealedUIDAnnotation]
	switch {
	case completed && (!marked || mark == string(backup.UID)):
		return r.tidy(ctx, backup, marked)
	case marked:
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonSealLost, fmt.Sprintf("the Backup was sealed as %s; its status, which says where the copy is, did not come back with it, so it is never sealed again: restore the management cluster from a backup that keeps UIDs and status", mark), 0)
	case restore.Final(backup, ready):
		return ctrl.Result{}, nil
	}

	name := backup.Spec.ControlPlaneRef.Name
	source := &lodiav1alpha1.ControlPlane{}
	err := r.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: name}, source)
	switch {
	case apierrors.IsNotFound(err):
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+name, 0)
	case err != nil:
		return ctrl.Result{}, err
	case status.SourceRef != (lodiav1alpha1.UIDReference{}) && status.SourceRef.UID != source.UID:
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, fmt.Sprintf("ControlPlane %s has UID %s, not %s, which this Backup started from", name, source.UID, status.SourceRef.UID), 0)
	}
	etcd, err := r.sourceEtcd(ctx, source)
	if err != nil {
		return ctrl.Result{}, err
	}
	if etcd != nil && etcd.Snapshots() == nil {
		class, _ := etcd.Class()
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("the ControlPlane's class %s has no backup store", class), 0)
	}
	credentials := lodiav1alpha1.EtcdBackupSecret.Name(source.Name)
	var location lodiav1alpha1.BackupSnapshotLocation
	var noCredentials bool
	if etcd != nil {
		store := *etcd.Snapshots()
		fromSecret, err := storeSecretFields(ctx, r.Reader, etcd.Namespace(), store.Provider, credentials)
		switch {
		case apierrors.IsNotFound(err):
			noCredentials = true
		case err != nil:
			return ctrl.Result{}, err
		}
		location = snapshotLocation(store, fromSecret, backup.UID)
		// The holder of the full snapshot Lease never falls, so it can show a
		// seal that the store lacks once the store has moved, or moved away and
		// back. A copy task that exists changes nothing: its Job reads the
		// credentials when it starts. The check comes before the wait for the
		// datastore, since a move restarts a single member.
		if status.StartTime != nil && !noCredentials {
			if key, from, to := storeMoved(status.Snapshots, location); from != "" {
				if key != "" {
					from = fmt.Sprintf("Secret %s's %s %s", credentials, key, from)
				}
				return report(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("the source's backup store moved from %s to %s while the Backup was taken, and the snapshots that hold the seal are in the first; create another Backup", from, to), 0)
			}
		}
	}
	if waiting := sealable(source, etcd); waiting != "" {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, waiting, 0)
	}
	if noCredentials {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("no Secret %s, whose keys name part of the store", credentials), 10*time.Second)
	}

	if status.StartTime == nil {
		if why := unrecordable(*etcd.Snapshots()); why != "" {
			return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("Etcd %s names a backup store that status.snapshots cannot hold: %s", etcd.Name(), why), 10*time.Second)
		}
		if why := unrecordable(location.SnapshotLocation); why != "" {
			return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("the location of the Backup's copy in the store of Etcd %s is one status.snapshots cannot hold: %s", etcd.Name(), why), 10*time.Second)
		}
		status.SourceRef = lodiav1alpha1.UIDReference{Name: source.Name, UID: source.UID}
		if source.Status.Kubernetes != nil && source.Status.Kubernetes.Version != "" {
			status.KubernetesVersion = source.Status.Kubernetes.Version
		} else if source.Status.Target != nil {
			status.KubernetesVersion = source.Status.Target.Version
		}
		status.Networking = *source.Spec.Networking.DeepCopy()
		status.Snapshots = location
		status.StartTime = new(metav1.Now())
		return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "sealing", 0)
	}
	if status.Seal == (lodiav1alpha1.BackupSeal{}) {
		revision, err := r.seal(ctx, etcd, backup.UID)
		if errors.Is(err, rpctypes.ErrNoSpace) {
			return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, fmt.Sprintf(`etcd of %s refuses the seal: %v; see https://docs.lodia.io/runbooks/etcd-full/`, name, err), time.Minute)
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		status.Seal = lodiav1alpha1.BackupSeal{Revision: revision}
		if quota := etcd.Quota(); quota != nil {
			status.Seal.QuotaBackendBytes = new(quota.DeepCopy())
		}
		return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, fmt.Sprintf("the seal is at revision %d in %s's etcd", revision, name), 0)
	}

	task := backupTaskPrefix + string(backup.UID)
	if message, requeueAfter, err := r.flush(ctx, backup, source, etcd, status.Seal.Revision); message != "" || err != nil {
		if err != nil {
			return ctrl.Result{}, err
		}
		return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, message, requeueAfter)
	}

	copyTask, err := r.Druid.CopyOf(ctx, r.Client, client.ObjectKey{Namespace: backup.Namespace, Name: task})
	destination := status.Snapshots.Bucket + "/" + status.Snapshots.Prefix
	copying := fmt.Sprintf("EtcdCopyBackupsTask %s copies the newest snapshots of %s to %s", task, name, destination)
	switch {
	case apierrors.IsNotFound(err):
		// To where the status says, since a restore reads it there.
		// @todo: until etcd-backup-restore orders snapshot sets by revision, the copy may take a compaction Job's set without the seal (todo.md).
		if err := r.Druid.CopyTo(ctx, r.Client, BackupFieldManager, taskMeta(backup, source, task), etcd, status.Snapshots.SnapshotLocation); err != nil {
			return ctrl.Result{}, err
		}
		return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, copying, 0)
	case err != nil:
		return ctrl.Result{}, err
	}
	if why, _, failed := copyTask.Failed(); failed {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the copy failed: "+why+"; create another Backup", 0)
	}
	if !copyTask.Succeeded() {
		return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, copying, 0)
	}

	if reason, message, err := r.writeKeys(ctx, backup, source); reason != "" || err != nil {
		if err != nil {
			return ctrl.Result{}, err
		}
		var requeueAfter time.Duration
		if reason == lodiav1alpha1.ReasonObjectsControlledElsewhere {
			requeueAfter = time.Minute
		}
		return report(metav1.ConditionFalse, reason, message, requeueAfter)
	}
	status.CompletionTime = new(metav1.Now())
	return report(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, fmt.Sprintf("sealed at revision %d and copied to %s", status.Seal.Revision, destination), 0)
}

func (r *BackupReconciler) sourceEtcd(ctx context.Context, source *lodiav1alpha1.ControlPlane) (*etcddruid.Store, error) {
	etcd, err := r.Druid.Get(ctx, r.Client, source)
	if err != nil || etcd == nil {
		return nil, err
	}
	if !etcd.ControlledBy(source) {
		return nil, nil
	}
	return etcd, nil
}

func sealable(source *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store) string {
	ready := meta.FindStatusCondition(source.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	switch {
	case !source.DeletionTimestamp.IsZero():
		return "ControlPlane " + source.Name + " is being deleted"
	case ready == nil:
		return "DatastoreReady of " + source.Name + " is not written yet"
	case ready.Status != metav1.ConditionTrue || ready.ObservedGeneration != source.Generation:
		return fmt.Sprintf("DatastoreReady of %s is %s (%s) for generation %d", source.Name, ready.Status, ready.Reason, ready.ObservedGeneration)
	case etcd == nil:
		return fmt.Sprintf("ControlPlane %s controls no Etcd %s", source.Name, contract.EtcdName(source.Name))
	}
	return ""
}

func snapshotLocation(store lodiav1alpha1.SnapshotLocation, fromSecret *lodiav1alpha1.StoreSecretFields, backup types.UID) lodiav1alpha1.BackupSnapshotLocation {
	location := store
	location.Prefix = backupPrefix(store.Prefix, backup)
	return lodiav1alpha1.BackupSnapshotLocation{SnapshotLocation: location, FromSecret: fromSecret}
}

// storeMoved returns the key of the credentials Secret that differs, if it is
// one, and the two stores, which are empty where nothing has moved.
func storeMoved(recorded, now lodiav1alpha1.BackupSnapshotLocation) (string, string, string) {
	if recorded.Provider != now.Provider || recorded.Endpoint != now.Endpoint || recorded.Bucket != now.Bucket || recorded.Prefix != now.Prefix {
		return "", storeOf(recorded.SnapshotLocation), storeOf(now.SnapshotLocation)
	}
	was, is := ptr.Deref(recorded.FromSecret, lodiav1alpha1.StoreSecretFields{}), ptr.Deref(now.FromSecret, lodiav1alpha1.StoreSecretFields{})
	before, after := secretFields(now.Provider, &was), secretFields(now.Provider, &is)
	for i := range before {
		if !ptr.Equal(*before[i].value, *after[i].value) {
			return before[i].key, secretValue(*before[i].value), secretValue(*after[i].value)
		}
	}
	return "", "", ""
}

func secretValue(value *string) string {
	if value == nil {
		return "unset"
	}
	return strconv.Quote(*value)
}

type secretField struct {
	key   string
	value **string
}

// secretFields are the keys by which etcd-backup-restore@v0.45.3 finds a store,
// and never key material.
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

func storeSecretFields(ctx context.Context, reader client.Reader, namespace string, provider lodiav1alpha1.StoreProvider, name string) (*lodiav1alpha1.StoreSecretFields, error) {
	secret := &corev1.Secret{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, secret); err != nil {
		return nil, err
	}
	fields, err := secretStoreFields(provider, secret.Data)
	if err != nil {
		return nil, fmt.Errorf("read Secret %s: %w", name, err)
	}
	return fields, nil
}

// secretStoreFields reads the keys of a store as the sidecar does. For every
// provider but GCS that is from a .json file, if there is one, and else each
// from the key of its name
// (etcd-backup-restore@v0.45.3 pkg/snapstore/s3_snapstore.go#L106-L139).
func secretStoreFields(provider lodiav1alpha1.StoreProvider, data map[string][]byte) (*lodiav1alpha1.StoreSecretFields, error) {
	fields := &lodiav1alpha1.StoreSecretFields{}
	wanted := secretFields(provider, fields)
	file := ""
	if provider != "GCS" {
		file = jsonKey(data)
	}
	if file != "" {
		parsed := &lodiav1alpha1.StoreSecretFields{}
		if err := json.Unmarshal(data[file], parsed); err != nil {
			return nil, fmt.Errorf("read the key %s: %w", file, err)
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
// (etcd-backup-restore@v0.45.3 pkg/snapstore/utils.go#L221-L235).
func jsonKey(data map[string][]byte) string {
	for _, key := range slices.Sorted(maps.Keys(data)) {
		if path.Ext(key) == ".json" {
			return key
		}
	}
	return ""
}

// storeOf leaves the object's own part out of the prefix.
func storeOf(location lodiav1alpha1.SnapshotLocation) string {
	store := string(location.Provider)
	if location.Endpoint != "" {
		store += " " + location.Endpoint
	}
	return store + " " + location.Bucket + "/" + path.Dir(path.Dir(location.Prefix))
}

// backupPrefix puts backups/<UID> in place of a source's controlplanes/<UID>.
func backupPrefix(source string, backup types.UID) string {
	return path.Join(path.Dir(path.Dir(source)), "backups", string(backup))
}

// seal returns the revision that created the Backup's key. A second try does
// not move it on.
func (r *BackupReconciler) seal(ctx context.Context, etcd *etcddruid.Store, uid types.UID) (int64, error) {
	c, err := r.EtcdClient(ctx, etcd)
	if err != nil {
		return 0, fmt.Errorf("connect to the etcd of Etcd %s: %w", etcd.Name(), err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(ctx, etcdRequestTimeout)
	defer cancel()
	key := contract.BackupSealKey(uid)
	response, err := c.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(uid))).
		Else(clientv3.OpGet(key)).
		Commit()
	switch {
	case err != nil:
		return 0, err
	case response.Succeeded:
		return response.Header.GetRevision(), nil
	}
	kvs := response.Responses[0].GetResponseRange().GetKvs()
	if len(kvs) == 0 {
		return 0, fmt.Errorf("the seal %s is neither absent nor present in the etcd of Etcd %s", key, etcd.Name())
	}
	return kvs[0].GetCreateRevision(), nil
}

// flush asks for full snapshots until their Lease shows the seal. A delta that
// holds it is not enough: the copy takes the newest full snapshot with the
// deltas after it, and nothing from deltas alone
// (etcd-backup-restore@v0.45.3 pkg/miscellaneous/miscellaneous.go#L196-L214).
func (r *BackupReconciler) flush(ctx context.Context, backup *lodiav1alpha1.Backup, source *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, revision int64) (string, time.Duration, error) {
	lease := etcd.FullSnapshotLease()
	held, ignored, err := r.Druid.FullSnapshotRevision(ctx, r.Reader, etcd)
	if err != nil || held >= revision {
		return "", 0, err
	}
	name := backupTaskPrefix + string(backup.UID)
	state, wait, err := r.Druid.FullSnapshot(ctx, r.Client, r.Clock, BackupFieldManager, taskMeta(backup, source, name), etcd, backup.Status.StartTime.Time)
	if err != nil {
		return "", 0, err
	}
	requeueAfter := sooner(10*time.Second, wait)
	message := []string{fmt.Sprintf("the seal is at revision %d in %s's etcd; the store holds a full snapshot up to %d (Lease %s); EtcdOpsTask %s is %s",
		revision, source.Name, held, lease, name, state)}
	if ignored {
		message = append(message, fmt.Sprintf("ignored Lease %s, created before Etcd %s", lease, etcd.Name()))
	}
	if backupReady := meta.FindStatusCondition(source.Status.Conditions, lodiav1alpha1.ConditionBackupReady); backupReady != nil && backupReady.Status == metav1.ConditionFalse {
		message = append(message, fmt.Sprintf("BackupReady of %s is False: %s", source.Name, backupReady.Message))
	}
	return strings.Join(message, "; "), requeueAfter, nil
}

func taskMeta(backup *lodiav1alpha1.Backup, source *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       backup.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: source.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))},
	}
}

// writeKeys copies the source's encryption keys after the copy of its data. PKI
// keeps every key that it ever wrote there, so they open all that the copy
// holds.
func (r *BackupReconciler) writeKeys(ctx context.Context, backup *lodiav1alpha1.Backup, source *lodiav1alpha1.ControlPlane) (string, string, error) {
	name := lodiav1alpha1.BackupEncryptionConfigSecretName(backup.Name)
	existing := &metav1.PartialObjectMetadata{}
	existing.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: name}, existing)
	switch {
	case err == nil && metav1.IsControlledBy(existing, backup):
		return "", "", nil
	case err == nil:
		// Keys that are held for another Backup of this name were left by one
		// that went without its release, and nothing else lets them go.
		if controllerutil.ContainsFinalizer(existing, lodiav1alpha1.RestoreSourceFinalizer) {
			if _, err := r.setFinalizer(ctx, existing, false); err != nil {
				return "", "", err
			}
		}
		owner := "it has no controller"
		if ref := metav1.GetControllerOfNoCopy(existing); ref != nil {
			owner = fmt.Sprintf("its controller is %s %s with UID %s", ref.Kind, ref.Name, ref.UID)
		}
		return lodiav1alpha1.ReasonObjectsControlledElsewhere, fmt.Sprintf("Secret %s exists and %s; the backup reconciler writes it only where none exists: delete it", name, owner), nil
	case !apierrors.IsNotFound(err):
		return "", "", err
	}
	keys := &corev1.Secret{}
	from := lodiav1alpha1.EncryptionConfigSecret.Name(source.Name)
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: source.Namespace, Name: from}, keys)
	if apierrors.IsNotFound(err) || err == nil && len(keys.Data[lodiav1alpha1.EncryptionConfigKey]) == 0 {
		return lodiav1alpha1.ReasonFailed, "the source's encryption keys could not be read after the copy: Secret " + from + " holds no " + lodiav1alpha1.EncryptionConfigKey + "; create another Backup", nil
	}
	if err != nil {
		return "", "", err
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       backup.Namespace,
			Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: source.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))},
			// The garbage collector deletes the keys while a Backup that is
			// deleted in the foreground still exists
			// (kubernetes@v1.37.0 pkg/controller/garbagecollector/garbagecollector.go#L634-L659).
			Finalizers: []string{lodiav1alpha1.RestoreSourceFinalizer},
		},
		Type:      corev1.SecretTypeOpaque,
		Immutable: new(true),
		Data:      map[string][]byte{lodiav1alpha1.EncryptionConfigKey: keys.Data[lodiav1alpha1.EncryptionConfigKey]},
	}
	// Not an apply, which would adopt a Secret that is there.
	if err := r.Create(ctx, secret, client.FieldOwner(BackupFieldManager)); err != nil {
		return "", "", fmt.Errorf("create Secret %s: %w", name, err)
	}
	return "", "", nil
}

// tidy marks the Backup with its UID before it deletes the tasks. Without the
// mark, one whose status is lost later would pass for new, and be sealed again.
func (r *BackupReconciler) tidy(ctx context.Context, backup *lodiav1alpha1.Backup, marked bool) (ctrl.Result, error) {
	if !marked {
		if conflict, err := r.mark(ctx, backup); err != nil || conflict {
			return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, client.IgnoreNotFound(err)
		}
	}
	key := client.ObjectKey{Namespace: backup.Namespace, Name: backupTaskPrefix + string(backup.UID)}
	for _, task := range []client.Object{r.Druid.SnapshotTaskObject(), r.Druid.CopyTaskObject()} {
		if err := r.Get(ctx, key, task); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return ctrl.Result{}, err
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, task, client.Preconditions{UID: new(task.GetUID())})); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *BackupReconciler) mark(ctx context.Context, backup *lodiav1alpha1.Backup) (bool, error) {
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	metav1.SetMetaDataAnnotation(&backup.ObjectMeta, lodiav1alpha1.SealedUIDAnnotation, string(backup.UID))
	err := r.Patch(ctx, backup, patch, client.FieldOwner(BackupFieldManager))
	if apierrors.IsConflict(err) {
		return true, nil
	}
	return false, err
}

// release marks the copy as going before anything is deleted, so that every
// restore from it is either registered and waited for, or refused.
func (r *BackupReconciler) release(ctx context.Context, backup *lodiav1alpha1.Backup) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer) {
		return ctrl.Result{}, nil
	}
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	completed := ready != nil && ready.Status == metav1.ConditionTrue && ready.Reason == lodiav1alpha1.ReasonCompleted
	if _, marked := backup.Annotations[lodiav1alpha1.SealedUIDAnnotation]; completed && !marked {
		if conflict, err := r.mark(ctx, backup); err != nil || conflict {
			return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, client.IgnoreNotFound(err)
		}
	}
	decided, err := r.decideCopy(ctx, backup)
	if err != nil {
		return ctrl.Result{}, err
	}
	at := where(backup.Status.Snapshots.SnapshotLocation)
	switch {
	case decided.goes && !copyMarked(backup):
		return r.markCopy(ctx, backup)
	case decided.keep != "":
		logf.FromContext(ctx).Info("keeping the copy", "location", at, "why", decided.keep)
		if copyMarked(backup) {
			if conflict, err := r.copyDeleted(ctx, backup, metav1.ConditionFalse, lodiav1alpha1.ReasonKept, fmt.Sprintf("the copy at %s stays, since %s; without it again while the Backup is held, the copy goes", at, decided.keep)); err != nil || conflict {
				return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err
			}
		}
	}
	keys := &metav1.PartialObjectMetadata{}
	keys.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: lodiav1alpha1.BackupEncryptionConfigSecretName(backup.Name)}, keys)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	found := err == nil
	// No restore needs a Backup that is not sealed, and no seal is made once
	// the deletion has started.
	if completed && backup.Annotations[lodiav1alpha1.SealedUIDAnnotation] == string(backup.UID) {
		holder, err := r.restoring(ctx, backup, found)
		switch {
		case err != nil:
			return ctrl.Result{}, err
		case holder != "" && decided.goes:
			conflict, err := r.copyDeleted(ctx, backup, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting,
				fmt.Sprintf("the copy at %s goes once ControlPlane %s, which restores from the Backup, has an encryption configuration of its own and a completed restore", at, holder))
			return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err
		case holder != "":
			return ctrl.Result{}, nil
		}
	}
	if decided.goes {
		if result, done, err := r.deleteCopy(ctx, backup, decided); !done || err != nil {
			return result, err
		}
	}
	if found && controllerutil.ContainsFinalizer(keys, lodiav1alpha1.RestoreSourceFinalizer) {
		if conflict, err := r.setFinalizer(ctx, keys, false); err != nil || conflict {
			return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err
		}
	}
	conflict, err := r.setFinalizer(ctx, backup, false)
	return ctrl.Result{RequeueAfter: requeueOnConflict(conflict)}, err
}

// restoring names a ControlPlane that still needs the Backup: its restore is
// not complete, or it has no encryption configuration of its own yet.
func (r *BackupReconciler) restoring(ctx context.Context, backup *lodiav1alpha1.Backup, backupKeys bool) (string, error) {
	// Live, since one that the cache does not hold yet would find no Backup to
	// restore.
	controlPlanes := &lodiav1alpha1.ControlPlaneList{}
	if err := r.Reader.List(ctx, controlPlanes, client.InNamespace(backup.Namespace)); err != nil {
		return "", err
	}
	marked, registered := copyMarked(backup), restoresOf(backup)
	for i := range controlPlanes.Items {
		cp := &controlPlanes.Items[i]
		switch {
		case !cp.DeletionTimestamp.IsZero(), cp.Status.Restore != (lodiav1alpha1.RestoreStatus{}) && cp.Status.Restore.BackupRef.UID != backup.UID:
			continue
		// One made after the mark is refused its restore, and would hold the
		// Backup for good.
		case marked && cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) && !slices.Contains(registered, cp.UID):
			continue
		case !marked && cp.Spec.RestoreFrom.BackupRef.Name != backup.Name:
			continue
		}
		keys := &metav1.PartialObjectMetadata{}
		keys.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
		err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.EncryptionConfigSecret.Name(cp.Name)}, keys)
		if client.IgnoreNotFound(err) != nil {
			return "", err
		}
		ownKeys := err == nil && metav1.IsControlledBy(keys, cp)
		// Without the Backup's keys it can never get its own.
		if !ownKeys && !backupKeys {
			continue
		}
		if !ownKeys || cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) {
			logf.FromContext(ctx).Info("keeping the Backup until the ControlPlane restoring from it has its own encryption configuration and a completed restore", "controlPlane", cp.Name)
			return cp.Name, nil
		}
	}
	return "", nil
}

func (r *BackupReconciler) setFinalizer(ctx context.Context, obj client.Object, held bool) (bool, error) {
	patch := client.MergeFromWithOptions(obj.DeepCopyObject().(client.Object), client.MergeFromWithOptimisticLock{})
	if held {
		controllerutil.AddFinalizer(obj, lodiav1alpha1.RestoreSourceFinalizer)
	} else {
		controllerutil.RemoveFinalizer(obj, lodiav1alpha1.RestoreSourceFinalizer)
	}
	err := r.Patch(ctx, obj, patch, client.FieldOwner(BackupFieldManager))
	if apierrors.IsConflict(err) {
		return true, nil
	}
	return false, client.IgnoreNotFound(err)
}

func requeueOnConflict(conflict bool) time.Duration {
	if conflict {
		return time.Second
	}
	return 0
}

// applyStatus writes the whole status, since an apply removes what it leaves
// out. The bool says that the read was stale.
func (r *BackupReconciler) applyStatus(ctx context.Context, backup *lodiav1alpha1.Backup, status *lodiav1alpha1.BackupStatus) (bool, error) {
	read, fields := backup.Status, *status
	read.Conditions, fields.Conditions = nil, nil
	if equality.Semantic.DeepEqual(read, fields) && !slices.ContainsFunc(status.Conditions, func(c metav1.Condition) bool {
		return statusapply.Differs(meta.FindStatusCondition(backup.Status.Conditions, c.Type), c)
	}) {
		return false, nil
	}
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(status)
	if err != nil {
		return false, err
	}
	err = statusapply.Writer{Client: r.Client, Manager: BackupFieldManager, Events: r.Events}.ApplyLocked(ctx, "Backup", backup, backup.Status.Conditions, content, status.Conditions...)
	if apierrors.IsConflict(err) {
		return true, nil
	}
	return false, err
}
