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
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/metrics"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/versions"
	"go.lodia.io/lodia/internal/wake"
)

const (
	BackupName         = "backup"
	BackupFieldManager = "lodia/" + BackupName

	// backupTaskPrefix stands before a UID, within the length that etcddruid.Engine.CopyTo takes.
	backupTaskPrefix = "backup-"
)

// BackupReconciler seals a Backup in its source's etcd and copies the source's snapshots under the Backup's own prefix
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
	// Places are shared by every reconciler that resumes a rehearsal of a restore.
	Places        *rehearsal.Places
	OperatorImage string
	// Sample is the etcd sampler's, by which a rehearsal asks for the node's disk.
	Sample func(types.NamespacedName, types.UID) (metrics.EtcdSample, bool)

	logs faillog.Logs
}

func (r *BackupReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + BackupName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(BackupName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
		For(&lodiav1alpha1.Backup{}, builder.WithPredicates(ownWatch)).
		Owns(r.Druid.SnapshotTaskObject()).
		Owns(r.Druid.CopyTaskObject()).
		Owns(&batchv1.Job{}).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(r.backupsOf), builder.WithPredicates(sourceWatch)).
		Watches(r.Druid.StoreObject(), handler.EnqueueRequestsFromMapFunc(r.backupsOfEtcd), builder.WithPredicates(r.Druid.StoreChanged())).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.restoredKeys), builder.WithPredicates(predicate.NewPredicateFuncs(func(secret client.Object) bool {
			cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
			return ok && secret.GetName() == lodiav1alpha1.EncryptionConfigSecret.Name(cp)
		}))).
		Complete(r)
}

var ownWatch = wake.ButForMessages(func(backup *lodiav1alpha1.Backup) []metav1.Condition { return backup.Status.Conditions },
	lodiav1alpha1.ConditionReady, lodiav1alpha1.ConditionCopyDeleted)

var sourceWatch = wake.On(sourceReads, sourceWakes)

// sourceReads also holds all that is read of a ControlPlane that restores from a Backup, by live lists.
func sourceReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	if target := cp.Status.Target; target != nil {
		c.Status.Target = &lodiav1alpha1.Target{Version: target.Version}
	}
	if components := cp.Status.Components; components != nil {
		c.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.APIServerStatus{ComponentStatus: lodiav1alpha1.ComponentStatus{
			Version: components.APIServer.Version,
		}}}
	}
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Status | wake.Reason | wake.ObservedGeneration})
	c.Status.Restore = cp.Status.Restore
	return c
}

func sourceWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	return c
}

func (r *BackupReconciler) backupsOf(ctx context.Context, obj client.Object) []reconcile.Request {
	cp, ok := obj.(*lodiav1alpha1.ControlPlane)
	if !ok {
		return nil
	}
	backups := &lodiav1alpha1.BackupList{}
	if err := r.List(ctx, backups, client.InNamespace(cp.Namespace)); err != nil {
		logf.FromContext(ctx).Error(err, "could not list the Backups of a ControlPlane", "controller", BackupName, "controlPlane", client.ObjectKeyFromObject(cp))
		return nil
	}
	var requests []reconcile.Request
	for i := range backups.Items {
		backup := &backups.Items[i]
		// A Backup that is Ready waits for nothing from its source.
		// One that is being deleted waits for those that restore from it.
		source := backup.Spec.ControlPlaneRef.Name == cp.Name && !meta.IsStatusConditionTrue(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
		if source || cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && cp.Spec.RestoreFrom.BackupRef.Name == backup.Name {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(backup)})
		}
	}
	return requests
}

func (r *BackupReconciler) backupsOfEtcd(ctx context.Context, etcd client.Object) []reconcile.Request {
	var requests []reconcile.Request
	for _, source := range r.Druid.ControlPlaneOf(ctx, etcd) {
		requests = append(requests, r.backupsOf(ctx, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: source.Namespace, Name: source.Name}})...)
	}
	return requests
}

func (r *BackupReconciler) restoredKeys(ctx context.Context, secret client.Object) []reconcile.Request {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: secret.GetNamespace(), Name: secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]}, cp); err != nil {
		if !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "could not read the ControlPlane of a Secret", "controller", BackupName, "secret", client.ObjectKeyFromObject(secret))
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
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=datastoreclasses,verbs=get
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcdopstasks;etcdcopybackupstasks,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile's write of the status conflicts where what it would change has changed since the pass read it, so one from a stale copy drops no field that was recorded.
func (r *BackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	backup := &lodiav1alpha1.Backup{}
	if err := r.Reader.Get(ctx, req.NamespacedName, backup); err != nil {
		if apierrors.IsNotFound(err) {
			r.logs.Forget(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if err := r.dropRestores(ctx, backup); err != nil {
		return ctrl.Result{}, r.retry(ctx, backup, client.IgnoreNotFound(err))
	}
	if !backup.DeletionTimestamp.IsZero() {
		return r.release(ctx, backup)
	}
	// From the first pass on, since the API server refuses a finalizer that is added once the deletion has started
	// (k8s.io/apimachinery@v0.37.1 pkg/api/validation/objectmeta.go#L126-L131).
	if !controllerutil.ContainsFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer) {
		if err := r.setFinalizer(ctx, backup, true); err != nil {
			return ctrl.Result{}, r.retry(ctx, backup, err)
		}
	}
	status := backup.Status.DeepCopy()
	report := func(conditionStatus metav1.ConditionStatus, reason, message string, requeueAfter time.Duration) (ctrl.Result, error) {
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: lodiav1alpha1.ConditionReady, Status: conditionStatus, Reason: reason, Message: message, ObservedGeneration: backup.Generation,
		})
		if err := r.applyStatus(ctx, backup, status); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}
	retry := func(result ctrl.Result, err error) (ctrl.Result, error) {
		return result, r.retry(ctx, backup, err)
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

	if status.StartTime == nil {
		src, err := r.source(ctx, backup)
		if err != nil {
			return retry(ctrl.Result{}, err)
		}
		return retry(r.start(ctx, src, status, report))
	}
	held, err := r.keysHeld(ctx, backup)
	switch {
	case err != nil:
		return retry(ctrl.Result{}, err)
	case held:
		return retry(r.rehearse(ctx, backup, status, nil, report))
	}
	// A day after its start a Backup without its keys fails, whatever it waits for or meets.
	day := status.StartTime.Add(backupWithin)
	failed := func(why string) (ctrl.Result, error) {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("not copied within %s of its start: %s; create another Backup", backupWithin, why), 0)
	}
	fail := func(err error) (ctrl.Result, error) {
		if r.Clock.Now().Before(day) {
			return retry(ctrl.Result{}, err)
		}
		return failed(apistatus.Failure(err))
	}
	src, err := r.source(ctx, backup)
	if err != nil {
		return fail(err)
	}
	conditionStatus, reason, message, requeueAfter, err := r.copy(ctx, backup, status, src)
	switch {
	case err != nil:
		return fail(err)
	case reason == "":
		return retry(r.rehearse(ctx, backup, status, &src, report))
	case !restore.Final(backup, &metav1.Condition{Status: conditionStatus, Reason: reason}) && !r.Clock.Now().Before(day):
		return failed(message)
	}
	untilDay := max(0, day.Sub(r.Clock.Now())) + time.Second
	if requeueAfter > 0 {
		untilDay = min(untilDay, requeueAfter)
	}
	return report(conditionStatus, reason, message, untilDay)
}

// retry has a condition quote why a step failed, under the status and the reason that stand, and returns the error, which has the step tried again.
// In a deletion that is CopyDeleted once the copy is marked as going.
func (r *BackupReconciler) retry(ctx context.Context, backup *lodiav1alpha1.Backup, err error) error {
	if err == nil || consistency.Overtaken(err) {
		return err
	}
	// Before its first condition a pass has only written its finalizer, and read the source and its datastore.
	standing := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForDatastore, ObservedGeneration: backup.Generation}
	deleting := !backup.DeletionTimestamp.IsZero()
	if deleting {
		standing.Reason = lodiav1alpha1.ReasonDeleting
	}
	status := backup.Status.DeepCopy()
	if ready := meta.FindStatusCondition(status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
		// Nothing could write again what a finished Backup says of its copy, so an error after that is in the log alone.
		if !deleting && (ready.Status == metav1.ConditionTrue || restore.Final(backup, ready)) {
			return err
		}
		standing = *ready
	}
	if marked := meta.FindStatusCondition(status.Conditions, lodiav1alpha1.ConditionCopyDeleted); marked != nil {
		standing = *marked
	}
	standing.Message = "the next step failed and is tried again: " + apistatus.Failure(err)
	meta.SetStatusCondition(&status.Conditions, standing)
	return errors.Join(err, r.applyStatus(ctx, backup, status))
}

func notRehearsed(status *lodiav1alpha1.BackupStatus, report report, why string) (ctrl.Result, error) {
	status.CompletionTime = new(metav1.Now())
	return report(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted,
		fmt.Sprintf("copied to %s/%s, and not rehearsed: %s; start a ControlPlane from it to see that it restores", status.Snapshots.Bucket, status.Snapshots.Prefix, why), 0)
}

// keysHeld says that the copy is there, and its keys beside it: writeKeys writes them last.
func (r *BackupReconciler) keysHeld(ctx context.Context, backup *lodiav1alpha1.Backup) (bool, error) {
	keys := &metav1.PartialObjectMetadata{}
	keys.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	name := lodiav1alpha1.BackupEncryptionConfigSecretName(backup.Name)
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: name}, keys); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read Secret %s: %w", name, err)
	}
	return metav1.IsControlledBy(keys, backup), nil
}

// backupWithin bounds a Backup: one that waits longer has no copy, or a copy that nobody can tell is good.
const backupWithin = 24 * time.Hour

type sourceState struct {
	name string
	// cp is nil where no ControlPlane has the name.
	cp   *lodiav1alpha1.ControlPlane
	etcd *etcddruid.Store
	// location is where the source's store would put the Backup's copy now, while credentials holds the Secret that names part of it.
	location    lodiav1alpha1.BackupSnapshotLocation
	credentials string
	// noCredentials is a store whose Secret is missing, so that the location is not known.
	noCredentials bool
}

func (r *BackupReconciler) source(ctx context.Context, backup *lodiav1alpha1.Backup) (sourceState, error) {
	src := sourceState{name: backup.Spec.ControlPlaneRef.Name}
	cp := &lodiav1alpha1.ControlPlane{}
	err := r.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: src.name}, cp)
	switch {
	case apierrors.IsNotFound(err):
		return src, nil
	case err != nil:
		return src, err
	}
	src.cp = sourceReads(cp)
	src.credentials = lodiav1alpha1.EtcdBackupSecret.Name(src.cp.Name)
	if src.etcd, err = r.sourceEtcd(ctx, src.cp); err != nil || src.etcd == nil || src.etcd.Snapshots() == nil {
		return src, err
	}
	store := *src.etcd.Snapshots()
	fromSecret, err := storeSecretFields(ctx, r.Reader, src.etcd.Namespace(), store.Provider, src.credentials)
	switch {
	case apierrors.IsNotFound(err):
		src.noCredentials = true
	case err != nil:
		return src, err
	}
	src.location = snapshotLocation(store, fromSecret, backup.UID)
	return src, nil
}

// gone says why the source is not the one that the Backup started from, if it is not.
func (src sourceState) gone(status *lodiav1alpha1.BackupStatus) string {
	switch {
	case src.cp == nil:
		return "no ControlPlane " + src.name
	case status.SourceRef != (lodiav1alpha1.UIDReference{}) && status.SourceRef.UID != src.cp.UID:
		return fmt.Sprintf("ControlPlane %s has UID %s, not %s, which this Backup started from", src.name, src.cp.UID, status.SourceRef.UID)
	}
	return ""
}

// moved names the store that the copy is in and the one that the source names now, which are empty where nothing has moved.
func (src sourceState) moved(status *lodiav1alpha1.BackupStatus) (string, string) {
	if src.etcd == nil || src.etcd.Snapshots() == nil || src.noCredentials {
		return "", ""
	}
	key, from, to := storeMoved(status.Snapshots, src.location)
	if key != "" {
		from = fmt.Sprintf("Secret %s's %s %s", src.credentials, key, from)
	}
	return from, to
}

type report func(conditionStatus metav1.ConditionStatus, reason, message string, requeueAfter time.Duration) (ctrl.Result, error)

// start records what the Backup is taken of, once the source's etcd saves where it names and its API servers run the minor of its target.
func (r *BackupReconciler) start(ctx context.Context, src sourceState, status *lodiav1alpha1.BackupStatus, report report) (ctrl.Result, error) {
	if src.cp == nil {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+src.name, 0)
	}
	if src.etcd != nil && src.etcd.Snapshots() == nil {
		class, _ := src.etcd.Class()
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("the ControlPlane's class %s has no backup store", class), 0)
	}
	if waiting := sealable(src.cp, src.etcd); waiting != "" {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, waiting, 0)
	}
	if src.noCredentials {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("no Secret %s, whose keys name part of the store", src.credentials), 10*time.Second)
	}
	etcd := src.etcd
	if why := unrecordable(*etcd.Snapshots()); why != "" {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("Etcd %s names a backup store that status.snapshots cannot hold: %s", etcd.Name(), why), 10*time.Second)
	}
	if why := unrecordable(src.location.SnapshotLocation); why != "" {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("the location of the Backup's copy in the store of Etcd %s is one status.snapshots cannot hold: %s", etcd.Name(), why), 10*time.Second)
	}
	elsewhere, err := r.Druid.Elsewhere(ctx, r.Reader, etcd)
	if err != nil {
		return ctrl.Result{}, err
	}
	if elsewhere != "" {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "the members save elsewhere than the store that the Backup records: "+elsewhere, 10*time.Second)
	}
	version, waiting := apiServersVersion(src.cp)
	if waiting != "" {
		return report(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, waiting, 0)
	}
	status.SourceRef = lodiav1alpha1.UIDReference{Name: src.cp.Name, UID: src.cp.UID}
	status.KubernetesVersion = version
	status.Networking = *src.cp.Spec.Networking.DeepCopy()
	status.Snapshots = src.location
	if quota := etcd.Quota(); quota != nil {
		status.QuotaBackendBytes = new(quota.DeepCopy())
	}
	status.StartTime = new(metav1.Now())
	return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of "+src.cp.Name, 0)
}

// apiServersVersion is the version whose API servers write the etcd. A Backup records it, since a restore runs that minor.
func apiServersVersion(cp *lodiav1alpha1.ControlPlane) (string, string) {
	if cp.Status.Target == nil {
		return "", "ControlPlane " + cp.Name + " has no status.target yet"
	}
	target := cp.Status.Target.Version
	components := cp.Status.Components
	if components == nil || components.APIServer.Version == "" {
		return target, ""
	}
	running, _ := versions.Minor(components.APIServer.Version)
	if wanted, _ := versions.Minor(target); running != wanted {
		return "", fmt.Sprintf("the API servers of %s run %s and its target is %s: a Backup records the minor that writes the etcd", cp.Name, components.APIServer.Version, target)
	}
	return components.APIServer.Version, ""
}

// copy takes the Backup from its seal to its keys. It looks at the steps from the last back, so that a task that etcd-druid tidied away is not asked for again.
// An empty reason is a copy with its keys written.
func (r *BackupReconciler) copy(ctx context.Context, backup *lodiav1alpha1.Backup, status *lodiav1alpha1.BackupStatus, src sourceState) (metav1.ConditionStatus, string, string, time.Duration, error) {
	if gone := src.gone(status); gone != "" {
		return metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, gone, 0, nil
	}
	if src.etcd != nil && src.etcd.Snapshots() == nil {
		class, _ := src.etcd.Class()
		return metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("the ControlPlane's class %s has no backup store", class), 0, nil
	}
	// Before the wait for the datastore, since a move restarts a single member.
	if from, to := src.moved(status); from != "" {
		return metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("the source's backup store moved from %s to %s while the Backup was taken, and the snapshots that hold the seal are in the first; create another Backup", from, to), 0, nil
	}
	name := src.name
	task := backupTaskPrefix + string(backup.UID)
	key := client.ObjectKey{Namespace: backup.Namespace, Name: task}
	destination := status.Snapshots.Bucket + "/" + status.Snapshots.Prefix
	copyTask, err := r.Druid.CopyOf(ctx, r.Client, key)
	switch {
	case err == nil:
		if why, _, failed := copyTask.Failed(); failed {
			return metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the copy failed: " + why + "; create another Backup", 0, nil
		}
		if !copyTask.Succeeded() {
			return metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, fmt.Sprintf("EtcdCopyBackupsTask %s copies the newest snapshots of %s to %s", task, name, destination), 0, nil
		}
		return r.lastLook(ctx, backup, status, src)
	case !apierrors.IsNotFound(err):
		return "", "", "", 0, err
	}
	if waiting := sealable(src.cp, src.etcd); waiting != "" {
		return metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, waiting, 0, nil
	}
	if src.noCredentials {
		return metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("no Secret %s, whose keys name part of the store", src.credentials), 10 * time.Second, nil
	}
	snapshot, err := r.Druid.SnapshotOf(ctx, r.Client, key)
	switch {
	case err != nil:
		return "", "", "", 0, err
	case snapshot == nil && src.etcd.NoSnapshotYet() != "":
		return metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, src.etcd.NoSnapshotYet(), 0, nil
	case snapshot == nil:
		revision, err := r.seal(ctx, src.etcd, backup.UID)
		if errors.Is(err, rpctypes.ErrNoSpace) {
			return metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, fmt.Sprintf(`etcd of %s refuses the seal: %v; see https://docs.lodia.io/runbooks/etcd-full/`, name, rpctypes.ErrNoSpace), time.Minute, nil
		}
		if err != nil {
			return "", "", "", 0, err
		}
		// After the seal: a full snapshot that its task asks for holds what was written before the task.
		if err := r.Druid.FullSnapshot(ctx, r.Client, BackupFieldManager, taskMeta(backup, src.cp, task), src.etcd); err != nil {
			return "", "", "", 0, err
		}
		return metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, fmt.Sprintf("the seal is at revision %d in %s's etcd; EtcdOpsTask %s asks for a full snapshot", revision, name, task), 0, nil
	case snapshot.Succeeded():
		// To where the status says, since a restore reads it there.
		// @todo: until etcd-backup-restore orders snapshot sets by revision, the copy may take a compaction Job's set without the seal (todo.md).
		if err := r.Druid.CopyTo(ctx, r.Client, BackupFieldManager, taskMeta(backup, src.cp, task), src.etcd, status.Snapshots.SnapshotLocation); err != nil {
			return "", "", "", 0, err
		}
		return metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, fmt.Sprintf("EtcdCopyBackupsTask %s copies the newest snapshots of %s to %s", task, name, destination), 0, nil
	}
	state, requeueAfter := snapshot.State(), time.Duration(0)
	if snapshot.Ended() {
		if state, requeueAfter, err = r.Druid.Resend(ctx, r.Client, r.Clock.Now(), snapshot, status.StartTime.Time); err != nil {
			return "", "", "", 0, err
		}
	}
	message := fmt.Sprintf("the seal is in %s's etcd; EtcdOpsTask %s, which asks for a full snapshot, is %s", name, task, state)
	return metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, message, requeueAfter, nil
}

// lastLook asks the source once the copy is there, before the keys go with it.
// A copy of a source that is being deleted can be empty, and one whose target moved on can hold another minor's data.
func (r *BackupReconciler) lastLook(ctx context.Context, backup *lodiav1alpha1.Backup, status *lodiav1alpha1.BackupStatus, src sourceState) (metav1.ConditionStatus, string, string, time.Duration, error) {
	recorded, _ := versions.Minor(status.KubernetesVersion)
	switch {
	case !src.cp.DeletionTimestamp.IsZero():
		return metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("ControlPlane %s is being deleted, and the copy may hold none of its data; create another Backup of a ControlPlane that is not", src.name), 0, nil
	case src.etcd == nil:
		return metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("ControlPlane %s controls no Etcd %s, whose store the copy has to be in", src.name, contract.EtcdName(src.name)), 0, nil
	case src.noCredentials:
		return metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("no Secret %s, whose keys name part of the store", src.credentials), 10 * time.Second, nil
	case src.cp.Status.Target != nil:
		if minor, _ := versions.Minor(src.cp.Status.Target.Version); minor != recorded {
			return metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("the target of ControlPlane %s moved to %s after the Backup started at %s, and the copy may hold that minor's data; create another Backup", src.name, src.cp.Status.Target.Version, status.KubernetesVersion), 0, nil
		}
	}
	reason, message, err := r.writeKeys(ctx, backup, src.cp)
	if err != nil || reason == "" {
		return "", "", "", 0, err
	}
	var requeueAfter time.Duration
	if reason == lodiav1alpha1.ReasonObjectsControlledElsewhere {
		requeueAfter = time.Minute
	}
	return metav1.ConditionFalse, reason, message, requeueAfter, nil
}

// rehearse restores the copy in a Job, which says whether the seal came back (docs/decisions/rehearse-a-restore.md).
// Without an answer within a day it is Ready, and says why it was not rehearsed.
func (r *BackupReconciler) rehearse(ctx context.Context, backup *lodiav1alpha1.Backup, status *lodiav1alpha1.BackupStatus, src *sourceState, report report) (ctrl.Result, error) {
	now := r.Clock.Now()
	day := status.StartTime.Add(backupWithin)
	untilDay := day.Sub(now)
	key := client.ObjectKey{Namespace: backup.Namespace, Name: backupTaskPrefix + string(backup.UID)}
	destination := status.Snapshots.Bucket + "/" + status.Snapshots.Prefix
	unrehearsed := func(why string) (ctrl.Result, error) {
		return notRehearsed(status, report, why)
	}
	unanswered := func(last rehearsal.State) (ctrl.Result, error) {
		if last.Answer == rehearsal.None {
			return unrehearsed(fmt.Sprintf("no rehearsal answered within %s of its start; the last: %s", backupWithin, last.Words))
		}
		return unrehearsed(fmt.Sprintf("no rehearsal answered within %s of its start", backupWithin))
	}
	fail := func(err error) (ctrl.Result, error) {
		if now.Before(day) {
			return ctrl.Result{}, err
		}
		return unrehearsed(fmt.Sprintf("no rehearsal answered within %s of its start: %s", backupWithin, apistatus.Failure(err)))
	}
	answered := func(state rehearsal.State) (ctrl.Result, error) {
		if state.Answer == rehearsal.Failed {
			return report(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("Job %s failed on the copy at %s: %s; create another Backup", key.Name, destination, state.Words), 0)
		}
		status.CompletionTime = new(metav1.Now())
		return report(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, fmt.Sprintf("copied to %s, and restored by Job %s: %s", destination, key.Name, state.Words), 0)
	}
	// Live and before the source: a Job's yes or no outranks what a pass reads of the source, and a resumed Job is waited for regardless.
	job := &batchv1.Job{}
	if err := r.Reader.Get(ctx, key, job); err != nil {
		if !apierrors.IsNotFound(err) {
			// An answer is never taken off a Job, so one that the cache shows is there.
			if r.Get(ctx, key, job) == nil && metav1.IsControlledBy(job, backup) {
				if seen := rehearsal.Of(job); seen.Answer == rehearsal.Proven || seen.Answer == rehearsal.Failed {
					return answered(seen)
				}
			}
			return fail(fmt.Errorf("read Job %s: %w", key.Name, err))
		}
		job = nil
	}
	ours := job != nil && metav1.IsControlledBy(job, backup)
	var last rehearsal.State
	if ours {
		last = rehearsal.Of(job)
	}
	if last.Answer == rehearsal.Proven || last.Answer == rehearsal.Failed {
		return answered(last)
	}
	if running := ours && last.Answer == "" && !ptr.Deref(job.Spec.Suspend, false); !running {
		switch {
		case r.Places.Max == 0:
			return unrehearsed("fleet.maxConcurrentRestoreRehearsals is 0")
		case !now.Before(day):
			return unanswered(last)
		}
		if src == nil {
			read, err := r.source(ctx, backup)
			if err != nil {
				return ctrl.Result{}, err
			}
			src = &read
		}
		// The Job is made from the source's sidecar and reads the store with the source's credentials.
		gone := src.gone(status)
		if gone == "" && !src.cp.DeletionTimestamp.IsZero() {
			gone = "ControlPlane " + src.name + " is being deleted"
		}
		from, to := src.moved(status)
		if src.etcd != nil && src.etcd.Snapshots() == nil {
			from, to = storeOf(status.Snapshots.SnapshotLocation), "none"
		}
		switch {
		case gone != "":
			return unrehearsed(gone)
		case from != "":
			return unrehearsed(fmt.Sprintf("the source's store moved from %s to %s, and its credentials may not read the copy", from, to))
		case last.Answer == rehearsal.None:
			next := last.At.Add(min(time.Hour, last.At.Sub(status.StartTime.Time)))
			if wait := next.Sub(now); wait > 0 {
				return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, fmt.Sprintf("Job %s ended without an answer: %s; the next rehearsal starts at %s", key.Name, last.Words, next.UTC().Format(time.RFC3339)), min(wait, untilDay))
			}
			if err := client.IgnoreNotFound(r.Delete(ctx, job, client.Preconditions{UID: new(job.UID)}, client.PropagationPolicy(metav1.DeletePropagationBackground))); err != nil {
				return ctrl.Result{}, fmt.Errorf("delete Job %s: %w", key.Name, err)
			}
			return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, fmt.Sprintf("Job %s ended without an answer: %s; the next rehearsal starts now", key.Name, last.Words), time.Second)
		case job == nil:
			created, waiting, err := r.createJob(ctx, backup, status, *src, key)
			if err != nil || created == nil {
				if err != nil {
					return ctrl.Result{}, err
				}
				return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "a rehearsal of the restore waits for "+waiting, min(10*time.Second, untilDay))
			}
			job = created
		}
		if !metav1.IsControlledBy(job, backup) {
			return report(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, elsewhere("Job", job), time.Minute)
		}
		if ptr.Deref(job.Spec.Suspend, false) {
			running, _, resumed, err := r.Places.Resume(ctx, r.Client, r.Reader, now, BackupFieldManager, job)
			switch {
			case consistency.Overtaken(err):
				return ctrl.Result{RequeueAfter: time.Second}, nil
			case err != nil:
				return ctrl.Result{}, err
			case !resumed:
				return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing,
					fmt.Sprintf("Job %s waits for a place: %d rehearsals of restores run, and fleet.maxConcurrentRestoreRehearsals is %d", key.Name, running, r.Places.Max), min(time.Minute, untilDay))
			}
		}
	}
	state, waiting, wake, err := rehearsal.Judge(ctx, r.Client, r.Reader, now, BackupFieldManager, job)
	switch {
	case consistency.Overtaken(err):
		return ctrl.Result{RequeueAfter: time.Second}, nil
	case err != nil:
		return fail(err)
	case state.Answer == rehearsal.Proven || state.Answer == rehearsal.Failed:
		return answered(state)
	case !now.Before(day):
		return unanswered(state)
	case state.Answer == rehearsal.None:
		next := state.At.Add(min(time.Hour, state.At.Sub(status.StartTime.Time)))
		return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, fmt.Sprintf("Job %s ended without an answer: %s; the next rehearsal starts at %s", key.Name, state.Words, next.UTC().Format(time.RFC3339)), min(max(time.Second, next.Sub(now)), untilDay))
	}
	return report(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, fmt.Sprintf("Job %s restores the copy at %s, and waits for %s", key.Name, destination, waiting), min(wake, untilDay))
}

// createJob is nil while the source's StatefulSet has no sidecar to make the Job from, and then says so.
func (r *BackupReconciler) createJob(ctx context.Context, backup *lodiav1alpha1.Backup, status *lodiav1alpha1.BackupStatus, src sourceState, key client.ObjectKey) (*batchv1.Job, string, error) {
	switch {
	case src.etcd == nil:
		return nil, fmt.Sprintf("Etcd %s, whose store the copy has to be in", contract.EtcdName(src.name)), nil
	case src.noCredentials:
		return nil, fmt.Sprintf("Secret %s, whose keys name part of the store and read the copy", src.credentials), nil
	}
	sidecar, err := r.Druid.Sidecar(ctx, r.Reader, src.cp)
	if err != nil || sidecar == nil {
		return nil, fmt.Sprintf("the StatefulSet of Etcd %s, whose sidecar it is made from", contract.EtcdName(src.name)), err
	}
	restoring := rehearsal.Restore{
		Name: key.Name, Namespace: key.Namespace, ControlPlane: src.name,
		Owner:         *metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup")),
		OperatorImage: r.OperatorImage,
		Sidecar:       sidecar,
		Place:         status.Snapshots.SnapshotLocation,
		MarkKey:       contract.BackupSealKey(backup.UID),
		MarkValue:     string(backup.UID),
	}
	if sample, ok := r.Sample(client.ObjectKeyFromObject(src.cp), src.cp.UID); ok {
		restoring.Database = sample.DBSize
	}
	job := restoring.Job()
	// Not an apply, which would take over a Job of this name.
	if err := r.Create(ctx, job, client.FieldOwner(BackupFieldManager)); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, "", fmt.Errorf("create Job %s: %w", key.Name, err)
		}
		if err := r.Reader.Get(ctx, key, job); err != nil {
			return nil, "", fmt.Errorf("read Job %s: %w", key.Name, err)
		}
	}
	return job, "", nil
}

func elsewhere(kind string, obj client.Object) string {
	owner := "it has no controller"
	if ref := metav1.GetControllerOfNoCopy(obj); ref != nil {
		owner = fmt.Sprintf("its controller is %s %s with UID %s", ref.Kind, ref.Name, ref.UID)
	}
	return fmt.Sprintf("%s %s exists and %s; Lodia writes it only where none exists: delete it", kind, obj.GetName(), owner)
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

// storeMoved returns the key of the credentials Secret that differs, if it is one, and the two stores, which are empty where nothing has moved.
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

func storeSecretFields(ctx context.Context, reader client.Reader, namespace string, provider lodiav1alpha1.StoreProvider, name string) (*lodiav1alpha1.StoreSecretFields, error) {
	secret := &corev1.Secret{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, secret); err != nil {
		return nil, fmt.Errorf("read Secret %s: %w", name, err)
	}
	fields, err := secretStoreFields(provider, secret.Data)
	if err != nil {
		return nil, fmt.Errorf("read Secret %s: %w", name, err)
	}
	return fields, nil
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
// (etcd-backup-restore@v0.46.0 pkg/snapstore/utils.go#L221-L235).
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

// seal returns the revision that created the Backup's key. A second try does not move it on.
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
		return 0, fmt.Errorf("seal the Backup in Etcd %s: %w", etcd.Name(), err)
	case response.Succeeded:
		return response.Header.GetRevision(), nil
	}
	kvs := response.Responses[0].GetResponseRange().GetKvs()
	if len(kvs) == 0 {
		return 0, fmt.Errorf("the seal %s is neither absent nor present in the etcd of Etcd %s", key, etcd.Name())
	}
	return kvs[0].GetCreateRevision(), nil
}

func taskMeta(backup *lodiav1alpha1.Backup, source *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       backup.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: source.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))},
	}
}

// writeKeys copies the source's encryption keys after the copy of its data.
// The builder keeps every key that it ever wrote there, so they open all that the copy holds.
func (r *BackupReconciler) writeKeys(ctx context.Context, backup *lodiav1alpha1.Backup, source *lodiav1alpha1.ControlPlane) (string, string, error) {
	name := lodiav1alpha1.BackupEncryptionConfigSecretName(backup.Name)
	existing := &metav1.PartialObjectMetadata{}
	existing.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: name}, existing)
	switch {
	case err == nil && metav1.IsControlledBy(existing, backup):
		return "", "", nil
	case err == nil:
		// Keys that are held for another Backup of this name were left by one that went without its release, and nothing else lets them go.
		if controllerutil.ContainsFinalizer(existing, lodiav1alpha1.RestoreSourceFinalizer) {
			if err := r.setFinalizer(ctx, existing, false); err != nil {
				return "", "", err
			}
		}
		owner := "it has no controller"
		if ref := metav1.GetControllerOfNoCopy(existing); ref != nil {
			owner = fmt.Sprintf("its controller is %s %s with UID %s", ref.Kind, ref.Name, ref.UID)
		}
		return lodiav1alpha1.ReasonObjectsControlledElsewhere, fmt.Sprintf("Secret %s exists and %s; Lodia writes it only where none exists: delete it", name, owner), nil
	case !apierrors.IsNotFound(err):
		return "", "", fmt.Errorf("read Secret %s: %w", name, err)
	}
	keys := &corev1.Secret{}
	from := lodiav1alpha1.EncryptionConfigSecret.Name(source.Name)
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: source.Namespace, Name: from}, keys)
	if apierrors.IsNotFound(err) || err == nil && len(keys.Data[lodiav1alpha1.EncryptionConfigKey]) == 0 {
		return lodiav1alpha1.ReasonFailed, "the source's encryption keys could not be read after the copy: Secret " + from + " holds no " + lodiav1alpha1.EncryptionConfigKey + "; create another Backup", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("read Secret %s: %w", from, err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       backup.Namespace,
			Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: source.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))},
			// The garbage collector deletes the keys while a Backup that is deleted in the foreground still exists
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

// tidy marks the Backup with its UID before it deletes the tasks and the Job.
// Without the mark, one whose status is lost later would pass for new, and be sealed again.
func (r *BackupReconciler) tidy(ctx context.Context, backup *lodiav1alpha1.Backup, marked bool) (ctrl.Result, error) {
	if !marked {
		if err := r.mark(ctx, backup); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	for _, obj := range []client.Object{r.Druid.SnapshotTaskObject(), r.Druid.CopyTaskObject(), &batchv1.Job{}} {
		if err := r.deleteControlled(ctx, backup, obj); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *BackupReconciler) deleteControlled(ctx context.Context, backup *lodiav1alpha1.Backup, obj client.Object) error {
	gvk, err := r.GroupVersionKindFor(obj)
	if err != nil {
		return err
	}
	name := backupTaskPrefix + string(backup.UID)
	if err := r.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: name}, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read %s %s: %w", gvk.Kind, name, err)
	}
	if !metav1.IsControlledBy(obj, backup) {
		return nil
	}
	if err := r.Delete(ctx, obj, client.Preconditions{UID: new(obj.GetUID())}, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete %s %s: %w", gvk.Kind, name, err)
	}
	return nil
}

func (r *BackupReconciler) mark(ctx context.Context, backup *lodiav1alpha1.Backup) error {
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	metav1.SetMetaDataAnnotation(&backup.ObjectMeta, lodiav1alpha1.SealedUIDAnnotation, string(backup.UID))
	if err := r.Patch(ctx, backup, patch, client.FieldOwner(BackupFieldManager)); err != nil {
		return fmt.Errorf("mark Backup %s as sealed: %w", backup.Name, consistency.Locked(err))
	}
	return nil
}

// release marks the copy as going before anything is deleted, so that every restore from it is either registered and waited for, or refused.
func (r *BackupReconciler) release(ctx context.Context, backup *lodiav1alpha1.Backup) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer) {
		return ctrl.Result{}, nil
	}
	// First, since restores may hold the deletion, and the Job its place, for long.
	if err := r.deleteControlled(ctx, backup, &batchv1.Job{}); err != nil {
		return ctrl.Result{}, r.retry(ctx, backup, err)
	}
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	completed := ready != nil && ready.Status == metav1.ConditionTrue && ready.Reason == lodiav1alpha1.ReasonCompleted
	if _, marked := backup.Annotations[lodiav1alpha1.SealedUIDAnnotation]; completed && !marked {
		if err := r.mark(ctx, backup); err != nil {
			return ctrl.Result{}, r.retry(ctx, backup, client.IgnoreNotFound(err))
		}
	}
	decided, err := r.decideCopy(ctx, backup)
	if err != nil {
		return ctrl.Result{}, r.retry(ctx, backup, err)
	}
	at := where(backup.Status.Snapshots.SnapshotLocation)
	switch {
	case decided.goes && !copyMarked(backup):
		return r.markCopy(ctx, backup)
	case decided.keep != "":
		r.logs.Of(client.ObjectKeyFromObject(backup)).Info(ctx, r.Clock.Now(), "keeping the copy", errors.New(decided.keep), "location", at)
		if copyMarked(backup) {
			if err := r.copyDeleted(ctx, backup, metav1.ConditionFalse, lodiav1alpha1.ReasonKept, fmt.Sprintf("the copy at %s stays, since %s; without it again while the Backup is held, the copy goes", at, decided.keep)); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	keys := &metav1.PartialObjectMetadata{}
	keys.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	name := lodiav1alpha1.BackupEncryptionConfigSecretName(backup.Name)
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: name}, keys)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, r.retry(ctx, backup, fmt.Errorf("read Secret %s: %w", name, err))
	}
	found := err == nil
	// No restore needs a Backup that is not sealed, and no seal is made once the deletion has started.
	if completed && backup.Annotations[lodiav1alpha1.SealedUIDAnnotation] == string(backup.UID) {
		holder, err := r.restoring(ctx, backup, found)
		waits := fmt.Sprintf("goes once ControlPlane %s, which restores from the Backup, has an encryption configuration of its own and a completed restore", holder)
		switch {
		case err != nil:
			return ctrl.Result{}, r.retry(ctx, backup, err)
		case holder != "" && decided.goes:
			return ctrl.Result{}, r.copyDeleted(ctx, backup, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, fmt.Sprintf("the copy at %s %s", at, waits))
		case holder != "":
			// CopyDeleted cannot name the holder where the copy stays, since that condition refuses every later restore (copyMarked).
			status := backup.Status.DeepCopy()
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "the Backup " + waits, ObservedGeneration: backup.Generation,
			})
			return ctrl.Result{}, r.applyStatus(ctx, backup, status)
		}
	}
	if decided.goes {
		if result, done, err := r.deleteCopy(ctx, backup, decided); !done || err != nil {
			return result, err
		}
	}
	if found && controllerutil.ContainsFinalizer(keys, lodiav1alpha1.RestoreSourceFinalizer) {
		if err := r.setFinalizer(ctx, keys, false); err != nil {
			return ctrl.Result{}, r.retry(ctx, backup, err)
		}
	}
	return ctrl.Result{}, r.retry(ctx, backup, r.setFinalizer(ctx, backup, false))
}

// restoring names a ControlPlane that still needs the Backup: its restore is not complete, or it has no encryption configuration of its own yet.
func (r *BackupReconciler) restoring(ctx context.Context, backup *lodiav1alpha1.Backup, backupKeys bool) (string, error) {
	// Live, since one that the cache does not hold yet would find no Backup to restore.
	controlPlanes := &lodiav1alpha1.ControlPlaneList{}
	if err := r.Reader.List(ctx, controlPlanes, client.InNamespace(backup.Namespace)); err != nil {
		return "", fmt.Errorf("list the ControlPlanes: %w", err)
	}
	marked, registered := copyMarked(backup), restoresOf(backup)
	for i := range controlPlanes.Items {
		cp := &controlPlanes.Items[i]
		switch {
		case !cp.DeletionTimestamp.IsZero(), cp.Status.Restore != (lodiav1alpha1.RestoreStatus{}) && cp.Status.Restore.BackupRef.UID != backup.UID:
			continue
		// One made after the mark is refused its restore, and would hold the Backup for good.
		case marked && cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) && !slices.Contains(registered, cp.UID):
			continue
		case !marked && cp.Spec.RestoreFrom.BackupRef.Name != backup.Name:
			continue
		}
		keys := &metav1.PartialObjectMetadata{}
		keys.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
		name := lodiav1alpha1.EncryptionConfigSecret.Name(cp.Name)
		err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, keys)
		if client.IgnoreNotFound(err) != nil {
			return "", fmt.Errorf("read Secret %s: %w", name, err)
		}
		ownKeys := err == nil && metav1.IsControlledBy(keys, cp)
		// Without the Backup's keys it can never get its own.
		if !ownKeys && !backupKeys {
			continue
		}
		if !ownKeys || cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) {
			return cp.Name, nil
		}
	}
	return "", nil
}

func (r *BackupReconciler) setFinalizer(ctx context.Context, obj client.Object, held bool) error {
	gvk, err := r.GroupVersionKindFor(obj)
	if err != nil {
		return err
	}
	patch := client.MergeFromWithOptions(obj.DeepCopyObject().(client.Object), client.MergeFromWithOptimisticLock{})
	if held {
		controllerutil.AddFinalizer(obj, lodiav1alpha1.RestoreSourceFinalizer)
	} else {
		controllerutil.RemoveFinalizer(obj, lodiav1alpha1.RestoreSourceFinalizer)
	}
	if err := r.Patch(ctx, obj, patch, client.FieldOwner(BackupFieldManager)); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("write the finalizers of %s %s: %w", gvk.Kind, obj.GetName(), consistency.Locked(err))
	}
	return nil
}

func (r *BackupReconciler) applyStatus(ctx context.Context, backup *lodiav1alpha1.Backup, status *lodiav1alpha1.BackupStatus) error {
	w := statuswrite.Writer{Client: r.Client, Manager: BackupFieldManager, Events: r.Events}
	written, err := statuswrite.Write(ctx, w, backup, func(next *lodiav1alpha1.Backup) { next.Status = *status })
	if err != nil {
		return err
	}
	*backup = *written
	return nil
}
