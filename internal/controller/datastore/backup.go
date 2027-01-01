// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/wake"
)

const (
	BackupName         = "backup"
	BackupFieldManager = "lodia/" + BackupName
)

// BackupReconciler answers for each Backup why it cannot be taken: no Etcd has a store.
type BackupReconciler struct {
	client.Client
	// Reader must not be a cache.
	Reader client.Reader
	Events events.EventRecorder
	Druid  *etcddruid.Engine
}

func (r *BackupReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + BackupName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(BackupName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.Backup{}, builder.WithPredicates(ownWatch)).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(r.backupsOf), builder.WithPredicates(sourceWatch)).
		Watches(r.Druid.StoreObject(), handler.EnqueueRequestsFromMapFunc(r.backupsOfEtcd), builder.WithPredicates(r.Druid.StoreChanged())).
		Complete(r)
}

var ownWatch = wake.ButForMessages(func(backup *lodiav1alpha1.Backup) []metav1.Condition { return backup.Status.Conditions },
	lodiav1alpha1.ConditionReady)

var sourceWatch = wake.On(sourceReads, sourceWakes)

func sourceReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Status | wake.Reason | wake.ObservedGeneration})
	return c
}

func sourceWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	return c
}

func (r *BackupReconciler) backupsOf(ctx context.Context, cp client.Object) []reconcile.Request {
	backups := &lodiav1alpha1.BackupList{}
	if err := r.List(ctx, backups, client.InNamespace(cp.GetNamespace())); err != nil {
		logf.FromContext(ctx).Error(err, "could not list the Backups of a ControlPlane", "controller", BackupName, "controlPlane", client.ObjectKeyFromObject(cp))
		return nil
	}
	var requests []reconcile.Request
	for i := range backups.Items {
		if backups.Items[i].Spec.ControlPlaneRef.Name == cp.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&backups.Items[i])})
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

// +kubebuilder:rbac:groups=lodia.io,resources=backups,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=backups/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *BackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	backup := &lodiav1alpha1.Backup{}
	if err := r.Reader.Get(ctx, req.NamespacedName, backup); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// From the first pass on, since the API server refuses a finalizer that is added once the deletion has started
	// (k8s.io/apimachinery@v0.37.1 pkg/api/validation/objectmeta.go#L126-L131).
	held := backup.DeletionTimestamp.IsZero()
	if controllerutil.ContainsFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer) != held {
		if err := r.setFinalizer(ctx, backup, held); err != nil {
			return ctrl.Result{}, r.retry(ctx, backup, err)
		}
	}
	if !held || restore.Final(backup, meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)) {
		return ctrl.Result{}, nil
	}
	source, etcd, err := r.source(ctx, backup)
	if err != nil {
		return ctrl.Result{}, r.retry(ctx, backup, err)
	}
	name := backup.Spec.ControlPlaneRef.Name
	ready := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, ObservedGeneration: backup.Generation}
	switch {
	case source == nil:
		ready.Reason, ready.Message = lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+name
	case etcd == nil:
		ready.Reason, ready.Message = lodiav1alpha1.ReasonWaitingForDatastore, sealable(source)
	default:
		ready.Reason, ready.Message = lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("Etcd %s of ControlPlane %s has no backup store", etcd.Name(), name)
	}
	return ctrl.Result{}, r.writeReady(ctx, backup, ready)
}

// retry has Ready quote why a step failed, under the status and the reason that stand, and returns the error, which has the step tried again.
func (r *BackupReconciler) retry(ctx context.Context, backup *lodiav1alpha1.Backup, err error) error {
	if consistency.Overtaken(err) {
		return err
	}
	// Before its first condition a pass has only written its finalizer, and read the source and its datastore.
	standing := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForDatastore, ObservedGeneration: backup.Generation}
	if !backup.DeletionTimestamp.IsZero() {
		standing.Reason = lodiav1alpha1.ReasonDeleting
	}
	if ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
		standing = *ready
	}
	standing.Message = "the next step failed and is tried again: " + apistatus.Failure(err)
	return errors.Join(err, r.writeReady(ctx, backup, standing))
}

// source is the ControlPlane that the Backup names with the Etcd that it controls, each nil where there is none.
func (r *BackupReconciler) source(ctx context.Context, backup *lodiav1alpha1.Backup) (*lodiav1alpha1.ControlPlane, *etcddruid.Store, error) {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: backup.Spec.ControlPlaneRef.Name}, cp); err != nil {
		return nil, nil, client.IgnoreNotFound(err)
	}
	source := sourceReads(cp)
	etcd, err := r.sourceEtcd(ctx, source)
	return source, etcd, err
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

// sealable is what a source without an Etcd waits for.
func sealable(source *lodiav1alpha1.ControlPlane) string {
	ready := meta.FindStatusCondition(source.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	switch {
	case !source.DeletionTimestamp.IsZero():
		return "ControlPlane " + source.Name + " is being deleted"
	case ptr.Deref(source.Spec.Paused, false):
		return "ControlPlane " + source.Name + " is paused"
	case ready == nil:
		return "DatastoreReady of " + source.Name + " is not written yet"
	case ready.Status != metav1.ConditionTrue:
		return fmt.Sprintf("DatastoreReady of %s is %s (%s)", source.Name, ready.Status, ready.Reason)
	case ready.ObservedGeneration != source.Generation:
		return fmt.Sprintf("DatastoreReady of %s does not cover its last edit yet", source.Name)
	}
	return fmt.Sprintf("ControlPlane %s controls no Etcd %s", source.Name, contract.EtcdName(source.Name))
}

func (r *BackupReconciler) setFinalizer(ctx context.Context, backup *lodiav1alpha1.Backup, held bool) error {
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if held {
		controllerutil.AddFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer)
	} else {
		controllerutil.RemoveFinalizer(backup, lodiav1alpha1.RestoreSourceFinalizer)
	}
	if err := client.IgnoreNotFound(r.Patch(ctx, backup, patch, client.FieldOwner(BackupFieldManager))); err != nil {
		return fmt.Errorf("write the finalizers of Backup %s: %w", backup.Name, consistency.Locked(err))
	}
	return nil
}

func (r *BackupReconciler) writeReady(ctx context.Context, backup *lodiav1alpha1.Backup, ready metav1.Condition) error {
	w := statuswrite.Writer{Client: r.Client, Manager: BackupFieldManager, Events: r.Events}
	_, err := statuswrite.Write(ctx, w, backup, func(next *lodiav1alpha1.Backup) { meta.SetStatusCondition(&next.Status.Conditions, ready) })
	return err
}
