// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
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
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/wake"
)

const (
	BackupRehearsalName         = "backup-rehearsal"
	BackupRehearsalFieldManager = "lodia/" + BackupRehearsalName
)

// BackupRehearsalReconciler writes BackupReady, which is True of no ControlPlane: no Etcd has a store.
type BackupRehearsalReconciler struct {
	client.Client
	Record *consistency.Record
	Events events.EventRecorder
	Druid  *etcddruid.Engine
}

func (r *BackupRehearsalReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + BackupRehearsalName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(BackupRehearsalName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(backupRehearsalWatch)).
		Owns(r.Druid.StoreObject(), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

var backupRehearsalWatch = wake.On(backupRehearsalReads, backupRehearsalWakes)

func backupRehearsalReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	return wake.Copy(cp)
}

func backupRehearsalWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *BackupRehearsalReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	ctx, begins, err := r.Record.Begin(ctx, req.NamespacedName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, stored); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := backupRehearsalReads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		return ctrl.Result{}, nil
	}
	etcd, err := r.Druid.Get(ctx, r.Client, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if etcd != nil && !etcd.ControlledBy(cp) {
		etcd = nil
	}
	return ctrl.Result{}, r.report(ctx, stored, unstored(etcd))
}

func (r *BackupRehearsalReconciler) report(ctx context.Context, stored *lodiav1alpha1.ControlPlane, c metav1.Condition) error {
	c.ObservedGeneration = stored.Generation
	w := statuswrite.Writer{Client: r.Client, Manager: BackupRehearsalFieldManager, Events: r.Events}
	_, err := statuswrite.Write(ctx, w, stored, func(next *lodiav1alpha1.ControlPlane) {
		meta.SetStatusCondition(&next.Status.Conditions, c)
	})
	return err
}

// unstored is BackupReady of an etcd without snapshots.
func unstored(etcd *etcddruid.Store) metav1.Condition {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionBackupReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForDatastore, Message: "this ControlPlane has no Etcd yet"}
	if etcd != nil {
		c.Reason, c.Message = lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("Etcd %s has no backup store", etcd.Name())
	}
	return c
}
