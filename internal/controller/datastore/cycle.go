// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/wake"
)

const (
	BackupRehearsalName         = "backup-rehearsal"
	BackupRehearsalFieldManager = "lodia/" + BackupRehearsalName
)

// BackupRehearsalReconciler writes BackupReady, which is True of no ControlPlane: no etcd has a store.
type BackupRehearsalReconciler struct {
	client.Client
	Record *consistency.Record
	Events events.EventRecorder
}

func (r *BackupRehearsalReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + BackupRehearsalName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(BackupRehearsalName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(backupRehearsalWatch)).
		Owns(&appsv1.StatefulSet{}, builder.WithPredicates(comesOrGoes)).
		Complete(r)
}

// comesOrGoes lets an update through where it is another object under the name: a watch that broke off may show both events as one.
var comesOrGoes = predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool { return e.ObjectOld.GetUID() != e.ObjectNew.GetUID() }}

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
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch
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
	set, err := ownEtcd(ctx, r.Client, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.report(ctx, stored, unstored(contract.EtcdName(cp.Name), set != nil))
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
func unstored(name string, exists bool) metav1.Condition {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionBackupReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForDatastore, Message: fmt.Sprintf("this ControlPlane has no StatefulSet %s yet", name)}
	if exists {
		c.Reason, c.Message = lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("StatefulSet %s has no backup store", name)
	}
	return c
}
