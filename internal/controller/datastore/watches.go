// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

// Watch has b watch what the part reads, but for the ControlPlane itself, its Secrets and etcd's NetworkPolicies, which it watches with all others.
func (r *Part) Watch(b *builder.Builder) {
	b.Owns(&appsv1.StatefulSet{}, builder.WithPredicates(etcdWatch)).
		Watches(&lodiav1alpha1.DatastoreClass{}, handler.EnqueueRequestsFromMapFunc(r.controlPlanesOf)).
		Watches(&lodiav1alpha1.Backup{}, handler.EnqueueRequestsFromMapFunc(r.restoresOf))
}

// etcdWatch keeps out the revision that the StatefulSet comes from, its conditions, and a resync.
var etcdWatch = predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
	return !equality.Semantic.DeepEqual(etcdReads(e.ObjectOld), etcdReads(e.ObjectNew))
}}

// etcdReads is what a pass reads of the StatefulSet of an etcd, whose generation tells of every change of its spec.
func etcdReads(obj client.Object) *appsv1.StatefulSet {
	set, ok := obj.(*appsv1.StatefulSet)
	if !ok {
		return nil
	}
	s := set.Status
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			UID: set.UID, Generation: set.Generation, DeletionTimestamp: set.DeletionTimestamp,
			Annotations: set.Annotations, OwnerReferences: set.OwnerReferences,
		},
		Status: appsv1.StatefulSetStatus{
			ObservedGeneration: s.ObservedGeneration, UpdateRevision: s.UpdateRevision,
			Replicas: s.Replicas, ReadyReplicas: s.ReadyReplicas, UpdatedReplicas: s.UpdatedReplicas, AvailableReplicas: s.AvailableReplicas,
		},
	}
}

// controlPlanesOf goes by the class of the spec, for an etcd that is still to come, and by the one that an etcd runs, whose edit is pending.
func (r *Part) controlPlanesOf(ctx context.Context, class client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "could not list the ControlPlanes of a DatastoreClass", "controller", contract.Builder, "datastoreClass", class.GetName())
		return nil
	}
	var requests []reconcile.Request
	for i := range list.Items {
		cp := &list.Items[i]
		// Also one that names no class, since the default may have moved.
		if name := cp.Spec.DatastoreClassName; name == "" || name == class.GetName() || cp.Status.Datastore.ClassRef.Name == class.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		}
	}
	return requests
}

func (r *Part) restoresOf(ctx context.Context, backup client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list, client.InNamespace(backup.GetNamespace()), client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "could not list the ControlPlanes restored from a Backup", "controller", contract.Builder, "backup", client.ObjectKeyFromObject(backup))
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
