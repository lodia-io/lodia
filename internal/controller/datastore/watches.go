// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/restore"
)

// Watch has b watch what the part reads, but for the ControlPlane itself, its Secrets and etcd's NetworkPolicies, which it watches with all others.
func (r *Part) Watch(b *builder.Builder) {
	b.Owns(r.Druid.StoreObject(), builder.WithPredicates(r.Druid.StoreChanged())).
		Watches(r.Druid.RolloutObject(), handler.EnqueueRequestsFromMapFunc(r.Druid.ControlPlaneOf), builder.WithPredicates(r.Druid.RolloutChanged())).
		Owns(r.Druid.CopyTaskObject()).
		Owns(r.Druid.SnapshotTaskObject()).
		Watches(&lodiav1alpha1.DatastoreClass{}, handler.EnqueueRequestsFromMapFunc(r.controlPlanesOf)).
		Watches(&lodiav1alpha1.Backup{}, handler.EnqueueRequestsFromMapFunc(restore.RestoresOf(r.Client))).
		WatchesRawSource(source.Channel(r.Latches.told, &handler.EnqueueRequestForObject{}))
}

// named lets through one Secret of each ControlPlane.
func named(secret lodiav1alpha1.Secret) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		cp, ok := obj.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
		return ok && obj.GetName() == secret.Name(cp)
	})
}

func controlPlaneOf(_ context.Context, secret client.Object) []reconcile.Request {
	name, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: secret.GetNamespace(), Name: name}}}
}

// controlPlanesOf goes by the class of the spec, for an Etcd that is still to come, and by the one that an Etcd runs, whose edit is pending.
func (r *Part) controlPlanesOf(ctx context.Context, class client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes of a DatastoreClass", "class", class.GetName())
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
