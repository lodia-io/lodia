// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"slices"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/envoygateway"
)

// Watch has b watch what the parts read, but for the ControlPlane itself.
func (p *Parts) Watch(mgr ctrl.Manager, b *builder.Builder) error {
	b.Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}, builder.OnlyMetadata).
		Owns(&networkingv1.NetworkPolicy{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(controlPlaneOf), builder.WithPredicates(predicate.NewPredicateFuncs(p.watches))).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(p.replacements), builder.WithPredicates(replaced))
	if p.DiscoveryURL != "" {
		changed := builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})
		b.WatchesMetadata(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(p.documentsOf)).
			Watches(&admissionregistrationv1.ValidatingAdmissionPolicy{}, mappedOnce(p.publishing), changed).
			Watches(&admissionregistrationv1.ValidatingAdmissionPolicyBinding{}, mappedOnce(p.publishing), changed)
	}
	if p.BackendTrafficPolicy {
		b.Owns(&envoygateway.BackendTrafficPolicy{})
	}
	if !p.GatewayAPI {
		return nil
	}
	b.Owns(&gatewayv1.TLSRoute{}).
		Watches(&gatewayv1.TLSRoute{}, handler.EnqueueRequestsFromMapFunc(p.holders)).
		Watches(&gatewayv1.Gateway{}, handler.EnqueueRequestsFromMapFunc(p.parented), builder.WithPredicates(listenersChanged)).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(p.sharers), builder.WithPredicates(createdOrDeleted))
	return mgr.GetFieldIndexer().IndexField(context.Background(), &gatewayv1.TLSRoute{}, hostnamesIndex, routeHostnames)
}

// replaced lets through what may change the replacements: restore.Source finds the source by UID, also while it is being deleted.
var replaced = predicate.Funcs{
	CreateFunc: func(event.CreateEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool { return e.ObjectOld.GetUID() != e.ObjectNew.GetUID() },
}

// replacements are the ControlPlanes that were restored from source, since its deletion may release them.
func (p *Parts) replacements(ctx context.Context, source client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := p.List(ctx, list, client.InNamespace(source.GetNamespace()), client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes that may replace a source", "source", source.GetName())
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if list.Items[i].Status.Restore.SourceRef.UID == source.GetUID() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}

func controlPlaneOf(_ context.Context, secret client.Object) []reconcile.Request {
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: secret.GetNamespace(), Name: secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]}}}
}

func (p *Parts) watches(secret client.Object) bool {
	cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	return ok && (slices.Contains(restartOnlyNames(cp), secret.GetName()) || secret.GetName() == lodiav1alpha1.ClientCASecret.Name(cp) ||
		p.DiscoveryURL != "" && secret.GetName() == lodiav1alpha1.ServiceAccountKeysSecret.Name(cp))
}

func restartOnlyNames(cp string) []string {
	var names []string
	for _, secrets := range restartOnly {
		for _, s := range secrets {
			names = append(names, s.Name(cp))
		}
	}
	return names
}
