// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"context"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/pki"
)

// readSecrets lets through the Secrets that the parts read, their own writes among them: what one pass stages, the next takes up.
var readSecrets = predicate.Funcs{
	CreateFunc: func(e event.CreateEvent) bool { return isRead(e.Object) },
	// Also one that has gone to another ControlPlane by its label.
	UpdateFunc:  func(e event.UpdateEvent) bool { return isRead(e.ObjectOld) || isRead(e.ObjectNew) },
	DeleteFunc:  func(e event.DeleteEvent) bool { return isRead(e.Object) },
	GenericFunc: func(event.GenericEvent) bool { return false },
}

func isRead(secret client.Object) bool {
	cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	return ok && (pki.Reserved(cp, secret.GetName()) || secret.GetName() == lodiav1alpha1.EtcdBackupSecret.Name(cp))
}

func labelled(_ context.Context, secret client.Object) []reconcile.Request {
	cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: secret.GetNamespace(), Name: cp}}}
}

func rotated(_ context.Context, rotation client.Object) []reconcile.Request {
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: rotation.GetNamespace(), Name: rotation.(*lodiav1alpha1.CredentialRotation).Spec.ControlPlaneRef.Name}}}
}
