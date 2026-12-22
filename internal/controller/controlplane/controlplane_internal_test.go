// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/workloads"
)

func TestTheMemoryOfATenantIsOfOneObjectAndGoesWithIt(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, lodiav1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	empty := fake.NewClientBuilder().WithScheme(scheme).Build()
	r := &Reconciler{Client: empty, Datastore: &datastore.Part{Client: empty, Reader: empty}, Parts: &workloads.Parts{}}
	of := func(uid types.UID) *lodiav1alpha1.ControlPlane {
		return &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: uid}}
	}
	first := r.tenant(of("first"))
	if r.tenant(of("first")) != first {
		t.Error("the next pass over the same object has another memory")
	}
	if r.tenant(of("second")) == first {
		t.Error("another object of the name has the memory of the first")
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(of("second"))}); err != nil {
		t.Fatal(err)
	}
	if len(r.tenants) != 0 {
		t.Errorf("after a pass that finds no object %d tenants are remembered, want none", len(r.tenants))
	}
}
