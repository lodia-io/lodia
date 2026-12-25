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
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/objectwrite"
)

func TestTheMemoryOfATenantIsOfOneObjectAndGoesWithIt(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, lodiav1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	empty := fake.NewClientBuilder().WithScheme(scheme).Build()
	r := &Reconciler{Client: empty, PKI: &pki.Part{Client: empty}, Datastore: &datastore.Part{Client: empty, Reader: empty}, Parts: &workloads.Parts{}}
	of := func(uid types.UID) *lodiav1alpha1.ControlPlane {
		return &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: uid}}
	}
	writes := func() *objectwrite.Pass { return objectwrite.Writer{Memory: &r.written}.Pass(of(""), false) }
	remembersWrites := func() bool {
		_, untold := writes().Refusals(lodiav1alpha1.ConditionAPIServerReady)
		return len(untold) == 0
	}
	first := r.tenant(of("first"))
	writes().Whole(lodiav1alpha1.ConditionAPIServerReady)
	if r.tenant(of("first")) != first || !remembersWrites() {
		t.Error("the next pass over the same object has another memory")
	}
	if r.tenant(of("second")) == first || remembersWrites() {
		t.Error("another object of the name has the memory of the first")
	}
	writes().Whole(lodiav1alpha1.ConditionAPIServerReady)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(of("second"))}); err != nil {
		t.Fatal(err)
	}
	if len(r.tenants) != 0 || remembersWrites() {
		t.Errorf("after a pass that finds no object %d tenants are remembered, and their writes: %t, want nothing", len(r.tenants), remembersWrites())
	}
}

func TestTheBuilderWakesForTheSecretsThatItReadsAndForNoOther(t *testing.T) {
	secret := func(name string, labels map[string]string) *metav1.PartialObjectMetadata {
		return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: name, Labels: labels}}
	}
	dev := map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}
	for _, row := range []struct {
		name   string
		labels map[string]string
		wakes  bool
	}{
		{"dev-cakey-cluster", dev, true},
		{"dev-apiserver-serving", dev, true},
		{"dev-tunnel-serving", dev, true},
		{"dev-etcd-server-7", dev, true},
		{"dev-etcd-backup", dev, true},
		{"dev-ca-bundle", nil, false},
		{"prod-ca-bundle", dev, false},
		{lodiav1alpha1.ComponentCredentialSecretName("flux"), dev, false},
	} {
		object, bare := secret(row.name, row.labels), secret(row.name, nil)
		for what, wakes := range map[string]bool{
			"its creation":           readSecrets.Create(event.CreateEvent{Object: object}),
			"its deletion":           readSecrets.Delete(event.DeleteEvent{Object: object}),
			"a change of it":         readSecrets.Update(event.UpdateEvent{ObjectOld: object, ObjectNew: object}),
			"the label that it gets": readSecrets.Update(event.UpdateEvent{ObjectOld: bare, ObjectNew: object}),
			"the label that it lost": readSecrets.Update(event.UpdateEvent{ObjectOld: object, ObjectNew: bare}),
		} {
			if wakes != row.wakes {
				t.Errorf("%s labelled %v wakes the builder by %s: %t, want %t", row.name, row.labels, what, wakes, row.wakes)
			}
		}
	}
}
