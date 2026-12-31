// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestNothingIsKeptOfTheEncryptionKeysOfATenantThatIsGoneOrBeingDeleted(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	deleted := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "deleted", DeletionTimestamp: &now, Finalizers: []string{"test/held"}}}
	r := &EncryptionReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(deleted).Build(), Clock: clock.RealClock{}, known: map[types.NamespacedName]*fileState{}}
	for _, name := range []string{"deleted", "gone"} {
		key := types.NamespacedName{Namespace: "team-a", Name: name}
		r.known[key] = &fileState{}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if len(r.known) != 0 {
			t.Errorf("of a tenant that is %s the reconciler keeps %v", name, r.known)
		}
	}
}
