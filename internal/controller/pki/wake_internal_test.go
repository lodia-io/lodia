// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestPKIWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, pkiWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.endpoint.apiServer.host", "status.endpoint.konnectivity.host", "status.endpoint.inCluster.host", "status.endpoint.tunnel.host",
		"status.components.apiServer.clientTrustReductionTime", "status.components.apiServer.memberRestoreDetectionTime",
		"status.memberRestore.detectionTime", "status.restore",
		"status.conditions[APIServerReady].status", "status.conditions[APIServerReady].observedGeneration",
		"status.conditions[AccessReady].status",
	)
}

func TestAKubeconfigRequestWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, requestWatch, "metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec", "status.endpoint.apiServer")
}

func TestAComponentCredentialWakesForWhatItReads(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	credential := &lodiav1alpha1.ComponentCredential{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev.scheduler"}}
	r := &ComponentCredentialReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(credential).
		WithIndex(&lodiav1alpha1.ComponentCredential{}, credentialControlPlaneField, credentialControlPlane).Build()}
	events := r.controlPlaneEvents()
	waketest.Wakes(t, predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer queue.ShutDown()
		events.Update(context.Background(), e, queue)
		return queue.Len() > 0
	}}, "metadata.uid", "metadata.generation", "status.conditions[AccessReady].status[False→True]", "status.conditions[AccessReady].status[Unknown→True]")
}
