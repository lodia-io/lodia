// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
)

func TestOnlyTheOperatorsAddressOfAnEtcdNamesItsNamespace(t *testing.T) {
	s := runtime.NewScheme()
	if err := druidv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	etcd.Spec.Etcd.ClientUrlTLS = &druidv1alpha1.TLSConfig{}
	store, err := (&etcddruid.Engine{}).Get(t.Context(), fake.NewClientBuilder().WithScheme(s).WithObjects(etcd).Build(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if host, port := etcddruid.Endpoint("dev-etcd"); host != "dev-etcd-client" || port != 2379 {
		t.Errorf("the API server reaches its etcd at %s:%d, want dev-etcd-client:2379", host, port)
	}
	dialed, err := store.Client()
	if err != nil {
		t.Fatal(err)
	}
	if want := "https://dev-etcd-client.team-a.svc:2379"; dialed.Endpoint != want {
		t.Errorf("the operator dials %s, want %s", dialed.Endpoint, want)
	}
}
