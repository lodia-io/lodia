// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap/zapcore"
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

func TestACallThatFindsNoConnectionSaysWhyAndNoLogOfTheClientDoes(t *testing.T) {
	t.Parallel()
	c, err := etcddruid.Connect(t.Context(), "http://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if c.GetLogger().Core().Enabled(zapcore.ErrorLevel) {
		t.Error("etcd's client writes lines of its own, want none")
	}
	for name, call := range map[string]func(context.Context) error{
		"a read": func(ctx context.Context) error { _, err := c.Get(ctx, "/key"); return err },
		"a transaction": func(ctx context.Context) error {
			_, err := c.Txn(ctx).Then(clientv3.OpPut("/key", "")).Commit()
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := call(ctx); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "dial tcp 127.0.0.1:1: connect: connection refused") {
				t.Errorf("a call to an address where nothing listens returned %v, want its deadline and the refused connection", err)
			}
		})
	}
}
