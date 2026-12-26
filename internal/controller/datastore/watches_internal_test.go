// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestAnEventWhoseListFailsLeavesALineWithTheControllerAndTheObject(t *testing.T) {
	c := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("injected: the cache did not answer")
		},
	})
	builder, backups := &Part{Client: c}, &BackupReconciler{Client: c}
	object := metav1.ObjectMeta{Namespace: "team-a", Name: "nightly"}
	for _, row := range []struct {
		event func(context.Context) []reconcile.Request
		names []string
	}{
		{func(ctx context.Context) []reconcile.Request {
			return builder.controlPlanesOf(ctx, &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: "shared"}})
		}, []string{"could not list the ControlPlanes of a DatastoreClass", `"controller"="controlplane"`, `"shared"`}},
		{func(ctx context.Context) []reconcile.Request {
			return builder.restoresOf(ctx, &lodiav1alpha1.Backup{ObjectMeta: object})
		}, []string{"could not list the ControlPlanes restored from a Backup", `"controller"="controlplane"`, `"team-a"`, `"nightly"`}},
		{func(ctx context.Context) []reconcile.Request {
			return backups.backupsOf(ctx, &lodiav1alpha1.ControlPlane{ObjectMeta: object})
		}, []string{"could not list the Backups of a ControlPlane", `"controller"="backup"`, `"team-a"`, `"nightly"`}},
	} {
		var lines []string
		ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
		if requests := row.event(ctx); len(requests) != 0 || len(lines) != 1 {
			t.Fatalf("an event whose list fails enqueues %v and writes %q, want nothing and one line", requests, lines)
		}
		for _, name := range append(row.names, "injected: the cache did not answer") {
			if !strings.Contains(lines[0], name) {
				t.Errorf("the line %s lacks %s", lines[0], name)
			}
		}
	}
}

func TestAClassMapsToTheControlPlanesThatNameItOrRunIt(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	tenant := func(namespace, specClass, runs string) *lodiav1alpha1.ControlPlane {
		cp := &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "dev"},
			Spec:       lodiav1alpha1.ControlPlaneSpec{DatastoreClassName: specClass},
		}
		if runs != "" {
			cp.Status.Datastore = lodiav1alpha1.DatastoreStatus{ClassRef: lodiav1alpha1.DatastoreClassStatus{Name: runs, DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: "11111111-0000-0000-0000-000000000001", Generation: 1}}}
		}
		return cp
	}
	r := &Part{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		tenant("names-it-and-runs-it", "shared", "shared"),
		tenant("names-it-with-no-etcd", "shared", ""),
		tenant("names-it-but-runs-another", "shared", "other"),
		tenant("names-another-but-runs-it", "other", "shared"),
		tenant("names-none", "", "other"),
		tenant("names-none-with-no-etcd", "", ""),
		tenant("names-another", "other", "other"),
	).Build()}
	for _, c := range []struct {
		class string
		want  []string
	}{
		{"shared", []string{"names-another-but-runs-it", "names-it-and-runs-it", "names-it-but-runs-another", "names-it-with-no-etcd", "names-none", "names-none-with-no-etcd"}},
		{"unused", []string{"names-none", "names-none-with-no-etcd"}},
	} {
		var got []string
		for _, request := range r.controlPlanesOf(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: c.class}}) {
			got = append(got, request.Namespace)
		}
		slices.Sort(got)
		if !slices.Equal(got, c.want) {
			t.Errorf("an event of DatastoreClass %s enqueues %v, want %v", c.class, got, c.want)
		}
	}
}
