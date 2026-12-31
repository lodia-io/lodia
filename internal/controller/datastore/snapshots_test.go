// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func editStore(t *testing.T, ns, cp, patch string) {
	t.Helper()
	if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(patch)), client.FieldOwner("kubectl-edit")); err != nil {
		t.Fatal(err)
	}
}

func TestARestoreRecordsWhereItCopiesBeforeItCreatesTheTask(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{before: func(r *restore) { leave(r.ns) }})
	created := false
	recording := interceptor.NewClient(k8s, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if task, ok := obj.(*druidv1alpha1.EtcdCopyBackupsTask); ok {
				target := task.Spec.TargetStore
				want := lodiav1alpha1.SnapshotLocation{Provider: "S3", Endpoint: ptr.Deref(target.EndpointOverride, ""), Bucket: ptr.Deref(target.Container, ""), Prefix: target.Prefix, DatastoreClassName: r.ns}
				if recorded := getControlPlane(t, r.ns, restoredCP).Status.Snapshots; recorded != want {
					t.Errorf("the copy task is created while status.snapshots is %+v, want its target %+v", recorded, want)
				}
				created = true
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	reconciler := operatorAt(recording, revision)
	for range 5 {
		if created {
			break
		}
		mustPass(t, reconciler, r.ns, restoredCP)
	}
	if !created {
		t.Fatal("five passes created no copy task")
	}
}
