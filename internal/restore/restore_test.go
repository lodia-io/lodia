// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package restore_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/restore"
)

const (
	sourceUID   types.UID = "5e1f7c3a-0000-4000-8000-000000000001"
	restoredUID types.UID = "5e1f7c3a-0000-4000-8000-000000000002"
	againUID    types.UID = "5e1f7c3a-0000-4000-8000-000000000003"
)

func controlPlane(name string, uid types.UID, source *lodiav1alpha1.UIDReference) *lodiav1alpha1.ControlPlane {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a", UID: uid}}
	if source != nil {
		cp.Status.Restore = lodiav1alpha1.RestoreStatus{
			BackupRef:      lodiav1alpha1.UIDReference{Name: "a-1", UID: "5e1f7c3a-0000-4000-8000-000000000009"},
			SourceRef:      *source,
			CompletionTime: metav1.Date(2026, 11, 2, 18, 0, 0, 0, time.UTC),
		}
	}
	return cp
}

func reader(t *testing.T, objects ...client.Object) client.Reader {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func TestTheSourceIsFoundByItsUID(t *testing.T) {
	source := &lodiav1alpha1.UIDReference{Name: "a", UID: sourceUID}
	for _, c := range []struct {
		name    string
		cp      *lodiav1alpha1.ControlPlane
		objects []client.Object
		want    types.UID
	}{
		{
			name:    "the source under another name's restore",
			cp:      controlPlane("b", restoredUID, source),
			objects: []client.Object{controlPlane("a", sourceUID, nil), controlPlane("b", restoredUID, source)},
			want:    sourceUID,
		},
		{
			name:    "a restore under its source's name",
			cp:      controlPlane("a", againUID, source),
			objects: []client.Object{controlPlane("a", againUID, source)},
		},
		{
			name:    "a successor of the source's name beside another restore",
			cp:      controlPlane("b", restoredUID, source),
			objects: []client.Object{controlPlane("a", againUID, source), controlPlane("b", restoredUID, source)},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := restore.Source(t.Context(), reader(t, c.objects...), c.cp)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case c.want == "" && got != nil:
				t.Fatalf("source %s/%s (UID %s), want none", got.Namespace, got.Name, got.UID)
			case c.want != "" && (got == nil || got.UID != c.want):
				t.Fatalf("source %+v, want UID %s", got, c.want)
			}
		})
	}
}

type unreadable struct {
	client.Reader
	err error
}

func (u unreadable) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return u.err
}

func TestUnreleasedNamesEachWaitOfARestore(t *testing.T) {
	source := &lodiav1alpha1.UIDReference{Name: "a", UID: sourceUID}
	restoring := func(release lodiav1alpha1.RestoreRelease, completed bool) *lodiav1alpha1.ControlPlane {
		ref := source
		if !completed {
			ref = nil
		}
		cp := controlPlane("b", restoredUID, ref)
		cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "a-1"}, Release: release}
		return cp
	}
	exists := "ControlPlane a (UID " + string(sourceUID) + "), the Backup's source, exists"
	for _, c := range []struct {
		name    string
		cp      *lodiav1alpha1.ControlPlane
		objects []client.Object
		want    []string
	}{
		{"no restore", controlPlane("b", restoredUID, nil), []client.Object{controlPlane("a", sourceUID, nil)}, nil},
		{"pending and not complete", restoring(lodiav1alpha1.RestorePending, false), []client.Object{controlPlane("a", sourceUID, nil)},
			[]string{"spec.restoreFrom.release is Pending", "the restore is not complete"}},
		{"released and not complete", restoring(lodiav1alpha1.RestoreReleased, false), nil, []string{"the restore is not complete"}},
		{"pending beside its source", restoring(lodiav1alpha1.RestorePending, true), []client.Object{controlPlane("a", sourceUID, nil)},
			[]string{"spec.restoreFrom.release is Pending", exists}},
		{"released beside its source", restoring(lodiav1alpha1.RestoreReleased, true), []client.Object{controlPlane("a", sourceUID, nil)}, []string{exists}},
		{"released with its source gone", restoring(lodiav1alpha1.RestoreReleased, true), []client.Object{controlPlane("a", againUID, nil)}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := restore.Unreleased(t.Context(), reader(t, c.objects...), c.cp)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("Unreleased says %q, want %q", got, c.want)
			}
		})
	}
	failed := errors.New("the list failed")
	if got, err := restore.Unreleased(t.Context(), unreadable{err: failed}, restoring(lodiav1alpha1.RestoreReleased, true)); !errors.Is(err, failed) {
		t.Errorf("Unreleased says %q and %v of a restore whose source cannot be looked for, want the list's error", got, err)
	}
}

func TestABackupThatRestoresNothingIsToldWithOneOrder(t *testing.T) {
	for _, c := range []struct{ reason, message, want string }{
		{lodiav1alpha1.ReasonFailed, "the copy failed: denied" + restore.Another, "Backup a-1 is Failed: the copy failed: denied; create the ControlPlane again from another Backup"},
		{lodiav1alpha1.ReasonFailed, "there is no key in Secret a-keys" + restore.Another + " once it is back", "Backup a-1 is Failed: there is no key in Secret a-keys; create the ControlPlane again from another Backup"},
		{lodiav1alpha1.ReasonNoBackupStore, "Etcd a-etcd of ControlPlane a has no backup store", "Backup a-1 is NoBackupStore: Etcd a-etcd of ControlPlane a has no backup store; create the ControlPlane again from another Backup"},
		{lodiav1alpha1.ReasonObjectsControlledElsewhere, "Secret a-1.encryption-config is not this Backup's (it has no controller): delete it if nobody needs it", "Backup a-1 is ObjectsControlledElsewhere: Secret a-1.encryption-config is not this Backup's (it has no controller): delete it if nobody needs it"},
	} {
		t.Run(c.message, func(t *testing.T) {
			backup := &lodiav1alpha1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "a-1"}}
			if got := restore.Unusable(backup, &metav1.Condition{Reason: c.reason, Message: c.message}); got != c.want {
				t.Errorf("the Backup is told as %q, want %q", got, c.want)
			}
		})
	}
}
