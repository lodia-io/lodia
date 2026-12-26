// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/testenv"
)

type sealedCopy struct {
	ns, credentials, name string
	backup                *lodiav1alpha1.Backup
}

func newSealedCopy(t *testing.T, edit func(*lodiav1alpha1.Backup)) *sealedCopy {
	t.Helper()
	s := &sealedCopy{ns: namespace(t), credentials: namespace(t), name: "sealed"}
	create(t, credentials(s.credentials))
	createClass(t, fullClass(s.ns, s.credentials))
	s.backup = sealedBackup(t, s.ns, s.name, restoredSource, func(b *lodiav1alpha1.Backup) {
		b.Finalizers = []string{lodiav1alpha1.RestoreSourceFinalizer}
		if edit != nil {
			edit(b)
		}
	})
	heldKeys(t, s.backup)
	return s
}

func backupReconciler(c client.Client) *datastore.BackupReconciler {
	return &datastore.BackupReconciler{Druid: newDruid(), Client: c, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
}

func (s *sealedCopy) pass(t *testing.T, r *datastore.BackupReconciler) ctrl.Result {
	t.Helper()
	result, err := reconcileBackup(r, s.ns, s.name)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (s *sealedCopy) get(t *testing.T) *lodiav1alpha1.Backup {
	t.Helper()
	return getBackup(t, s.ns, s.name)
}

func (s *sealedCopy) delete(t *testing.T) {
	t.Helper()
	if err := k8s.Delete(t.Context(), s.get(t)); err != nil {
		t.Fatal(err)
	}
}

func (s *sealedCopy) annotate(t *testing.T, key, value string) {
	t.Helper()
	patch := `{"metadata":{"annotations":{"` + key + `":null}}}`
	if value != "" {
		patch = `{"metadata":{"annotations":{"` + key + `":"` + value + `"}}}`
	}
	if err := k8s.Patch(t.Context(), s.get(t), client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
		t.Fatal(err)
	}
}

func (s *sealedCopy) copyDeleted(t *testing.T) *metav1.Condition {
	t.Helper()
	return meta.FindStatusCondition(s.get(t).Status.Conditions, lodiav1alpha1.ConditionCopyDeleted)
}

func (s *sealedCopy) holds(t *testing.T, reason, message string) {
	t.Helper()
	c := s.copyDeleted(t)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason || !strings.Contains(c.Message, message) {
		t.Fatalf("CopyDeleted is %+v, want False, %s, saying %q", c, reason, message)
	}
	if ready := meta.FindStatusCondition(s.get(t).Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Reason != lodiav1alpha1.ReasonCompleted {
		t.Fatalf("Ready is %+v beside CopyDeleted, want the Completed it held", ready)
	}
}

func (s *sealedCopy) registered(t *testing.T) []string {
	t.Helper()
	value := s.get(t).Annotations[lodiav1alpha1.RestoresAnnotation]
	if value == "" {
		return nil
	}
	return strings.Split(value, ",")
}

func (s *sealedCopy) restoring(t *testing.T, name string, edit func(*lodiav1alpha1.ControlPlane)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := controlPlane(s.ns, name, "no-such-class")
	cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: s.name}}
	if edit != nil {
		edit(cp)
	}
	create(t, cp)
	return getControlPlane(t, s.ns, name)
}

func (s *sealedCopy) storeCalls(t *testing.T) int {
	t.Helper()
	calls := managerStore.callsTo(s.backup.Status.Snapshots.Prefix)
	for _, call := range calls {
		if call.location != s.backup.Status.Snapshots.SnapshotLocation || string(call.credentials["accessKeyID"]) != "spike-access" || string(call.credentials["region"]) != "eu-central-1" {
			t.Errorf("the store was called at %+v with accessKeyID %q and region %q, want the Backup's location with the class's keys", call.location, call.credentials["accessKeyID"], call.credentials["region"])
		}
	}
	return len(calls)
}

func (s *sealedCopy) noStoreCall(t *testing.T) {
	t.Helper()
	if n := s.storeCalls(t); n > 0 {
		t.Fatalf("the store was called %d times for %s", n, s.backup.Status.Snapshots.Prefix)
	}
}

func (s *sealedCopy) gone(t *testing.T) bool {
	t.Helper()
	err := k8s.Get(t.Context(), client.ObjectKey{Namespace: s.ns, Name: s.name}, &lodiav1alpha1.Backup{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err != nil
}

func (s *sealedCopy) passUntilGone(t *testing.T, r *datastore.BackupReconciler) {
	t.Helper()
	for range 10 {
		if s.gone(t) {
			return
		}
		s.pass(t, r)
	}
	t.Fatalf("ten passes did not let Backup %s go: finalizers %v, CopyDeleted %+v", s.name, s.get(t).Finalizers, s.copyDeleted(t))
}

func uidsOf(cps ...*lodiav1alpha1.ControlPlane) []string {
	var uids []string
	for _, cp := range cps {
		uids = append(uids, string(cp.UID))
	}
	slices.Sort(uids)
	return uids
}

func TestADeletedBackupRegistersItsRestoresBeforeItsMark(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	r := backupReconciler(cached)
	paused := s.restoring(t, "paused", func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) })
	waiting := s.restoring(t, "waiting", nil)
	incompatible := s.restoring(t, "incompatible", func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Version = "v1.37.6" })
	restored := s.restoring(t, "restored", nil)
	completeRestore(t, restored, s.backup)
	ownKeys(t, restored)
	earlier := s.restoring(t, "earlier", nil)
	predecessor := s.backup.DeepCopy()
	predecessor.UID = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
	completeRestore(t, earlier, predecessor)
	deleting := s.restoring(t, "deleting", func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = []string{"test.lodia.io/hold"} })
	if err := k8s.Delete(t.Context(), deleting); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		err := k8s.Patch(context.Background(), deleting, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
		if client.IgnoreNotFound(err) != nil {
			t.Error(err)
		}
	})
	s.delete(t)

	s.pass(t, r)
	if got, want := s.registered(t), uidsOf(paused, waiting, incompatible); !slices.Equal(got, want) {
		t.Fatalf("the first pass registered %v, want the paused, the waiting and the incompatible ControlPlanes' %v", got, want)
	}
	if c := s.copyDeleted(t); c != nil {
		t.Fatalf("the pass that registered also wrote the mark %+v", c)
	}
	s.pass(t, r)
	s.holds(t, lodiav1alpha1.ReasonDeleting, "is going: no restore may start from it any more")
	s.noStoreCall(t)
	s.pass(t, r)
	s.holds(t, lodiav1alpha1.ReasonDeleting, "has an encryption configuration of its own and a completed restore")
	s.noStoreCall(t)

	for _, cp := range []*lodiav1alpha1.ControlPlane{paused, waiting} {
		ownKeys(t, cp)
		completeRestore(t, cp, s.backup)
	}
	s.pass(t, r)
	if got, want := s.registered(t), uidsOf(incompatible); !slices.Equal(got, want) {
		t.Fatalf("the registrations are %v once two restores completed, want the incompatible ControlPlane's %v", got, want)
	}
	s.holds(t, lodiav1alpha1.ReasonDeleting, "ControlPlane incompatible")
	s.noStoreCall(t)
	if err := k8s.Delete(t.Context(), incompatible); err != nil {
		t.Fatal(err)
	}
	s.passUntilGone(t, r)
	if n := s.storeCalls(t); n != 1 {
		t.Errorf("the store was called %d times, want once", n)
	}
}

func TestAControlPlaneTheMarkRefusedHoldsNothing(t *testing.T) {
	t.Parallel()
	for _, kept := range []bool{false, true} {
		t.Run(map[bool]string{false: "the copy goes", true: "the copy is kept after the mark"}[kept], func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			r := backupReconciler(cached)
			completed := s.restoring(t, "completed", nil)
			completeRestore(t, completed, s.backup)
			s.delete(t)
			s.pass(t, r)
			s.holds(t, lodiav1alpha1.ReasonDeleting, "is going: no restore may start from it any more")
			late := s.restoring(t, "late", nil)
			if kept {
				s.annotate(t, lodiav1alpha1.KeepSnapshotsAnnotation, "true")
			}
			s.pass(t, r)
			if kept {
				s.holds(t, lodiav1alpha1.ReasonKept, "the copy at "+where(s.backup.Status.Snapshots.SnapshotLocation)+" stays")
				readyNames(t, s.get(t), "completed")
			} else {
				s.holds(t, lodiav1alpha1.ReasonDeleting, "ControlPlane completed")
			}
			if got := s.registered(t); len(got) != 0 {
				t.Errorf("ControlPlane %s, made after the mark, is registered: %v", late.Name, got)
			}
			ownKeys(t, completed)
			s.passUntilGone(t, r)
			if n := s.storeCalls(t); kept != (n == 0) {
				t.Errorf("the store was called %d times with the copy kept %t", n, kept)
			}
		})
	}
}

func TestTheAnnotationRemovedFromAKeptCopyLetsItGo(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	r := backupReconciler(cached)
	holder := s.restoring(t, "holder", nil)
	s.delete(t)
	s.pass(t, r)
	s.pass(t, r)
	s.annotate(t, lodiav1alpha1.KeepSnapshotsAnnotation, "true")
	s.pass(t, r)
	s.holds(t, lodiav1alpha1.ReasonKept, "stays, since "+lodiav1alpha1.KeepSnapshotsAnnotation)
	readyNames(t, s.get(t), "holder")
	s.annotate(t, lodiav1alpha1.KeepSnapshotsAnnotation, "")
	s.pass(t, r)
	s.holds(t, lodiav1alpha1.ReasonDeleting, "ControlPlane holder")
	ownKeys(t, holder)
	completeRestore(t, holder, s.backup)
	s.passUntilGone(t, r)
	if n := s.storeCalls(t); n != 1 {
		t.Errorf("the store was called %d times, want once", n)
	}
}

func TestACopyIsKeptWithoutACall(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		edit func(*lodiav1alpha1.Backup)
	}{
		{"of a Backup that records no class", func(b *lodiav1alpha1.Backup) { b.Status.Snapshots.DatastoreClassName = "" }},
		{"of a Backup that never started", func(b *lodiav1alpha1.Backup) {
			b.Annotations, b.Status.StartTime, b.Status.CompletionTime = nil, nil, nil
			readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "no store")(b)
		}},
		{"recorded on GCS", func(b *lodiav1alpha1.Backup) { b.Status.Snapshots.Provider = "GCS" }},
		{"of another Backup", func(b *lodiav1alpha1.Backup) {
			b.Status.Snapshots.Prefix = strings.TrimSuffix(b.Status.Snapshots.Prefix, string(b.UID)) + "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
		}},
		{"of a ControlPlane", func(b *lodiav1alpha1.Backup) {
			b.Status.Snapshots.Prefix = strings.Replace(b.Status.Snapshots.Prefix, "/backups/", "/controlplanes/", 1)
		}},
		{"of another namespace", func(b *lodiav1alpha1.Backup) {
			b.Status.Snapshots.Prefix = "prod/0c4f5d6e-1a2b-4c3d-8e9f-0a1b2c3d4e5f/backups/" + string(b.UID)
		}},
		{"of a segment that only ends in the namespace's UID", func(b *lodiav1alpha1.Backup) {
			b.Status.Snapshots.Prefix = strings.Replace(b.Status.Snapshots.Prefix, "prod/", "prod/x", 1)
		}},
		{"with a leading slash", func(b *lodiav1alpha1.Backup) { b.Status.Snapshots.Prefix = "/" + b.Status.Snapshots.Prefix }},
		{"under the annotation", func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] = "true"
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, c.edit)
			r := backupReconciler(cached)
			s.delete(t)
			s.passUntilGone(t, r)
			s.noStoreCall(t)
		})
	}
}

func TestEachHoldOfACopySaysWhyAndIsRetriedEveryMinute(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, reason, message string
		hold                  func(t *testing.T, s *sealedCopy)
		release               func(t *testing.T, s *sealedCopy)
	}{
		{"a store that refuses", lodiav1alpha1.ReasonRefused, "the store refuses to delete the copy at", func(t *testing.T, s *sealedCopy) {
			managerStore.answer(s.backup.Status.Snapshots.Prefix, storeAnswer{err: &objectstore.Refused{Code: "AccessDenied", Message: "the fake store answers AccessDenied"}})
		}, func(t *testing.T, s *sealedCopy) { managerStore.answer(s.backup.Status.Snapshots.Prefix) }},
		{"a class that is gone", lodiav1alpha1.ReasonDatastoreClassNotFound, "is gone", func(t *testing.T, s *sealedCopy) {
			if err := k8s.Delete(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: s.ns}}); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, s *sealedCopy) { createClass(t, fullClass(s.ns, s.credentials)) }},
		{"a Secret that is gone", lodiav1alpha1.ReasonSecretNotFound, "is missing", func(t *testing.T, s *sealedCopy) {
			if err := k8s.Delete(t.Context(), credentials(s.credentials)); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, s *sealedCopy) { create(t, credentials(s.credentials)) }},
		{"a class moved to another bucket", lodiav1alpha1.ReasonStoreMoved, `: keep the copy with lodia.io/keep-snapshots: "true" and delete it yourself`, func(t *testing.T, s *sealedCopy) {
			editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Bucket = "lodia-backups-moved" })
		}, func(t *testing.T, s *sealedCopy) {
			editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Bucket = "lodia-backups" })
		}},
		{"a Secret that cannot be read", lodiav1alpha1.ReasonRefused, `, cannot be used: the key credentials.json cannot be read as a JSON object; mend it, or keep the copy with lodia.io/keep-snapshots: "true"`, func(t *testing.T, s *sealedCopy) {
			broken := credentials(s.credentials)
			broken.Data["credentials.json"] = []byte(`{"secretAccessKey":"spike\`)
			if err := k8s.Update(t.Context(), broken); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, s *sealedCopy) {
			if err := k8s.Update(t.Context(), credentials(s.credentials)); err != nil {
				t.Fatal(err)
			}
		}},
		{"a class moved to another bucket whose Secret cannot be read", lodiav1alpha1.ReasonStoreMoved, " and delete it yourself", func(t *testing.T, s *sealedCopy) {
			editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Bucket = "lodia-backups-moved" })
			broken := credentials(s.credentials)
			broken.Data["credentials.json"] = []byte("{")
			if err := k8s.Update(t.Context(), broken); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, s *sealedCopy) {
			editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Bucket = "lodia-backups" })
			if err := k8s.Update(t.Context(), credentials(s.credentials)); err != nil {
				t.Fatal(err)
			}
		}},
		{"a Secret that names another region", lodiav1alpha1.ReasonStoreMoved, `has its Secret's region "us-west-2", the copy "eu-central-1", and the copy is at `, func(t *testing.T, s *sealedCopy) {
			editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Region = "us-west-2" })
		}, func(t *testing.T, s *sealedCopy) {
			editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Region = "eu-central-1" })
		}},
		{"a pod of its copy task", lodiav1alpha1.ReasonDeleting, "still may", func(t *testing.T, s *sealedCopy) {
			if _, err := druidtest.CopyPod(t.Context(), k8s, s.ns, "backup-"+string(s.backup.UID)); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, s *sealedCopy) {
			pods := &corev1.PodList{}
			if err := k8s.List(t.Context(), pods, client.InNamespace(s.ns)); err != nil {
				t.Fatal(err)
			}
			for i := range pods.Items {
				pods.Items[i].Status.Phase = corev1.PodSucceeded
				if err := k8s.Status().Update(t.Context(), &pods.Items[i]); err != nil {
					t.Fatal(err)
				}
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			r := backupReconciler(cached)
			s.delete(t)
			s.pass(t, r)
			c.hold(t, s)
			if result := s.pass(t, r); result.RequeueAfter != time.Minute {
				t.Errorf("a held pass requeues after %s, want a minute", result.RequeueAfter)
			}
			s.holds(t, c.reason, c.message)
			if !controllerutil.ContainsFinalizer(s.get(t), lodiav1alpha1.RestoreSourceFinalizer) {
				t.Fatal("a held copy let its Backup go")
			}
			c.release(t, s)
			s.passUntilGone(t, r)
			if n := s.storeCalls(t); n == 0 {
				t.Error("the store was never called once the hold ended")
			}
		})
	}
}

func TestAStoresRefusalIsQuotedOnOneLineAndASecondPassSendsNothing(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	r := backupReconciler(cached)
	s.delete(t)
	s.pass(t, r)
	managerStore.answer(s.backup.Status.Snapshots.Prefix, storeAnswer{err: &objectstore.Refused{Code: "AccessDenied", Message: "denied by\u0085the bucket's policy"}})
	s.pass(t, r)
	s.holds(t, lodiav1alpha1.ReasonRefused, ": AccessDenied: denied by the bucket's policy; ")
	writes := 0
	counting := backupReconciler(interceptor.NewClient(k8s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			writes++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}))
	s.pass(t, counting)
	if writes > 0 {
		t.Errorf("a second pass over the same refusal sent %d status writes, want none", writes)
	}
	managerStore.answer(s.backup.Status.Snapshots.Prefix)
	s.passUntilGone(t, r)
}

func TestACallThatDoesNotEmptyTheCopyHoldsIt(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		answer  storeAnswer
		message string
		requeue time.Duration
		failed  bool
	}{
		{"objects left", storeAnswer{progress: objectstore.Progress{Deleted: 3}}, "deleting the copy at", time.Second, false},
		{"every call slot taken", storeAnswer{err: objectstore.ErrBusy}, "once a call to a store is free", 10 * time.Second, false},
		{"a failed call", storeAnswer{err: errors.New(`Get "https://s3.example/backups?X-Amz-Signature=0123": connection reset`)}, `failed and is retried: Get "https://s3.example/backups": connection reset`, 0, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			r := backupReconciler(cached)
			managerStore.answer(s.backup.Status.Snapshots.Prefix, c.answer, storeAnswer{progress: objectstore.Progress{Empty: true}})
			s.delete(t)
			s.pass(t, r)
			s.noStoreCall(t)
			result, err := reconcileBackup(r, s.ns, s.name)
			if (err != nil) != c.failed {
				t.Fatalf("the pass returned %v, want an error %t", err, c.failed)
			}
			if result.RequeueAfter != c.requeue {
				t.Errorf("the pass requeues after %s, want %s", result.RequeueAfter, c.requeue)
			}
			s.holds(t, lodiav1alpha1.ReasonDeleting, c.message)
			if !controllerutil.ContainsFinalizer(s.get(t), lodiav1alpha1.RestoreSourceFinalizer) {
				t.Fatal("a copy the store did not find empty let its Backup go")
			}
			s.passUntilGone(t, r)
			if n := s.storeCalls(t); n != 2 {
				t.Errorf("the store was called %d times, want twice", n)
			}
		})
	}
}

func TestAStepOfADeletionThatFailsIsQuotedUntilItIsTaken(t *testing.T) {
	t.Parallel()
	denied := apierrors.NewConflict(lodiav1alpha1.GroupVersion.WithResource("backups").GroupResource(), "sealed", nil)
	denied.ErrStatus.Message = `admission webhook "probe.lodia.io" denied the request: injected`
	for _, c := range []struct {
		name, kind, condition, reason, step string
		given                               func(t *testing.T, s *sealedCopy)
	}{
		{"its rehearsal's Job goes", "Job", lodiav1alpha1.ConditionReady, lodiav1alpha1.ReasonCompleted, "delete Job <task>", func(t *testing.T, s *sealedCopy) {
			create(t, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: task(s.backup.UID), Namespace: s.ns, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(s.backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))}},
				Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "check", Image: operatorImage}},
				}}},
			})
		}},
		{"it is marked as sealed", "Backup", lodiav1alpha1.ConditionReady, lodiav1alpha1.ReasonCompleted, "mark Backup sealed as sealed", func(t *testing.T, s *sealedCopy) {
			s.annotate(t, lodiav1alpha1.SealedUIDAnnotation, "")
		}},
		{"a restore is registered", "Backup", lodiav1alpha1.ConditionReady, lodiav1alpha1.ReasonCompleted, "register the restores on Backup sealed", func(t *testing.T, s *sealedCopy) {
			s.restoring(t, "waiting", nil)
		}},
		{"its copy task goes", "EtcdCopyBackupsTask", lodiav1alpha1.ConditionCopyDeleted, lodiav1alpha1.ReasonDeleting, "delete EtcdCopyBackupsTask <task>", func(t *testing.T, s *sealedCopy) {
			create(t, &druidv1alpha1.EtcdCopyBackupsTask{
				ObjectMeta: metav1.ObjectMeta{Name: task(s.backup.UID), Namespace: s.ns},
				Spec:       druidv1alpha1.EtcdCopyBackupsTaskSpec{SourceStore: druidv1alpha1.StoreSpec{Prefix: "source"}, TargetStore: druidv1alpha1.StoreSpec{Prefix: s.backup.Status.Snapshots.Prefix}},
			})
		}},
		{"its keys are let go", "Secret", lodiav1alpha1.ConditionCopyDeleted, lodiav1alpha1.ReasonDeleted, "write the finalizers of Secret sealed.encryption-config", func(*testing.T, *sealedCopy) {}},
		{"it is let go", "Backup", lodiav1alpha1.ConditionCopyDeleted, lodiav1alpha1.ReasonDeleted, "write the finalizers of Backup sealed", func(*testing.T, *sealedCopy) {}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			c.given(t, s)
			s.delete(t)
			kept := func(obj client.Object) bool {
				gvk, err := k8s.GroupVersionKindFor(obj)
				return err != nil || gvk.Kind == c.kind
			}
			refusing := backupReconciler(interceptor.NewClient(k8s, interceptor.Funcs{
				Patch: func(ctx context.Context, w client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if kept(obj) {
						return denied
					}
					return w.Patch(ctx, obj, patch, opts...)
				},
				Delete: func(ctx context.Context, w client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if kept(obj) {
						return denied
					}
					return w.Delete(ctx, obj, opts...)
				},
			}))
			var err error
			for range 5 {
				if _, err = reconcileBackup(refusing, s.ns, s.name); err != nil {
					break
				}
			}
			if !errors.Is(err, denied) {
				t.Fatalf("the passes returned %v, want the denial", err)
			}
			want := "the next step failed and is tried again: " + strings.ReplaceAll(c.step, "<task>", task(s.backup.UID)) + ": " + denied.Error()
			if told := meta.FindStatusCondition(s.get(t).Status.Conditions, c.condition); told == nil || told.Reason != c.reason || told.Message != want {
				t.Fatalf("%s is %+v, want %s, saying %q", c.condition, told, c.reason, want)
			}
			live := backupReconciler(k8s)
			for range 5 {
				s.pass(t, live)
				if s.gone(t) {
					return
				}
				if s.copyDeleted(t) != nil {
					break
				}
			}
			for _, each := range s.get(t).Status.Conditions {
				if strings.Contains(each.Message, "failed") {
					t.Errorf("%s still says %q once the step is taken", each.Type, each.Message)
				}
			}
		})
	}
}

func TestTheMessageOfTheCopysDeletionChangesOnlyWithItsStepOrCause(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name          string
		first, second storeAnswer
		says          string
	}{
		{"a call that deleted more", storeAnswer{progress: objectstore.Progress{Deleted: 1000}}, storeAnswer{progress: objectstore.Progress{Deleted: 7}}, ""},
		{"an API error of another request", storeAnswer{err: apiFailure{"InternalError", "we encountered an internal error", "request-1", "host-1"}}, storeAnswer{err: apiFailure{"InternalError", "we encountered an internal error", "request-2", "host-2"}},
			" failed and is retried: InternalError: we encountered an internal error"},
		{"an HTTP response error of another request", storeAnswer{err: responseFailure{http.StatusBadGateway, "request-1", "host-1"}}, storeAnswer{err: responseFailure{http.StatusBadGateway, "request-2", "host-2"}},
			" failed and is retried: HTTP status 502"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			managerStore.answer(s.backup.Status.Snapshots.Prefix, c.first, c.second, storeAnswer{progress: objectstore.Progress{Empty: true}})
			s.delete(t)
			failing := c.first.err != nil
			pass := func(r *datastore.BackupReconciler) {
				t.Helper()
				if _, err := reconcileBackup(r, s.ns, s.name); (err != nil) != failing {
					t.Fatalf("a pass that called the store returned %v, want an error %t", err, failing)
				}
			}
			s.pass(t, backupReconciler(cached))
			s.noStoreCall(t)
			pass(backupReconciler(cached))
			want := "deleting the copy at " + where(s.backup.Status.Snapshots.SnapshotLocation) + c.says
			if message := s.copyDeleted(t).Message; message != want {
				t.Fatalf("CopyDeleted says %q, want %q", message, want)
			}
			writes := 0
			pass(backupReconciler(interceptor.NewClient(k8s, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					writes++
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			})))
			if n := s.storeCalls(t); n != 2 {
				t.Fatalf("the store was called %d times, want twice", n)
			}
			if message := s.copyDeleted(t).Message; message != want || writes > 0 {
				t.Errorf("a second call sent %d status writes and left %q, want none and %q", writes, message, want)
			}
		})
	}
}

func TestEachCallOverACopySaysHowManyObjectsWentInALineOrInItsErrorWithTheIDsOfItsRequest(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		answer storeAnswer
		logged []string
		failed bool
	}{
		{"a call that left objects", storeAnswer{progress: objectstore.Progress{Deleted: 1000}}, []string{`"msg"="deleting the copy"`, `"deleted"=1000`}, false},
		{"a call that emptied the prefix", storeAnswer{progress: objectstore.Progress{Empty: true, Deleted: 3}}, []string{`"msg"="deleted the copy"`, `"deleted"=3`}, false},
		{"a failed call", storeAnswer{progress: objectstore.Progress{Deleted: 4}, err: apiFailure{"InternalError", "we encountered an internal error", "request-41", "host-41"}},
			nil, true},
		{"a refused call", storeAnswer{progress: objectstore.Progress{Deleted: 5}, err: &objectstore.Refused{Code: "AccessDenied", Message: "the fake store answers AccessDenied", Err: apiFailure{"AccessDenied", "the fake store answers AccessDenied", "request-51", "host-51"}}},
			[]string{`"msg"="the store refuses to delete the copy"`, `"deleted"=5`, "RequestID: request-51"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			managerStore.answer(s.backup.Status.Snapshots.Prefix, c.answer)
			s.delete(t)
			r := backupReconciler(cached)
			var lines logLines
			var err error
			for range 5 {
				lines = logLines{}
				_, err = r.Reconcile(lines.into(t.Context()), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: s.ns, Name: s.name}})
				if s.storeCalls(t) > 0 {
					break
				}
			}
			if s.storeCalls(t) == 0 {
				t.Fatal("the store was never called")
			}
			for _, want := range c.logged {
				if !strings.Contains(lines.text(), want) {
					t.Errorf("the pass logged %q, want %s", lines.text(), want)
				}
			}
			if !c.failed {
				return
			}
			if err == nil || !strings.Contains(err.Error(), "after 4 objects") || !strings.Contains(err.Error(), "RequestID: request-41") {
				t.Errorf("a failed call returned %v, want an error with its count and the IDs of its request", err)
			}
			if strings.Contains(lines.text(), "request-41") {
				t.Errorf("the pass that returned the error logged it too: %q", lines.text())
			}
		})
	}
}

func TestALineOverACopyComesOnceAndNotAtEachPass(t *testing.T) {
	t.Parallel()
	const times = 5
	for _, row := range []struct {
		name, line string
		before     func(*testing.T, *sealedCopy)
	}{
		{"a store that refuses", "the store refuses to delete the copy", func(_ *testing.T, s *sealedCopy) {
			managerStore.answer(s.backup.Status.Snapshots.Prefix, refusedCalls(times)...)
		}},
		{"a copy that stays while a restore holds its Backup", "keeping the copy", func(t *testing.T, s *sealedCopy) {
			s.annotate(t, lodiav1alpha1.KeepSnapshotsAnnotation, "true")
			s.restoring(t, "holder", nil)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			s := newSealedCopy(t, nil)
			row.before(t, s)
			s.delete(t)
			r := backupReconciler(cached)
			now := clocktesting.NewFakePassiveClock(time.Now())
			r.Clock = now
			var lines logLines
			for range times {
				if _, err := r.Reconcile(lines.into(t.Context()), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: s.ns, Name: s.name}}); err != nil {
					t.Fatal(err)
				}
				now.SetTime(now.Now().Add(time.Minute))
			}
			if s.gone(t) {
				t.Fatal("the Backup went, want it held")
			}
			if n := strings.Count(lines.text(), `"msg"="`+row.line+`"`); n != 1 {
				t.Errorf("%d passes wrote %q %d times, want once:\n%s", times, row.line, n, lines.text())
			}
		})
	}
}

func TestTheCopyTaskGoesBeforeTheCopy(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	r := backupReconciler(cached)
	task := &druidv1alpha1.EtcdCopyBackupsTask{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-" + string(s.backup.UID), Namespace: s.ns, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(s.backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))}},
		Spec:       druidv1alpha1.EtcdCopyBackupsTaskSpec{SourceStore: druidv1alpha1.StoreSpec{Prefix: "source"}, TargetStore: druidv1alpha1.StoreSpec{Prefix: s.backup.Status.Snapshots.Prefix}},
	}
	create(t, task)
	if err := druidtest.HoldCopy(t.Context(), k8s, s.ns, task.Name); err != nil {
		t.Fatal(err)
	}
	unseen := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*druidv1alpha1.EtcdCopyBackupsTask); ok {
				return apierrors.NewNotFound(druidv1alpha1.Resource("etcdcopybackupstasks"), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r.Client = unseen
	s.delete(t)
	s.pass(t, r)
	s.pass(t, r)
	s.holds(t, lodiav1alpha1.ReasonDeleting, "EtcdCopyBackupsTask "+task.Name)
	got := &druidv1alpha1.EtcdCopyBackupsTask{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(task), got); err != nil || got.DeletionTimestamp.IsZero() {
		t.Fatalf("the copy task %s is not being deleted: %v", task.Name, err)
	}
	s.noStoreCall(t)
	if err := druidtest.ReleaseCopy(t.Context(), k8s, s.ns, task.Name); err != nil {
		t.Fatal(err)
	}
	s.passUntilGone(t, r)
	if n := s.storeCalls(t); n != 1 {
		t.Errorf("the store was called %d times, want once", n)
	}
}

func TestThePassThatFindsTheCopyGoneReleasesItsBackup(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	r := backupReconciler(cached)
	s.delete(t)
	s.pass(t, r)
	s.noStoreCall(t)
	s.pass(t, r)
	if n := s.storeCalls(t); n != 1 {
		t.Fatalf("the pass after the mark called the store %d times, want once", n)
	}
	if !s.gone(t) {
		t.Errorf("the pass that found the copy gone left the Backup with finalizers %v and CopyDeleted %+v", s.get(t).Finalizers, s.copyDeleted(t))
	}
}

func TestARunAgainAfterTheCopyWentNeedsNeitherTheClassNorItsSecret(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	r := backupReconciler(conflictOnce{Client: cached, name: s.name, done: new(bool)})
	s.delete(t)
	for range 4 {
		s.pass(t, r)
		if s.storeCalls(t) > 0 {
			break
		}
	}
	if c := s.copyDeleted(t); c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonDeleted {
		t.Fatalf("CopyDeleted is %+v once the store found the copy gone, want True, Deleted", c)
	}
	if s.gone(t) {
		t.Fatal("the pass that wrote Deleted let the Backup go, though the patch of its finalizer conflicted")
	}
	if err := k8s.Delete(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: s.ns}}); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), credentials(s.credentials)); err != nil {
		t.Fatal(err)
	}
	s.passUntilGone(t, r)
	if n := s.storeCalls(t); n != 1 {
		t.Errorf("the store was called %d times, want once", n)
	}
}

func registerByHand(t *testing.T, s *sealedCopy, uid types.UID) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		b := s.get(t)
		value := b.Annotations[lodiav1alpha1.RestoresAnnotation]
		if value != "" {
			value += ","
		}
		metav1.SetMetaDataAnnotation(&b.ObjectMeta, lodiav1alpha1.RestoresAnnotation, value+string(uid))
		return k8s.Update(t.Context(), b)
	}); err != nil {
		t.Fatal(err)
	}
}

func beforeFirst(t *testing.T, write func()) interceptor.Funcs {
	t.Helper()
	done := false
	once := func() {
		if !done {
			done = true
			write()
		}
	}
	return interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.Backup); ok {
				once()
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			once()
			return c.Status().Patch(ctx, obj, patch, opts...)
		},
	}
}

func TestEveryWriteOfTheRegistrationsAndTheMarkIsLockedOnTheBackup(t *testing.T) {
	t.Parallel()
	const meanwhile = "4b1c9d2e-5f6a-4b7c-8d9e-0f1a2b3c4d5e"
	t.Run("a registration that lands before the mark is counted", func(t *testing.T) {
		t.Parallel()
		s := newSealedCopy(t, nil)
		s.delete(t)
		racing := backupReconciler(interceptor.NewClient(k8s, beforeFirst(t, func() { registerByHand(t, s, s.restoring(t, "late", nil).UID) })))
		if result := s.pass(t, racing); result.RequeueAfter != consistency.Stale {
			t.Errorf("a pass whose status write conflicted requeues after %s, want %s", result.RequeueAfter, consistency.Stale)
		}
		if c := s.copyDeleted(t); c != nil {
			t.Fatalf("the mark was written over a registration that its write had not read: %+v", c)
		}
		r := backupReconciler(cached)
		s.pass(t, r)
		s.pass(t, r)
		s.holds(t, lodiav1alpha1.ReasonDeleting, "ControlPlane late")
	})
	t.Run("the backup reconciler's registration keeps one made meanwhile", func(t *testing.T) {
		t.Parallel()
		s := newSealedCopy(t, nil)
		s.restoring(t, "missing", nil)
		s.delete(t)
		racing := backupReconciler(interceptor.NewClient(k8s, beforeFirst(t, func() { registerByHand(t, s, meanwhile) })))
		s.pass(t, racing)
		if got := s.registered(t); !slices.Contains(got, meanwhile) {
			t.Fatalf("the registrations are %v, want the one made meanwhile kept", got)
		}
	})
	t.Run("a drop keeps a registration made meanwhile", func(t *testing.T) {
		t.Parallel()
		s := newSealedCopy(t, func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.RestoresAnnotation] = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
		})
		var later types.UID
		racing := backupReconciler(interceptor.NewClient(k8s, beforeFirst(t, func() {
			later = s.restoring(t, "later", nil).UID
			registerByHand(t, s, later)
		})))
		s.pass(t, racing)
		if got := s.registered(t); !slices.Contains(got, string(later)) {
			t.Fatalf("the registrations are %v, want the one made meanwhile kept", got)
		}
		s.pass(t, backupReconciler(cached))
		if got := s.registered(t); !slices.Equal(got, []string{string(later)}) {
			t.Fatalf("the registrations are %v, want the gone ControlPlane's dropped and %s kept", got, later)
		}
	})
}

func markedAs(status metav1.ConditionStatus, reason string) func(*lodiav1alpha1.Backup) {
	return func(b *lodiav1alpha1.Backup) {
		b.Status.Conditions = append(b.Status.Conditions, metav1.Condition{
			Type: lodiav1alpha1.ConditionCopyDeleted, Status: status, Reason: reason, Message: "marked by the test", LastTransitionTime: metav1.Now(), ObservedGeneration: b.Generation,
		})
	}
}

func TestARestoreRegistersOnItsBackupBeforeItsCopyTask(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{before: func(r *restore) { leave(r.ns) }})
	created := false
	checking := interceptor.NewClient(k8s, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*druidv1alpha1.EtcdCopyBackupsTask); ok {
				created = true
				if got := getBackup(t, r.ns, backupName).Annotations[lodiav1alpha1.RestoresAnnotation]; got != string(r.controlPlane(t).UID) {
					t.Errorf("the copy task is created while %s holds %q, want this ControlPlane's UID", lodiav1alpha1.RestoresAnnotation, got)
				}
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	reconciler := operatorAt(checking, revision)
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

func TestARegistrationThatFailsEndsThePass(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{before: func(r *restore) { leave(r.ns) }})
	errRegistration := errors.New("injected: the Backup cannot be patched")
	failing := interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.Backup); ok {
				return errRegistration
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	reconciler := operatorAt(failing, revision)
	var err error
	for range 5 {
		if _, err = passOf(t, reconciler, r.ns, restoredCP); err != nil {
			break
		}
	}
	if !errors.Is(err, errRegistration) {
		t.Fatalf("a pass whose registration fails returned %v, want its error", err)
	}
	if task := r.copyTask(t); task != nil {
		t.Errorf("a pass whose registration failed created the copy task %s", task.Name)
	}
}

func TestNoRestoreRegistersOnACopyMarkedAsGoing(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		status metav1.ConditionStatus
		reason string
	}{
		{metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting},
		{metav1.ConditionFalse, lodiav1alpha1.ReasonRefused},
		{metav1.ConditionFalse, lodiav1alpha1.ReasonKept},
		{metav1.ConditionTrue, lodiav1alpha1.ReasonDeleted},
	} {
		t.Run(c.reason, func(t *testing.T) {
			t.Parallel()
			r := newRestore(t, restoreSetup{backup: markedAs(c.status, c.reason)})
			waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoreFailed, "is being deleted, and no restore may start from it any more; create the ControlPlane again from another Backup")
			if got := getBackup(t, r.ns, backupName).Annotations[lodiav1alpha1.RestoresAnnotation]; got != "" {
				t.Errorf("a ControlPlane registered on a copy marked as going: %q", got)
			}
			if task := r.copyTask(t); task != nil {
				t.Errorf("a copy task %s copies from a copy marked as going", task.Name)
			}
		})
	}
}

func TestAMarkThatLandsBeforeARegistrationRefusesIt(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{before: func(r *restore) { leave(r.ns) }})
	marked := false
	marking := interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.Backup); ok && !marked {
				marked = true
				b := getBackup(t, r.ns, backupName)
				markedAs(metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting)(b)
				if err := k8s.Status().Update(t.Context(), b); err != nil {
					t.Fatal(err)
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	reconciler := operatorAt(marking, revision)
	for range 5 {
		mustPass(t, reconciler, r.ns, restoredCP)
	}
	if !marked {
		t.Fatal("no pass tried to register on the Backup")
	}
	if got := getBackup(t, r.ns, backupName).Annotations[lodiav1alpha1.RestoresAnnotation]; got != "" {
		t.Fatalf("a registration landed after the mark: %q", got)
	}
	ready := meta.FindStatusCondition(r.controlPlane(t).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if ready == nil || ready.Reason != lodiav1alpha1.ReasonRestoreFailed {
		t.Errorf("DatastoreReady is %+v, want %s", ready, lodiav1alpha1.ReasonRestoreFailed)
	}
	if task := r.copyTask(t); task != nil {
		t.Errorf("a copy task %s copies from a copy marked as going", task.Name)
	}
}

func TestARegisteredRestoreCopiesAgainAfterTheMark(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{})
	first := r.waitCopyTask(t)
	b := getBackup(t, r.ns, backupName)
	if got := b.Annotations[lodiav1alpha1.RestoresAnnotation]; got != string(r.controlPlane(t).UID) {
		t.Fatalf("%s holds %q, want this ControlPlane's UID", lodiav1alpha1.RestoresAnnotation, got)
	}
	markedAs(metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting)(b)
	if err := k8s.Status().Update(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	if err := druidtest.FinishCopy(t.Context(), k8s, r.ns, first.Name, druidv1alpha1.EtcdCopyBackupsTaskFailed, "the store did not answer", time.Now().Add(-2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if again := r.copyTask(t); again == nil || again.UID == first.UID {
			return errors.New("no new copy task yet")
		}
		return nil
	})
}

func TestTheClassOfACopyIsReadLive(t *testing.T) {
	t.Parallel()
	s := newSealedCopy(t, nil)
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if class, ok := obj.(*lodiav1alpha1.DatastoreClass); ok {
				class.Spec.Backup.Store.Bucket = "lodia-backups-before"
			}
			return nil
		},
	})
	r := backupReconciler(stale)
	s.delete(t)
	s.passUntilGone(t, r)
	if n := s.storeCalls(t); n != 1 {
		t.Errorf("the store was called %d times, want once", n)
	}
}
