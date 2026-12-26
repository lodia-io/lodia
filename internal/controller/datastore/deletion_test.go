// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/testenv"
)

const doomedCP = "doomed"

type doomed struct {
	ns, credentials string
	location        lodiav1alpha1.SnapshotLocation
}

func newDoomed(t *testing.T, byHand bool) *doomed {
	t.Helper()
	d := &doomed{ns: namespace(t), credentials: namespace(t)}
	if byHand {
		leave(d.ns)
	}
	create(t, credentials(d.credentials))
	class := fullClass(d.ns, d.credentials)
	class.Spec.Storage.ReclaimPolicy = "Delete"
	createClass(t, class)
	create(t, controlPlane(d.ns, doomedCP, d.ns))
	testenv.Eventually(t, func() error {
		if byHand {
			if _, err := passOf(t, d.reconciler(k8s), d.ns, doomedCP); err != nil {
				return err
			}
		}
		if d.location = getControlPlane(t, d.ns, doomedCP).Status.Snapshots; d.location == (lodiav1alpha1.SnapshotLocation{}) {
			return errors.New("no status.snapshots yet")
		}
		return nil
	})
	return d
}

func (d *doomed) reconciler(c client.WithWatch) *controlplane.Reconciler {
	return operatorAt(c, revision)
}

func (d *doomed) delete(t *testing.T, opts ...client.DeleteOption) {
	t.Helper()
	if err := k8s.Delete(t.Context(), getControlPlane(t, d.ns, doomedCP), opts...); err != nil {
		t.Fatal(err)
	}
}

func (d *doomed) gone(t *testing.T) {
	t.Helper()
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: doomedCP}, &lodiav1alpha1.ControlPlane{}))
	})
}

func (d *doomed) passes(t *testing.T, r *controlplane.Reconciler, n int) {
	t.Helper()
	for range n {
		if _, err := passOf(t, r, d.ns, doomedCP); err != nil {
			t.Fatal(err)
		}
	}
}

func (d *doomed) passUntilGone(t *testing.T, r *controlplane.Reconciler) {
	t.Helper()
	for range 10 {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: doomedCP}, &lodiav1alpha1.ControlPlane{}); apierrors.IsNotFound(err) {
			return
		}
		if _, err := passOf(t, r, d.ns, doomedCP); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("ten passes did not finish the deletion")
}

func (d *doomed) deleting(t *testing.T) string {
	t.Helper()
	ready := meta.FindStatusCondition(getControlPlane(t, d.ns, doomedCP).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if ready == nil || ready.Reason != lodiav1alpha1.ReasonDeleting {
		t.Fatalf("DatastoreReady is %+v, want %s", ready, lodiav1alpha1.ReasonDeleting)
	}
	return ready.Message
}

func (d *doomed) noStoreCall(t *testing.T) {
	t.Helper()
	if calls := managerStore.callsTo(d.location.Prefix); len(calls) > 0 {
		t.Errorf("the store was called for %s: %+v", d.location.Prefix, calls)
	}
}

func (d *doomed) storeCalled(t *testing.T) {
	t.Helper()
	const accessKeyID = "spike-access"
	calls := managerStore.callsTo(d.location.Prefix)
	if len(calls) == 0 {
		t.Fatalf("the store was never called for %s", d.location.Prefix)
	}
	for _, call := range calls {
		if call.location != d.location || string(call.credentials["accessKeyID"]) != accessKeyID {
			t.Errorf("the store was called at %+v with accessKeyID %q, want %+v with %q", call.location, call.credentials["accessKeyID"], d.location, accessKeyID)
		}
	}
}

func (d *doomed) copied(t *testing.T) *corev1.Secret {
	t.Helper()
	return getCopy(t, d.ns, doomedCP)
}

func releaseByHand(t *testing.T, obj client.Object) {
	t.Helper()
	err := k8s.Patch(t.Context(), obj, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
}

func TestADeletedTenantsSnapshotsGoOnceNothingWritesThere(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		write   func(t *testing.T, d *doomed) string
		release func(t *testing.T, d *doomed)
	}{
		{"a member", func(t *testing.T, d *doomed) string {
			if _, err := druidtest.MemberPod(t.Context(), k8s, d.ns, doomedCP, 0); err != nil {
				t.Fatal(err)
			}
			return "pod doomed-etcd-0"
		}, func(t *testing.T, d *doomed) {
			if err := k8s.Delete(t.Context(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "doomed-etcd-0", Namespace: d.ns}}, client.GracePeriodSeconds(0)); err != nil {
				t.Fatal(err)
			}
		}},
		{"a compaction Job", func(t *testing.T, d *doomed) string {
			if _, err := druidtest.CompactionJob(t.Context(), k8s, d.ns, doomedCP); err != nil {
				t.Fatal(err)
			}
			return "Job doomed-etcd-compactor"
		}, func(t *testing.T, d *doomed) {
			job := &metav1.PartialObjectMetadata{}
			job.SetGroupVersionKind(schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"})
			job.Name, job.Namespace = "doomed-etcd-compactor", d.ns
			if err := k8s.Delete(t.Context(), job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
				t.Fatal(err)
			}
		}},
		{"the restore's copy task", func(t *testing.T, d *doomed) string {
			task := restoreTask(t, d)
			if err := druidtest.HoldCopy(t.Context(), k8s, d.ns, task); err != nil {
				t.Fatal(err)
			}
			return "EtcdCopyBackupsTask " + task
		}, func(t *testing.T, d *doomed) {
			if err := druidtest.ReleaseCopy(t.Context(), k8s, d.ns, "restore-"+string(getControlPlane(t, d.ns, doomedCP).UID)); err != nil {
				t.Fatal(err)
			}
		}},
		{"a pod of the restore's copy", func(t *testing.T, d *doomed) string {
			pod, err := druidtest.CopyPod(t.Context(), k8s, d.ns, "restore-"+string(getControlPlane(t, d.ns, doomedCP).UID))
			if err != nil {
				t.Fatal(err)
			}
			return "pod " + pod.Name
		}, func(t *testing.T, d *doomed) {
			pods := &corev1.PodList{}
			if err := k8s.List(t.Context(), pods, client.InNamespace(d.ns)); err != nil {
				t.Fatal(err)
			}
			for i := range pods.Items {
				pods.Items[i].Status.Phase = corev1.PodFailed
				if err := k8s.Status().Update(t.Context(), &pods.Items[i]); err != nil {
					t.Fatal(err)
				}
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, false)
			writer := c.write(t, d)
			d.delete(t)
			waitCondition(t, d.ns, doomedCP, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, writer+" still may; delete a pod by force only once its node is gone for good")
			consistently(t, func() error {
				if calls := managerStore.callsTo(d.location.Prefix); len(calls) > 0 {
					return fmt.Errorf("the store was called while %s may still write: %+v", writer, calls)
				}
				return nil
			})
			c.release(t, d)
			d.gone(t)
			d.storeCalled(t)
			if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: doomedCP + "-etcd-backup"}, &corev1.Secret{})); err == nil {
				return
			}
			if copied := d.copied(t); controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer) {
				t.Errorf("the copy still holds %s once its ControlPlane is gone", lodiav1alpha1.DatastoreFinalizer)
			}
		})
	}
}

func TestThePassThatDropsTheFinalizerWritesNoStatus(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	leave(ns)
	r := operatorAt(k8s, revision)
	waiting(t, ns, "last", r)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "last")); err != nil {
		t.Fatal(err)
	}
	statusWrites := 0
	r.Client = interceptor.NewClient(k8s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			statusWrites++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	buildertest.Drive(r)
	if result := mustPass(t, r, ns, "last"); result != (ctrl.Result{}) || statusWrites != 0 {
		t.Errorf("the pass that ends the deletion returned %+v after %d status writes, want no requeue and none", result, statusWrites)
	}
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "last"}, &lodiav1alpha1.ControlPlane{})); err != nil {
		t.Errorf("the ControlPlane is %v after the pass that ends its deletion", err)
	}
}

func TestAFinalizerPatchThatMeetsAnUnreadWriteIsTriedAgain(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	leave(ns)
	r := operatorAt(k8s, revision)
	waiting(t, ns, "interrupted", r)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "interrupted")); err != nil {
		t.Fatal(err)
	}
	written := false
	r.Client = interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && !written {
				written = true
				if err := k8s.Patch(ctx, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "interrupted"}},
					client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.com/note":"between the read and the patch"}}}`))); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	buildertest.Drive(r)
	result, err := passOf(t, r, ns, "interrupted")
	if !written {
		t.Fatalf("the pass returned %+v, %v and never came to the finalizer's removal", result, err)
	}
	wantConflict(t, result, err)
	mustPass(t, r, ns, "interrupted")
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "interrupted"}, &lodiav1alpha1.ControlPlane{})); err != nil {
		t.Errorf("the ControlPlane is %v after the pass that follows the conflict", err)
	}
}

func restoreTask(t *testing.T, d *doomed) string {
	t.Helper()
	cp := getControlPlane(t, d.ns, doomedCP)
	name := "restore-" + string(cp.UID)
	task := &druidv1alpha1.EtcdCopyBackupsTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: d.ns, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))}},
		Spec:       druidv1alpha1.EtcdCopyBackupsTaskSpec{SourceStore: druidv1alpha1.StoreSpec{Prefix: "source"}, TargetStore: druidv1alpha1.StoreSpec{Prefix: d.location.Prefix}},
	}
	create(t, task)
	return name
}

func TestATaskTheCacheDoesNotHoldYetStillWrites(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	task := restoreTask(t, d)
	unseen := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*druidv1alpha1.EtcdCopyBackupsTask); ok {
				return apierrors.NewNotFound(schema.GroupResource{Group: druidv1alpha1.SchemeGroupVersion.Group, Resource: "etcdcopybackupstasks"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if err := druidtest.HoldCopy(t.Context(), k8s, d.ns, task); err != nil {
		t.Fatal(err)
	}
	d.delete(t)
	r := d.reconciler(unseen)
	d.passes(t, r, 4)
	if message := d.deleting(t); !strings.Contains(message, "EtcdCopyBackupsTask "+task) {
		t.Errorf("DatastoreReady says %q, want it to wait for %s", message, task)
	}
	d.noStoreCall(t)
	if err := druidtest.ReleaseCopy(t.Context(), k8s, d.ns, task); err != nil {
		t.Fatal(err)
	}
	d.passUntilGone(t, r)
	d.storeCalled(t)
}

func TestKeptSnapshotsWaitForNoWriter(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, why string
		edit      func(t *testing.T, d *doomed)
	}{
		{"under Retain", "storage.reclaimPolicy is Retain", func(t *testing.T, d *doomed) {
			editClass(t, d.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Storage.ReclaimPolicy = "Retain" })
		}},
		{"once the class is gone", "is gone", func(t *testing.T, d *doomed) {
			if err := k8s.Delete(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: d.ns}}); err != nil {
				t.Fatal(err)
			}
		}},
		{"under the annotation", lodiav1alpha1.KeepSnapshotsAnnotation + ` is "true"`, func(t *testing.T, d *doomed) {
			cp := getControlPlane(t, d.ns, doomedCP)
			patch := client.MergeFrom(cp.DeepCopy())
			metav1.SetMetaDataAnnotation(&cp.ObjectMeta, lodiav1alpha1.KeepSnapshotsAnnotation, "true")
			if err := k8s.Patch(t.Context(), cp, patch); err != nil {
				t.Fatal(err)
			}
		}},
		{"of another namespace", "this ControlPlane's own", func(t *testing.T, d *doomed) {
			movePrefix(t, d, "prod/0c4f5d6e-1a2b-4c3d-8e9f-0a1b2c3d4e5f/controlplanes/"+string(getControlPlane(t, d.ns, doomedCP).UID))
		}},
		{"of another ControlPlane", "this ControlPlane's own", func(t *testing.T, d *doomed) {
			movePrefix(t, d, "prod/"+string(namespaceUID(t, d.ns))+"/controlplanes/7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2918")
		}},
		{"of a Backup", "this ControlPlane's own", func(t *testing.T, d *doomed) {
			movePrefix(t, d, "prod/"+string(namespaceUID(t, d.ns))+"/backups/"+string(getControlPlane(t, d.ns, doomedCP).UID))
		}},
		{"of a segment that only ends in the namespace's UID", "this ControlPlane's own", func(t *testing.T, d *doomed) {
			movePrefix(t, d, "prod/x"+string(namespaceUID(t, d.ns))+"/controlplanes/"+string(getControlPlane(t, d.ns, doomedCP).UID))
		}},
		{"of the namespace", "this ControlPlane's own", func(t *testing.T, d *doomed) {
			movePrefix(t, d, "prod/"+string(namespaceUID(t, d.ns)))
		}},
		{"with a leading slash", "begins with /", func(t *testing.T, d *doomed) {
			movePrefix(t, d, "/prod/"+string(namespaceUID(t, d.ns))+"/controlplanes/"+string(getControlPlane(t, d.ns, doomedCP).UID))
		}},
		{"recorded on GCS while the class names S3", "not on GCS", func(t *testing.T, d *doomed) {
			editStore(t, d.ns, doomedCP, `{"spec":{"backup":{"store":{"provider":"GCS"}}}}`)
			d.location.Provider = "GCS"
		}},
		{"of an Etcd whose class record is not one the status takes", "recorded no class", func(t *testing.T, d *doomed) {
			etcd := getEtcd(t, d.ns, doomedCP)
			patch := client.MergeFrom(etcd.DeepCopy())
			metav1.SetMetaDataAnnotation(&etcd.ObjectMeta, lodiav1alpha1.DatastoreClassGenerationAnnotation, "first")
			if err := k8s.Patch(t.Context(), etcd, patch); err != nil {
				t.Fatal(err)
			}
			d.location.DatastoreClassName = ""
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, true)
			c.edit(t, d)
			if _, err := druidtest.MemberPod(t.Context(), k8s, d.ns, doomedCP, 0); err != nil {
				t.Fatal(err)
			}
			if err := k8s.Delete(t.Context(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "doomed-etcd-0", Namespace: d.ns}}); err != nil {
				t.Fatal(err)
			}
			cp := getControlPlane(t, d.ns, doomedCP)
			hold(t, cp)
			d.delete(t)
			r := d.reconciler(k8s)
			for range 2 {
				if etcdOf(t, d) == nil {
					break
				}
				d.passes(t, r, 1)
				if snapshots := getControlPlane(t, d.ns, doomedCP).Status.Snapshots; snapshots != d.location {
					t.Fatalf("the pass over the Etcd left status.snapshots %+v, want its store %+v", snapshots, d.location)
				}
			}
			d.passes(t, r, 1)
			if message := d.deleting(t); !strings.Contains(message, "its snapshots at "+where(d.location)+" stay, since") || !strings.Contains(message, c.why) {
				t.Errorf("DatastoreReady says %q, want the snapshots at %s kept because %s", message, where(d.location), c.why)
			}
			if snapshots := getControlPlane(t, d.ns, doomedCP).Status.Snapshots; snapshots != (lodiav1alpha1.SnapshotLocation{}) {
				t.Errorf("the pass that keeps the snapshots left status.snapshots %+v", snapshots)
			}
			release(t, cp)
			d.passUntilGone(t, r)
			d.noStoreCall(t)
		})
	}
}

func where(location lodiav1alpha1.SnapshotLocation) string {
	store := string(location.Provider)
	if location.Endpoint != "" {
		store += " " + location.Endpoint
	}
	return store + " " + location.Bucket + "/" + location.Prefix
}

func movePrefix(t *testing.T, d *doomed, prefix string) {
	t.Helper()
	quoted, err := json.Marshal(prefix)
	if err != nil {
		t.Fatal(err)
	}
	editStore(t, d.ns, doomedCP, `{"spec":{"backup":{"store":{"prefix":`+string(quoted)+`}}}}`)
	d.location.Prefix = prefix
}

func etcdOf(t *testing.T, d *doomed) *druidv1alpha1.Etcd {
	t.Helper()
	etcd := &druidv1alpha1.Etcd{}
	switch err := k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: contract.EtcdName(doomedCP)}, etcd); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		t.Fatal(err)
	}
	return etcd
}

func TestTheSnapshotsPlaceIsOnRecordBeforeTheEtcdGoes(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	movePrefix(t, d, "elsewhere/"+string(namespaceUID(t, d.ns))+"/controlplanes/"+string(getControlPlane(t, d.ns, doomedCP).UID))
	d.delete(t)
	errWrite := errors.New("injected: the status was not written")
	unwritten := d.reconciler(interceptor.NewClient(k8s, interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errWrite
		},
	}))
	for range 2 {
		if _, err := passOf(t, unwritten, d.ns, doomedCP); !errors.Is(err, errWrite) {
			t.Fatalf("a pass whose status write fails returned %v, want its error", err)
		}
	}
	r := d.reconciler(k8s)
	d.passes(t, r, 1)
	if etcd := etcdOf(t, d); etcd == nil || !etcd.DeletionTimestamp.IsZero() {
		t.Fatal("the Etcd went before the place of its snapshots was on record")
	}
	if snapshots := getControlPlane(t, d.ns, doomedCP).Status.Snapshots; snapshots != d.location {
		t.Fatalf("status.snapshots is %+v, want the store of the Etcd that goes %+v", snapshots, d.location)
	}
	d.passes(t, r, 1)
	if etcd := etcdOf(t, d); etcd != nil {
		t.Fatalf("the Etcd %+v stays once the place of its snapshots is on record", etcd.ObjectMeta)
	}
	d.passUntilGone(t, r)
	d.storeCalled(t)
}

func TestADeletionEndsOnAnEtcdPrefixTheStatusCannotCarry(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, character string }{
		{"with \\x01", "\x01"},
		{"with DEL", "\x7f"},
		{"with U+0080", "\u0080"},
		{"with U+FFFE", "\U0000fffe"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, true)
			edited := "prod" + c.character + "x/" + string(namespaceUID(t, d.ns)) + "/controlplanes/" + string(getControlPlane(t, d.ns, doomedCP).UID)
			quoted, err := json.Marshal(edited)
			if err != nil {
				t.Fatal(err)
			}
			editStore(t, d.ns, doomedCP, `{"spec":{"backup":{"store":{"prefix":`+string(quoted)+`}}}}`)
			d.delete(t)
			r := d.reconciler(k8s)
			d.passes(t, r, 1)
			if snapshots := getControlPlane(t, d.ns, doomedCP).Status.Snapshots; snapshots != (lodiav1alpha1.SnapshotLocation{}) {
				t.Errorf("status.snapshots is %+q, want none for a prefix the status cannot carry", snapshots)
			}
			d.passUntilGone(t, r)
			d.noStoreCall(t)
			if calls := managerStore.callsTo(edited); len(calls) > 0 {
				t.Errorf("the store was called for the edited prefix: %+v", calls)
			}
		})
	}
}

func TestTheRecordedProviderDecides(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	editClass(t, d.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Provider = "GCS" })
	d.passes(t, d.reconciler(k8s), 1)
	if got := getControlPlane(t, d.ns, doomedCP).Status.Snapshots; got != d.location {
		t.Fatalf("a class edit not granted moved status.snapshots to %+v", got)
	}
	d.delete(t)
	d.passUntilGone(t, d.reconciler(k8s))
	d.storeCalled(t)
}

func TestTheClassIsReadLive(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	editClass(t, d.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Storage.ReclaimPolicy = "Retain" })
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if class, ok := obj.(*lodiav1alpha1.DatastoreClass); ok {
				class.Spec.Storage.ReclaimPolicy = "Delete"
			}
			return nil
		},
	})
	create(t, claim(d.ns, "doomed-etcd-doomed-etcd-0", nil))
	d.delete(t)
	d.passUntilGone(t, d.reconciler(stale))
	d.noStoreCall(t)
	untouched(t, d.ns, "doomed-etcd-doomed-etcd-0")
}

func TestARefusedStepOfADeletionIsToldWithItsAnswerAndHoldsTheRest(t *testing.T) {
	t.Parallel()
	const member = "PersistentVolumeClaim doomed-etcd-doomed-etcd-0"
	noChange := func(*testing.T, *doomed) {}
	for _, row := range []struct {
		name, verb, object, step string
		before                   func(*testing.T, *doomed)
		etcdStands               bool
	}{
		{"a claim's label", "patch", member, "the Etcd goes, then its snapshots and its claims as the class says", noChange, true},
		{"the Etcd", "delete", "Etcd doomed-etcd", "the Etcd goes, then its snapshots and its claims as the class says", noChange, true},
		{"the restore's copy task", "delete", "EtcdCopyBackupsTask restore-UID", "its snapshots at PLACE go, then its claims as the class says", func(t *testing.T, d *doomed) { restoreTask(t, d) }, false},
		{"the class's new keys", "apply", "Secret doomed-etcd-backup", "its snapshots at PLACE go, then its claims as the class says", func(t *testing.T, d *doomed) {
			source := credentials(d.credentials)
			source.Data["accessKeyID"] = []byte("rotated-access")
			if err := k8s.Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a claim", "delete", member, "the Etcd is gone, and its claims go as the class says", noChange, false},
		{"the copy's finalizer", "patch", "Secret doomed-etcd-backup", "the Etcd is gone, and its claims go as the class says", noChange, false},
		{"the ControlPlane's finalizer", "patch", "ControlPlane doomed", "the Etcd is gone, and its claims go as the class says", noChange, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, true)
			row.before(t, d)
			create(t, claim(d.ns, "doomed-etcd-doomed-etcd-0", nil))
			d.delete(t)
			named := strings.NewReplacer("UID", string(getControlPlane(t, d.ns, doomedCP).UID), "PLACE", where(d.location))
			object, tries := named.Replace(row.object), 0
			requests := &testenv.Requests{Answer: func(request string) error {
				if request != row.verb+" "+object {
					return nil
				}
				tries++
				return apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
			}}
			r := d.reconciler(requests.Writes(k8s))
			for range 4 {
				_, err := passOf(t, r, d.ns, doomedCP)
				if apistatus.Refused(err) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			want := "the ControlPlane is being deleted: " + named.Replace(row.step) + "; the API server refuses Lodia's write of " + object + ": forbidden: denied by a policy"
			if message := d.deleting(t); message != want {
				t.Errorf("DatastoreReady says\n%q, want\n%q", message, want)
			}
			written := getControlPlane(t, d.ns, doomedCP).ResourceVersion
			if _, err := passOf(t, r, d.ns, doomedCP); !apistatus.Refused(err) {
				t.Errorf("the pass after a refusal returned %v, want the next one", err)
			}
			if after := getControlPlane(t, d.ns, doomedCP); tries != 2 || after.ResourceVersion != written {
				t.Errorf("after %d tries the status is\n%+v, want 2 and what the first wrote", tries, after.Status)
			}
			if stands := etcdOf(t, d) != nil; stands != row.etcdStands {
				t.Errorf("the Etcd stands: %t, want %t", stands, row.etcdStands)
			}
			d.passUntilGone(t, d.reconciler(k8s))
		})
	}
}

func TestAStoreThatRefusesHoldsTheDeletionUntilItIsSetRight(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	managerStore.answer(d.location.Prefix, storeAnswer{err: &objectstore.Refused{Code: "AccessDenied", Message: "the fake store\nanswers AccessDenied"}})
	d.delete(t)
	d.passes(t, d.reconciler(k8s), 2)
	if message := d.deleting(t); !strings.Contains(message, "the store refuses to delete its snapshots at "+where(d.location)+": AccessDenied: the fake store answers AccessDenied") {
		t.Errorf("DatastoreReady says %q, want the store's refusal", message)
	}
	if result := mustPass(t, d.reconciler(k8s), d.ns, doomedCP); result.RequeueAfter != time.Minute {
		t.Errorf("a refused pass requeues after %s, want a minute", result.RequeueAfter)
	}
	if !controllerutil.ContainsFinalizer(d.copied(t), lodiav1alpha1.DatastoreFinalizer) {
		t.Error("the copy was let go while the snapshots wait")
	}
	managerStore.answer(d.location.Prefix, storeAnswer{err: errors.New(`Get "https://s3.example/backups?X-Amz-Signature=0123": the store did not answer`)})
	if _, err := passOf(t, d.reconciler(k8s), d.ns, doomedCP); err == nil || !strings.Contains(err.Error(), "the store did not answer") {
		t.Errorf("a failed call returned %v, want its error", err)
	}
	if message := d.deleting(t); !strings.Contains(message, `failed and is retried: Get "https://s3.example/backups": the store did not answer`) {
		t.Errorf("DatastoreReady says %q, want the failure", message)
	}
	managerStore.answer(d.location.Prefix, storeAnswer{progress: objectstore.Progress{Deleted: 1000}}, storeAnswer{progress: objectstore.Progress{Empty: true, Deleted: 3}})
	if result := mustPass(t, d.reconciler(k8s), d.ns, doomedCP); result.RequeueAfter != time.Second {
		t.Errorf("a pass that left the prefix not empty requeues after %s, want a second", result.RequeueAfter)
	}
	d.passUntilGone(t, d.reconciler(k8s))
}

func TestARefusedDeletionNamesTheCredentialsThatTheNextPassGoesBy(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		before func(*testing.T, *doomed)
		mend   func(*doomed) string
	}{
		{"the class's", func(*testing.T, *doomed) {}, func(d *doomed) string { return "of DatastoreClass " + d.ns }},
		{"the copy's, beside a class whose Secret names another store", func(t *testing.T, d *doomed) {
			source := credentials(d.credentials)
			source.Data["endpoint"] = []byte("https://s3.elsewhere.test")
			if err := k8s.Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
		}, func(*doomed) string { return "in Secret doomed-etcd-backup" }},
		{"the copy's, beside a class that names another bucket", func(t *testing.T, d *doomed) {
			editClass(t, d.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Bucket = "lodia-backups-moved" })
		}, func(*doomed) string { return "in Secret doomed-etcd-backup" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, true)
			managerStore.answer(d.location.Prefix, storeAnswer{err: &objectstore.Refused{Code: "AccessDenied", Message: "denied"}})
			c.before(t, d)
			d.delete(t)
			d.passes(t, d.reconciler(k8s), 2)
			if message, want := d.deleting(t), ": AccessDenied: denied; mend the store, its policy or the credentials "+c.mend(d)+`, or keep the snapshots with lodia.io/keep-snapshots: "true"`; !strings.HasSuffix(message, want) {
				t.Errorf("DatastoreReady says %q, want its end %q", message, want)
			}
		})
	}
}

func TestTheMessageOfTheStoresDeletionChangesOnlyWithItsStepOrCause(t *testing.T) {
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
			d := newDoomed(t, true)
			managerStore.answer(d.location.Prefix, c.first, c.second, storeAnswer{progress: objectstore.Progress{Empty: true}})
			d.delete(t)
			failing := c.first.err != nil
			pass := func(r *controlplane.Reconciler) {
				t.Helper()
				if _, err := passOf(t, r, d.ns, doomedCP); (err != nil) != failing && len(managerStore.callsTo(d.location.Prefix)) > 0 {
					t.Fatalf("a pass that called the store returned %v, want an error %t", err, failing)
				}
			}
			r := d.reconciler(k8s)
			pass(r)
			pass(r)
			want := "the ControlPlane is being deleted: deleting its snapshots at " + where(d.location) + c.says
			if message := d.deleting(t); message != want {
				t.Fatalf("DatastoreReady says %q, want %q", message, want)
			}
			writes := 0
			pass(d.reconciler(interceptor.NewClient(k8s, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					writes++
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			})))
			if n := len(managerStore.callsTo(d.location.Prefix)); n != 2 {
				t.Fatalf("the store was called %d times, want twice", n)
			}
			if message := d.deleting(t); message != want || writes > 0 {
				t.Errorf("a second call sent %d status writes and left %q, want none and %q", writes, message, want)
			}
		})
	}
}

func TestEachCallSaysHowManyObjectsWentInALineOrInItsErrorWithTheIDsOfItsRequest(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		answer storeAnswer
		logged []string
		failed bool
	}{
		{"a call that left objects", storeAnswer{progress: objectstore.Progress{Deleted: 1000}}, []string{`"msg"="deleting the snapshots"`, `"deleted"=1000`}, false},
		{"a call that emptied the prefix", storeAnswer{progress: objectstore.Progress{Empty: true, Deleted: 3}}, []string{`"msg"="deleted the snapshots"`, `"deleted"=3`}, false},
		{"a failed call", storeAnswer{progress: objectstore.Progress{Deleted: 4}, err: apiFailure{"InternalError", "we encountered an internal error", "request-41", "host-41"}},
			nil, true},
		{"a refused call", storeAnswer{progress: objectstore.Progress{Deleted: 5}, err: &objectstore.Refused{Code: "AccessDenied", Message: "the fake store answers AccessDenied", Err: apiFailure{"AccessDenied", "the fake store answers AccessDenied", "request-51", "host-51"}}},
			[]string{`"msg"="the store refuses to delete the snapshots"`, `"deleted"=5`, "RequestID: request-51"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, true)
			managerStore.answer(d.location.Prefix, c.answer)
			d.delete(t)
			r := d.reconciler(k8s)
			var lines logLines
			var err error
			for range 5 {
				lines = logLines{}
				_, err = r.Reconcile(lines.into(t.Context()), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: d.ns, Name: doomedCP}})
				if len(managerStore.callsTo(d.location.Prefix)) > 0 {
					break
				}
			}
			if len(managerStore.callsTo(d.location.Prefix)) == 0 {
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

func refusedCalls(n int) []storeAnswer {
	answers := make([]storeAnswer, n)
	for i := range answers {
		answers[i].err = &objectstore.Refused{Code: "AccessDenied", Message: "the fake store answers AccessDenied", Err: apiFailure{"AccessDenied", "the fake store answers AccessDenied", fmt.Sprintf("request-%d", i), "host"}}
	}
	return answers
}

func TestALineOfADeletionComesOnceAndNotAtEachPass(t *testing.T) {
	t.Parallel()
	const times = 8
	for _, row := range []struct {
		name, refused string
		before        func(*testing.T, *doomed)
		lines         map[string]int
	}{
		{"a store that refuses, and a class whose Secret names another one", "", func(t *testing.T, d *doomed) {
			managerStore.answer(d.location.Prefix, refusedCalls(times)...)
			source := credentials(d.credentials)
			source.Data["endpoint"] = []byte("https://s3.elsewhere.test")
			if err := k8s.Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
		}, map[string]int{"deleting the Etcd": 1, "the store refuses to delete the snapshots": 1, "leaving the credentials copy as it is": 1}},
		{"a policy that keeps the Etcd", "delete Etcd doomed-etcd", func(*testing.T, *doomed) {}, map[string]int{"deleting the Etcd": 0}},
		{"a class that is gone, and a policy that keeps the ControlPlane", "patch ControlPlane doomed", func(t *testing.T, d *doomed) {
			create(t, claim(d.ns, "doomed-etcd-doomed-etcd-0", nil))
			if err := k8s.Delete(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: d.ns}}); err != nil {
				t.Fatal(err)
			}
		}, map[string]int{"deleting the Etcd": 1, "keeping the snapshots": 1, "keeping the claim": 1}},
		{"an Etcd of another's, and a policy that keeps the ControlPlane", "patch ControlPlane doomed", func(t *testing.T, d *doomed) {
			etcd := etcdOf(t, d)
			etcd.OwnerReferences[0].UID = "11111111-2222-3333-4444-555555555555"
			if err := k8s.Update(t.Context(), etcd); err != nil {
				t.Fatal(err)
			}
		}, map[string]int{"leaving the Etcd, its store and the claims its StatefulSet uses alone": 1}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t, true)
			row.before(t, d)
			d.delete(t)
			requests := &testenv.Requests{Answer: func(request string) error {
				if request != row.refused {
					return nil
				}
				return apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
			}}
			now := clocktesting.NewFakePassiveClock(time.Now())
			r := operatorBy(requests.Writes(k8s), now)
			var lines logLines
			for range times {
				if _, err := r.Reconcile(lines.into(t.Context()), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: d.ns, Name: doomedCP}}); err != nil && !apistatus.Refused(err) {
					t.Fatal(err)
				}
				now.SetTime(now.Now().Add(time.Minute))
			}
			for message, want := range row.lines {
				if n := strings.Count(lines.text(), `"msg"="`+message+`"`); n != want {
					t.Errorf("%d passes wrote %q %d times, want %d:\n%s", times, message, n, want, lines.text())
				}
			}
		})
	}
}

func TestNoWorkerWaitsForAStoreCall(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	managerStore.answer(d.location.Prefix, storeAnswer{err: objectstore.ErrBusy})
	d.delete(t)
	r := d.reconciler(k8s)
	d.passes(t, r, 1)
	if result := mustPass(t, r, d.ns, doomedCP); result.RequeueAfter != 10*time.Second {
		t.Errorf("a pass that found no free store call requeues after %s, want 10 s", result.RequeueAfter)
	}
	if message := d.deleting(t); !strings.Contains(message, "go once a call to a store is free") {
		t.Errorf("DatastoreReady says %q, want the wait for a store call", message)
	}
	managerStore.answer(d.location.Prefix)
	d.passUntilGone(t, r)
}

func TestTheSnapshotsGoBeforeTheClaimsAndTheCopyLast(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	create(t, claim(d.ns, "doomed-etcd-doomed-etcd-0", druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: "doomed-etcd"})))
	errClaims := errors.New("injected: the claim cannot be deleted")
	stuck := interceptor.NewClient(k8s, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.PersistentVolumeClaim); ok {
				return errClaims
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	d.delete(t)
	r := d.reconciler(stuck)
	for range 4 {
		if _, err := passOf(t, r, d.ns, doomedCP); errors.Is(err, errClaims) {
			break
		}
	}
	d.storeCalled(t)
	if snapshots := getControlPlane(t, d.ns, doomedCP).Status.Snapshots; snapshots != (lodiav1alpha1.SnapshotLocation{}) {
		t.Errorf("status.snapshots is %+v once the prefix is empty", snapshots)
	}
	if !controllerutil.ContainsFinalizer(d.copied(t), lodiav1alpha1.DatastoreFinalizer) {
		t.Error("the copy was let go before the claims")
	}
	racing := conflictOnce{Client: k8s, name: d.copied(t).Name, done: new(bool)}
	d.passUntilGone(t, d.reconciler(interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, _ client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return racing.Patch(ctx, obj, patch, opts...)
		},
	})))
}

func TestARunAgainAfterTheSnapshotsWentNeedsNeitherTheCopyNorTheClass(t *testing.T) {
	t.Parallel()
	d := newDoomed(t, true)
	d.delete(t)
	errRelease := errors.New("injected: the finalizer's removal failed")
	r := d.reconciler(interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				return errRelease
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}))
	var err error
	for range 4 {
		if _, err = passOf(t, r, d.ns, doomedCP); err != nil {
			break
		}
	}
	if !errors.Is(err, errRelease) {
		t.Fatalf("four passes ended with %v, want the finalizer's removal to fail", err)
	}
	d.storeCalled(t)
	copied := d.copied(t)
	if err := k8s.Delete(t.Context(), copied); err != nil {
		t.Fatal(err)
	}
	releaseByHand(t, copied)
	if err := k8s.Delete(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: d.ns}}); err != nil {
		t.Fatal(err)
	}
	d.passUntilGone(t, d.reconciler(k8s))
	if calls := managerStore.callsTo(d.location.Prefix); len(calls) != 1 {
		t.Errorf("the store was called %d times, want once", len(calls))
	}
}

func TestAKeyRotationDuringAHeldDeletionReachesTheCopy(t *testing.T) {
	t.Parallel()
	refused := storeAnswer{err: &objectstore.Refused{Code: "InvalidAccessKeyId", Message: "the fake store answers InvalidAccessKeyId"}}
	rotate := func(t *testing.T, d *doomed, data map[string]string) {
		t.Helper()
		source := credentials(d.credentials)
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(source), source); err != nil {
			t.Fatal(err)
		}
		for key, value := range data {
			source.Data[key] = []byte(value)
		}
		if err := k8s.Update(t.Context(), source); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("reaches the copy, the class's region laid over the Secret", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, true)
		managerStore.answer(d.location.Prefix, refused)
		d.delete(t)
		r := d.reconciler(k8s)
		d.passes(t, r, 2)
		rotate(t, d, map[string]string{"accessKeyID": "rotated-access"})
		managerStore.answer(d.location.Prefix)
		d.passUntilGone(t, r)
		calls := managerStore.callsTo(d.location.Prefix)
		last := calls[len(calls)-1].credentials
		if string(last["accessKeyID"]) != "rotated-access" || string(last["region"]) != "eu-central-1" {
			t.Errorf("the last call took accessKeyID %q and region %q, want the rotated key and the class's region", last["accessKeyID"], last["region"])
		}
	})
	t.Run("not from a Secret that names another store", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, true)
		managerStore.answer(d.location.Prefix, refused)
		d.delete(t)
		r := d.reconciler(k8s)
		d.passes(t, r, 2)
		rotate(t, d, map[string]string{"accessKeyID": "another-accounts", "endpoint": "https://s3.elsewhere.test"})
		d.passes(t, r, 1)
		if got := string(d.copied(t).Data["accessKeyID"]); got != "spike-access" {
			t.Errorf("the copy took accessKeyID %q from a Secret that names another store", got)
		}
		managerStore.answer(d.location.Prefix)
		d.passUntilGone(t, r)
		d.storeCalled(t)
	})
	t.Run("not from a class that names another store", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, true)
		managerStore.answer(d.location.Prefix, refused)
		d.delete(t)
		r := d.reconciler(k8s)
		d.passes(t, r, 2)
		editClass(t, d.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup.Store.Bucket = "lodia-backups-moved" })
		rotate(t, d, map[string]string{"accessKeyID": "rotated-access"})
		d.passes(t, r, 1)
		if got := string(d.copied(t).Data["accessKeyID"]); got != "spike-access" {
			t.Errorf("the copy took accessKeyID %q from a class that names another store", got)
		}
		managerStore.answer(d.location.Prefix)
		d.passUntilGone(t, r)
		d.storeCalled(t)
	})
	t.Run("not into a copy that goes meanwhile", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, true)
		managerStore.answer(d.location.Prefix, refused)
		d.delete(t)
		d.passes(t, d.reconciler(k8s), 2)
		copied := d.copied(t)
		rotate(t, d, map[string]string{"accessKeyID": "rotated-access"})
		racing := interceptor.NewClient(k8s, interceptor.Funcs{
			Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if err := k8s.Delete(ctx, copied); err != nil {
					return err
				}
				releaseByHand(t, copied)
				return c.Apply(ctx, obj, opts...)
			},
		})
		d.passes(t, d.reconciler(racing), 2)
		if err := gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(copied), &corev1.Secret{})); err != nil {
			t.Errorf("the copy: %v; a deletion never creates it", err)
		}
		if message := d.deleting(t); !strings.Contains(message, "Secret doomed-etcd-backup, whose keys delete them, is gone; create it again with the store's keys") {
			t.Errorf("DatastoreReady says %q, want the copy gone", message)
		}
	})
}

func TestTheCopyOutlivesWhatDeletesItBeforeItsControlPlane(t *testing.T) {
	t.Parallel()
	t.Run("a foreground deletion", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, false)
		copied := d.copied(t)
		if err := k8s.Delete(t.Context(), copied); err != nil {
			t.Fatal(err)
		}
		d.delete(t, client.PropagationPolicy(metav1.DeletePropagationForeground))
		testenv.Eventually(t, func() error {
			if controllerutil.ContainsFinalizer(getControlPlane(t, d.ns, doomedCP), lodiav1alpha1.DatastoreFinalizer) {
				return errors.New("the ControlPlane still holds its finalizer")
			}
			return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(copied), &corev1.Secret{}))
		})
		d.storeCalled(t)
		releaseByHand(t, getControlPlane(t, d.ns, doomedCP))
	})
	t.Run("a namespace's deletion", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, false)
		copied := d.copied(t)
		if err := k8s.Delete(t.Context(), copied); err != nil {
			t.Fatal(err)
		}
		if err := k8s.Delete(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: d.ns}}); err != nil {
			t.Fatal(err)
		}
		d.delete(t)
		d.gone(t)
		d.storeCalled(t)
	})
}

func TestACopyWhoseControlPlaneWentWithoutItIsLetGo(t *testing.T) {
	t.Parallel()
	t.Run("by the pass that finds the ControlPlane gone", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, false)
		pause(t, d.ns, doomedCP)
		cp := getControlPlane(t, d.ns, doomedCP)
		d.delete(t)
		releaseByHand(t, cp)
		d.gone(t)
		testenv.Eventually(t, func() error {
			if copied := d.copied(t); controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer) {
				return fmt.Errorf("the copy holds %v", copied.Finalizers)
			}
			return nil
		})
		d.noStoreCall(t)
	})
	t.Run("by the early return of a foreground deletion", func(t *testing.T) {
		t.Parallel()
		d := newDoomed(t, true)
		d.delete(t, client.PropagationPolicy(metav1.DeletePropagationForeground))
		cp := getControlPlane(t, d.ns, doomedCP)
		patch := client.MergeFrom(cp.DeepCopy())
		controllerutil.RemoveFinalizer(cp, lodiav1alpha1.DatastoreFinalizer)
		if err := k8s.Patch(t.Context(), cp, patch); err != nil {
			t.Fatal(err)
		}
		d.passes(t, d.reconciler(k8s), 1)
		if copied := d.copied(t); controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer) {
			t.Errorf("the copy holds %v, which keeps the ControlPlane in its foreground deletion", copied.Finalizers)
		}
		d.noStoreCall(t)
		releaseByHand(t, getControlPlane(t, d.ns, doomedCP))
	})
}
