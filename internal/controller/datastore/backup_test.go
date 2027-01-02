// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/testenv"
)

const sourceName = "src"

func backupReconciler(c client.Client) *datastore.BackupReconciler {
	return &datastore.BackupReconciler{Client: c, Reader: apiReader}
}

func createBackup(t *testing.T, ns, name string) *lodiav1alpha1.Backup {
	t.Helper()
	backup := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: sourceName}},
	}
	create(t, backup)
	return backup
}

func getBackup(t *testing.T, ns, name string) *lodiav1alpha1.Backup {
	t.Helper()
	backup := &lodiav1alpha1.Backup{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, backup); err != nil {
		t.Fatal(err)
	}
	return backup
}

func reconcileBackup(r *datastore.BackupReconciler, ns, name string) (reconcile.Result, error) {
	return r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}})
}

func passes(t *testing.T, r *datastore.BackupReconciler, ns, name string, check func(*lodiav1alpha1.Backup) error) *lodiav1alpha1.Backup {
	t.Helper()
	var backup *lodiav1alpha1.Backup
	testenv.Eventually(t, func() error {
		if _, err := reconcileBackup(r, ns, name); err != nil {
			return err
		}
		backup = getBackup(t, ns, name)
		return check(backup)
	})
	return backup
}

func notReady(reason, message string) func(*lodiav1alpha1.Backup) error {
	return func(backup *lodiav1alpha1.Backup) error {
		ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
		switch {
		case ready == nil:
			return errors.New("no Ready")
		case ready.Status != metav1.ConditionFalse || ready.Reason != reason || !strings.Contains(ready.Message, message):
			return fmt.Errorf("want Ready False/%s with %q, got %s/%s %q", reason, message, ready.Status, ready.Reason, ready.Message)
		case ready.ObservedGeneration != backup.Generation:
			return fmt.Errorf("Ready describes generation %d of %d", ready.ObservedGeneration, backup.Generation)
		}
		return nil
	}
}

func namespaceUID(t *testing.T, name string) types.UID {
	t.Helper()
	ns := &corev1.Namespace{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: name}, ns); err != nil {
		t.Fatal(err)
	}
	return ns.UID
}

type refusingNth struct {
	client.Client
	writes *int
	nth    int
}

var errRefused = errors.New("injected: the API server refused the write")

func (c refusingNth) refused() bool {
	*c.writes++
	return *c.writes == c.nth
}

func (c refusingNth) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if c.refused() {
		return errRefused
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c refusingNth) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if c.refused() {
		return errRefused
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func (c refusingNth) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if c.refused() {
		return errRefused
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c refusingNth) Status() client.SubResourceWriter {
	return refusingStatus{SubResourceWriter: c.Client.Status(), c: c}
}

type refusingStatus struct {
	client.SubResourceWriter
	c refusingNth
}

func (s refusingStatus) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if s.c.refused() {
		return errRefused
	}
	return s.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func TestABackupSaysWhyAWriteOfItIsRefused(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, backup string
		nth          int
		step         string
	}{
		{"its finalizer", "unheld", 1, "write the finalizers of Backup unheld: "},
		{"its first Ready", "unwritten", 2, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ns := namespace(t)
			created := createBackup(t, ns, c.backup)
			writes := 0
			if _, err := reconcileBackup(backupReconciler(refusingNth{Client: cached, writes: &writes, nth: c.nth}), ns, created.Name); !errors.Is(err, errRefused) {
				t.Errorf("the pass with %s refused returned %v", c.name, err)
			}
			want := "the next step failed and is tried again: " + c.step + errRefused.Error()
			if err := notReady(lodiav1alpha1.ReasonWaitingForDatastore, want)(getBackup(t, ns, created.Name)); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestABackupWhoseStatusWriteConflictsComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	created := createBackup(t, ns, "overtaken")
	var requests testenv.Requests
	result, err := reconcileBackup(backupReconciler(requests.Writes(testenv.Overtaken(k8s))), ns, created.Name)
	wantConflict(t, result, err)
	if sent := requests.Take(); len(sent) != 2 {
		t.Errorf("the pass sent %q, want its finalizer and one Ready, which is not written again as a failure", sent)
	}
}

func TestAPassFromAStaleBackupTakesNoFinalizerOfAnothers(t *testing.T) {
	t.Parallel()
	const anothers = "example.com/anothers"
	ns := namespace(t)
	created := createBackup(t, ns, "stale")
	before := created.DeepCopy()
	created.Finalizers = []string{anothers}
	if err := k8s.Patch(t.Context(), created, client.MergeFrom(before)); err != nil {
		t.Fatal(err)
	}
	r := backupReconciler(cached)
	r.Reader = interceptor.NewClient(k8s, interceptor.Funcs{Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
		before.DeepCopyInto(obj.(*lodiav1alpha1.Backup))
		return nil
	}})
	result, err := reconcileBackup(r, ns, created.Name)
	if got := getBackup(t, ns, created.Name).Finalizers; !slices.Contains(got, anothers) {
		t.Errorf("a pass from a stale Backup left the finalizers %v, want %s kept", got, anothers)
	}
	wantConflict(t, result, err)
}

var errUnanswered = errors.New("injected: the API server did not answer")

func unreadable(unread client.Object) client.Client {
	return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if reflect.TypeOf(obj) == reflect.TypeOf(unread) {
			return errUnanswered
		}
		return c.Get(ctx, key, obj, opts...)
	}})
}

func TestASourceThatCannotBeReadIsNoAnswer(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		unread client.Object
		says   string
	}{
		{"its ControlPlane", &lodiav1alpha1.ControlPlane{}, ""},
		{"its StatefulSet", &appsv1.StatefulSet{}, "read StatefulSet src-etcd: "},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ns := leftAlone(t)
			cp := controlPlane(ns, sourceName, ns)
			create(t, cp)
			create(t, standingEtcd(cp, *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))))
			createBackup(t, ns, "b")
			if _, err := reconcileBackup(backupReconciler(unreadable(c.unread)), ns, "b"); !errors.Is(err, errUnanswered) {
				t.Errorf("the pass that could not read %s returned %v", c.name, err)
			}
			want := "the next step failed and is tried again: " + c.says + errUnanswered.Error()
			if err := notReady(lodiav1alpha1.ReasonWaitingForDatastore, want)(getBackup(t, ns, "b")); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestADeletedBackupWaitsForNothing(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	created, r := createBackup(t, ns, "let-go"), backupReconciler(cached)
	passes(t, r, ns, created.Name, notReady(lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
	if err := k8s.Delete(t.Context(), created); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(getBackup(t, ns, created.Name), lodiav1alpha1.RestoreSourceFinalizer) {
		t.Fatal("the Backup held no finalizer")
	}
	writes := 0
	if _, err := reconcileBackup(backupReconciler(refusingNth{Client: cached, writes: &writes, nth: 1}), ns, created.Name); !errors.Is(err, errRefused) {
		t.Fatalf("the pass that could not take the finalizer off returned %v", err)
	}
	want := "the next step failed and is tried again: write the finalizers of Backup let-go: " + errRefused.Error()
	if ready := meta.FindStatusCondition(getBackup(t, ns, created.Name).Status.Conditions, lodiav1alpha1.ConditionReady); ready.Reason != lodiav1alpha1.ReasonControlPlaneNotFound || ready.Message != want {
		t.Fatalf("Ready is %+v, want %s with %q", ready, lodiav1alpha1.ReasonControlPlaneNotFound, want)
	}
	if _, err := reconcileBackup(r, ns, created.Name); err != nil {
		t.Fatal(err)
	}
	if err := gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(created), &lodiav1alpha1.Backup{})); err != nil {
		t.Fatal(err)
	}
}

func standingEtcd(cp *lodiav1alpha1.ControlPlane, owners ...metav1.OwnerReference) *appsv1.StatefulSet {
	etcd := plainSet(cp.Namespace, cp.Name+"-etcd", owners...)
	etcd.Labels = map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	return etcd
}

func eitherClass(name string) map[string]*lodiav1alpha1.DatastoreClass {
	return map[string]*lodiav1alpha1.DatastoreClass{"without a store": newClass(name, "Retain"), "with a store whose Secret is missing": fullClass(name)}
}

func TestABackupThatCannotBeTaken(t *testing.T) {
	t.Parallel()
	answers := func(t *testing.T, ns, reason, message string) {
		t.Helper()
		createBackup(t, ns, "b")
		backup := passes(t, backupReconciler(cached), ns, "b", notReady(reason, message))
		if !reflect.DeepEqual(backup.Status, lodiav1alpha1.BackupStatus{Conditions: backup.Status.Conditions}) || len(backup.Status.Conditions) != 1 {
			t.Fatalf("the Backup says more than why it waits or cannot be taken: %+v", backup.Status)
		}
	}
	for _, name := range []string{"without a store", "with a store whose Secret is missing"} {
		t.Run("NoBackupStore, a class "+name, func(t *testing.T) {
			ns := namespace(t)
			createClass(t, eitherClass(ns)[name])
			create(t, controlPlane(ns, sourceName, ns))
			waitEtcd(t, ns, sourceName, namesGeneration(1))
			readyOn(t, ns, sourceName)
			answers(t, ns, lodiav1alpha1.ReasonNoBackupStore, "StatefulSet src-etcd of ControlPlane src has no backup store")
			unmoved(t, backupReconciler(cached), ns, "b")
		})
	}
	t.Run("NoBackupStore, and then no source", func(t *testing.T) {
		ns := leftAlone(t)
		cp := controlPlane(ns, sourceName, ns)
		create(t, cp)
		create(t, standingEtcd(cp, *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))))
		answers(t, ns, lodiav1alpha1.ReasonNoBackupStore, "StatefulSet src-etcd of ControlPlane src has no backup store")
		if err := k8s.Delete(t.Context(), cp); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error {
			return gone(cached.Get(t.Context(), client.ObjectKeyFromObject(cp), &lodiav1alpha1.ControlPlane{}))
		})
		unmoved(t, backupReconciler(cached), ns, "b")
	})
	t.Run("ControlPlaneNotFound, absent", func(t *testing.T) {
		answers(t, namespace(t), lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src")
	})
	t.Run("WaitingForDatastore", func(t *testing.T) {
		ns := namespace(t)
		createClass(t, newClass(ns, "Retain"))
		blockCertificates(t, ns, sourceName)
		create(t, controlPlane(ns, sourceName, ns))
		answers(t, ns, lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src is False (WaitingForCertificates)")
	})
	t.Run("WaitingForDatastore, being deleted", func(t *testing.T) {
		ns := leftAlone(t)
		cp := controlPlane(ns, sourceName, ns)
		cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
		create(t, cp)
		if err := k8s.Delete(t.Context(), cp); err != nil {
			t.Fatal(err)
		}
		answers(t, ns, lodiav1alpha1.ReasonWaitingForDatastore, "ControlPlane src is being deleted")
	})
	t.Run("WaitingForDatastore, paused", func(t *testing.T) {
		ns := leftAlone(t)
		create(t, controlPlane(ns, sourceName, ns))
		setPaused(t, ns, sourceName, true)
		answers(t, ns, lodiav1alpha1.ReasonWaitingForDatastore, "ControlPlane src is paused")
	})
	t.Run("WaitingForDatastore, an older generation", func(t *testing.T) {
		ns := leftAlone(t)
		cp := controlPlane(ns, sourceName, ns)
		cp.Spec.Paused = new(true)
		create(t, cp)
		buildertest.TakeUp(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady)
		setPaused(t, ns, sourceName, false)
		answers(t, ns, lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src does not cover its last edit yet")
	})
	t.Run("WaitingForDatastore, a foreign StatefulSet", func(t *testing.T) {
		ns := leftAlone(t)
		cp := controlPlane(ns, sourceName, ns)
		create(t, standingEtcd(cp))
		create(t, cp)
		buildertest.TakeUp(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady)
		answers(t, ns, lodiav1alpha1.ReasonWaitingForDatastore, "ControlPlane src controls no StatefulSet src-etcd")
	})
}

func TestTheWatchesBringTheNextPass(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	runBackupReconciler(t, ns)
	createBackup(t, ns, "early")
	awaitBackup(t, ns, "early", notReady(lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
	cp := controlPlane(ns, sourceName, ns)
	create(t, cp)
	awaitBackup(t, ns, "early", notReady(lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src is not written yet"))
	create(t, standingEtcd(cp, *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))))
	awaitBackup(t, ns, "early", notReady(lodiav1alpha1.ReasonNoBackupStore, "StatefulSet src-etcd of ControlPlane src has no backup store"))
}

func unmoved(t *testing.T, r *datastore.BackupReconciler, ns, name string) {
	t.Helper()
	before := getBackup(t, ns, name)
	for range 3 {
		if _, err := reconcileBackup(r, ns, name); err != nil {
			t.Fatal(err)
		}
	}
	if after := getBackup(t, ns, name); after.ResourceVersion != before.ResourceVersion {
		t.Fatalf("a final Backup moved: %+v", after.Status)
	}
}

func waitBackupReady(t *testing.T, ns, name string, status metav1.ConditionStatus, reason, message string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		cp := getControlPlane(t, ns, name)
		condition := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionBackupReady)
		switch {
		case condition == nil:
			return errors.New("no BackupReady")
		case condition.Status != status || condition.Reason != reason || !strings.Contains(condition.Message, message):
			return fmt.Errorf("want BackupReady %s/%s with %q, got %s/%s %q", status, reason, message, condition.Status, condition.Reason, condition.Message)
		case condition.ObservedGeneration != cp.Generation:
			return fmt.Errorf("observedGeneration %d, generation %d", condition.ObservedGeneration, cp.Generation)
		}
		return nil
	})
}

func TestBackupReadyFollowsTheStatefulSetAsItComesAndGoes(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "plain", "")
	create(t, cp)
	runIn(t, ns, func(mgr ctrl.Manager) error {
		return (&datastore.BackupRehearsalReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr, 1)
	})
	waitBackupReady(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "this ControlPlane has no StatefulSet plain-etcd yet")
	runsEtcd(t, k8s, cp, spaceQuota)
	waitBackupReady(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "StatefulSet plain-etcd has no backup store")

	var managers []string
	for _, entry := range getControlPlane(t, ns, "plain").ManagedFields {
		if entry.Subresource == "status" && strings.Contains(string(entry.FieldsV1.GetRawBytes()), `"k:{\"type\":\"BackupReady\"}"`) {
			managers = append(managers, entry.Manager)
		}
	}
	if !reflect.DeepEqual(managers, []string{datastore.BackupRehearsalFieldManager}) {
		t.Errorf("BackupReady is written by %v, want %s alone", managers, datastore.BackupRehearsalFieldManager)
	}

	if err := k8s.Delete(t.Context(), &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "plain-etcd"}}); err != nil {
		t.Fatal(err)
	}
	waitBackupReady(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "this ControlPlane has no StatefulSet plain-etcd yet")
}

func runBackupReconciler(t *testing.T, ns string) {
	t.Helper()
	runIn(t, ns, func(mgr ctrl.Manager) error {
		return (&datastore.BackupReconciler{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()}).SetupWithManager(mgr, 1)
	})
}

func awaitBackup(t *testing.T, ns, name string, check func(*lodiav1alpha1.Backup) error) {
	t.Helper()
	testenv.Eventually(t, func() error { return check(getBackup(t, ns, name)) })
}

func editClass(t *testing.T, name string, edit func(*lodiav1alpha1.DatastoreClass)) {
	t.Helper()
	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: name}, class); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(class.DeepCopy())
	edit(class)
	if err := k8s.Patch(t.Context(), class, patch); err != nil {
		t.Fatal(err)
	}
}
