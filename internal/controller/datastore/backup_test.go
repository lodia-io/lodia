// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/metrics"
	"go.lodia.io/lodia/internal/testenv"
)

const sourceName = "src"

type source struct {
	ns, credentials string
	uid             types.UID
	etcd            *kubernetes.Client
	keys            []byte
}

func (s *source) foundComplete(t *testing.T, version string) {
	t.Helper()
	patch := client.RawPatch(types.MergePatchType, []byte(`{"status":{"encryption":{"complete":"`+version+`"}}}`))
	if err := k8s.Status().Patch(t.Context(), getControlPlane(t, s.ns, sourceName), patch); err != nil {
		t.Fatal(err)
	}
}

func newSource(t *testing.T, before func(*source)) *source {
	t.Helper()
	s := &source{ns: namespace(t), credentials: namespace(t), etcd: runEtcd(t, nil)}
	create(t, credentials(s.credentials))
	createClass(t, fullClass(s.ns, s.credentials))
	if before != nil {
		before(s)
	}
	create(t, controlPlane(s.ns, sourceName, s.ns))
	s.uid = getControlPlane(t, s.ns, sourceName).UID
	waitEtcd(t, s.ns, sourceName, namesGeneration(1))
	keys := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: s.ns, Name: sourceName + "-encryption-config"}, keys); err != nil {
		t.Fatal(err)
	}
	s.keys = keys.Data[lodiav1alpha1.EncryptionConfigKey]
	s.foundComplete(t, keys.ResourceVersion)
	readyOn(t, s.ns, sourceName, 1)
	runMembers(t, s.ns, sourceName, true)
	return s
}

func runMembers(t *testing.T, ns, cp string, ready ...bool) {
	t.Helper()
	if err := druidtest.RunMembers(t.Context(), k8s, getEtcd(t, ns, cp), ready...); err != nil {
		t.Fatal(err)
	}
}

const operatorImage = "ghcr.io/lodia-io/lodia:test"

func backupReconciler(c client.Client) *datastore.BackupReconciler {
	return &datastore.BackupReconciler{Druid: newDruid(), Client: c, Reader: apiReader}
}

type jobsIn struct {
	client.Client
	ns string
}

func (c jobsIn) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, jobs := list.(*batchv1.JobList); jobs {
		opts = append(opts, client.InNamespace(c.ns))
	}
	return c.Client.List(ctx, list, opts...)
}

type readsJobsIn struct {
	client.Reader
	ns string
}

func (r readsJobsIn) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, jobs := list.(*batchv1.JobList); jobs {
		opts = append(opts, client.InNamespace(r.ns))
	}
	return r.Reader.List(ctx, list, opts...)
}

func (s *source) sampled(key types.NamespacedName, uid types.UID) (metrics.EtcdSample, bool) {
	if key != (types.NamespacedName{Namespace: s.ns, Name: sourceName}) || uid != s.uid {
		return metrics.EtcdSample{}, false
	}
	return metrics.EtcdSample{DBSize: new(int64(50 << 20))}, true
}

func (s *source) dial(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{Endpoints: s.etcd.Endpoints(), DialTimeout: 5 * time.Second})
}

func createBackup(t *testing.T, ns, name string, annotations map[string]string) *lodiav1alpha1.Backup {
	t.Helper()
	backup := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Annotations: annotations},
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

func readyIs(status metav1.ConditionStatus, reason, message string) func(*lodiav1alpha1.Backup) error {
	return func(backup *lodiav1alpha1.Backup) error {
		ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
		switch {
		case ready == nil:
			return errors.New("no Ready")
		case ready.Status != status || ready.Reason != reason || !strings.Contains(ready.Message, message):
			return fmt.Errorf("want Ready %s/%s with %q, got %s/%s %q", status, reason, message, ready.Status, ready.Reason, ready.Message)
		case ready.ObservedGeneration != backup.Generation:
			return fmt.Errorf("Ready describes generation %d of %d", ready.ObservedGeneration, backup.Generation)
		}
		return nil
	}
}

func task(uid types.UID) string { return "backup-" + string(uid) }

func namespaceUID(t *testing.T, name string) types.UID {
	t.Helper()
	ns := &corev1.Namespace{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: name}, ns); err != nil {
		t.Fatal(err)
	}
	return ns.UID
}

type podEnd struct {
	container string
	exit      int32
	message   string
}

func endJob(t *testing.T, job *batchv1.Job, end batchv1.JobConditionType, pods ...podEnd) {
	t.Helper()
	at := metav1.NewTime(time.Now().Truncate(time.Second))
	for i, p := range pods {
		phase := corev1.PodFailed
		if p.exit == 0 {
			phase = corev1.PodSucceeded
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%d", job.Name, i), Namespace: job.Namespace, Labels: map[string]string{batchv1.ControllerUidLabel: string(job.UID)}},
			Spec:       corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, NodeName: "node-1", Containers: []corev1.Container{{Name: p.container, Image: "etcd"}}},
		}
		create(t, pod)
		pod.Status = corev1.PodStatus{Phase: phase, ContainerStatuses: []corev1.ContainerStatus{{
			Name: p.container, Image: "etcd", ImageID: "etcd", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: p.exit, Reason: "Completed", Message: p.message}},
		}}}
		if err := k8s.Status().Update(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &batchv1.Job{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(job), current); err != nil {
			return err
		}
		started := cmp.Or(current.Status.StartTime, &at)
		current.Status = batchv1.JobStatus{StartTime: started, Conditions: []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastTransitionTime: at},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: at},
		}, CompletionTime: &at, Succeeded: 1}
		if end == batchv1.JobFailed {
			current.Status = batchv1.JobStatus{StartTime: started, Failed: int32(len(pods)), Conditions: []batchv1.JobCondition{
				{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded", LastTransitionTime: at},
				{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded", Message: "Job has reached the specified backoff limit", LastTransitionTime: at},
			}}
		}
		return k8s.Status().Update(t.Context(), current)
	}); err != nil {
		t.Fatal(err)
	}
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

func TestABackupSaysWhyItsFinalizerIsRefused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	created := createBackup(t, ns, "unheld", nil)
	writes := 0
	if _, err := reconcileBackup(backupReconciler(refusingNth{Client: cached, writes: &writes, nth: 1}), ns, created.Name); !errors.Is(err, errRefused) {
		t.Fatalf("the pass with the finalizer refused returned %v", err)
	}
	want := "the next step failed and is tried again: write the finalizers of Backup unheld: " + errRefused.Error()
	if err := readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, want)(getBackup(t, ns, created.Name)); err != nil {
		t.Fatal(err)
	}
}

func TestADeletedBackupWaitsForNothing(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	created, r := createBackup(t, ns, "let-go", nil), backupReconciler(cached)
	passes(t, r, ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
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

func druidsEtcd(cp *lodiav1alpha1.ControlPlane, owners ...metav1.OwnerReference) *druidv1alpha1.Etcd {
	return &druidv1alpha1.Etcd{
		ObjectMeta: metav1.ObjectMeta{Name: cp.Name + "-etcd", Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}, OwnerReferences: owners},
		Spec:       druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}},
	}
}

func eitherClass(t *testing.T, name string) map[string]*lodiav1alpha1.DatastoreClass {
	t.Helper()
	create(t, credentials(name))
	return map[string]*lodiav1alpha1.DatastoreClass{"without a store": newClass(name, "Retain"), "with a store": fullClass(name, name)}
}

func TestABackupThatCannotBeTaken(t *testing.T) {
	t.Parallel()
	answers := func(t *testing.T, ns, reason, message string) {
		t.Helper()
		createBackup(t, ns, "b", nil)
		backup := passes(t, backupReconciler(cached), ns, "b", readyIs(metav1.ConditionFalse, reason, message))
		if !reflect.DeepEqual(backup.Status, lodiav1alpha1.BackupStatus{Conditions: backup.Status.Conditions}) || len(backup.Status.Conditions) != 1 {
			t.Fatalf("the Backup says more than why it waits or cannot be taken: %+v", backup.Status)
		}
	}
	for _, name := range []string{"without a store", "with a store"} {
		t.Run("NoBackupStore, a class "+name, func(t *testing.T) {
			ns := namespace(t)
			createClass(t, eitherClass(t, ns)[name])
			create(t, controlPlane(ns, sourceName, ns))
			waitEtcd(t, ns, sourceName, namesGeneration(1))
			readyOn(t, ns, sourceName, 1)
			answers(t, ns, lodiav1alpha1.ReasonNoBackupStore, "Etcd src-etcd of ControlPlane src has no backup store")
			unmoved(t, backupReconciler(cached), ns, "b")
		})
	}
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
	t.Run("WaitingForDatastore, a foreign Etcd", func(t *testing.T) {
		ns := leftAlone(t)
		cp := controlPlane(ns, sourceName, ns)
		create(t, druidsEtcd(cp))
		create(t, cp)
		buildertest.TakeUp(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady)
		answers(t, ns, lodiav1alpha1.ReasonWaitingForDatastore, "ControlPlane src controls no Etcd src-etcd")
	})
}

func TestTheWatchesBringTheNextPass(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	runBackupReconciler(t, ns)
	createBackup(t, ns, "early", nil)
	awaitBackup(t, ns, "early", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
	cp := controlPlane(ns, sourceName, ns)
	create(t, cp)
	awaitBackup(t, ns, "early", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src is not written yet"))
	create(t, druidsEtcd(cp, *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))))
	awaitBackup(t, ns, "early", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "Etcd src-etcd of ControlPlane src has no backup store"))
}

type staleBackup struct {
	client.Reader
	backup *lodiav1alpha1.Backup
}

func (s staleBackup) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if backup, ok := obj.(*lodiav1alpha1.Backup); ok {
		s.backup.DeepCopyInto(backup)
		return nil
	}
	return s.Reader.Get(ctx, key, obj, opts...)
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

func TestBackupReadyWithoutAStoreToAnswerFor(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass(ns, "Retain"))
	unblock := blockCertificates(t, ns, "plain")
	create(t, controlPlane(ns, "plain", ns))
	waitBackupReady(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "this ControlPlane has no Etcd yet")
	unblock()
	waitBackupReady(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "Etcd plain-etcd has no backup store")

	var managers []string
	for _, entry := range getControlPlane(t, ns, "plain").ManagedFields {
		if entry.Subresource == "status" && strings.Contains(string(entry.FieldsV1.GetRawBytes()), `"k:{\"type\":\"BackupReady\"}"`) {
			managers = append(managers, entry.Manager)
		}
	}
	if !reflect.DeepEqual(managers, []string{datastore.BackupRehearsalFieldManager}) {
		t.Errorf("BackupReady is written by %v, want %s alone", managers, datastore.BackupRehearsalFieldManager)
	}
}

func runBackupReconciler(t *testing.T, ns string) {
	t.Helper()
	runIn(t, ns, func(mgr ctrl.Manager) error {
		return (&datastore.BackupReconciler{Druid: newDruid(), Client: mgr.GetClient(), Reader: mgr.GetAPIReader()}).SetupWithManager(mgr, 1)
	})
}

func awaitBackup(t *testing.T, ns, name string, check func(*lodiav1alpha1.Backup) error) *lodiav1alpha1.Backup {
	t.Helper()
	var backup *lodiav1alpha1.Backup
	testenv.Eventually(t, func() error {
		backup = getBackup(t, ns, name)
		return check(backup)
	})
	return backup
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

func moveStore(t *testing.T, ns, bucket, prefix string) {
	t.Helper()
	editClass(t, ns, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Backup.Store.Bucket, class.Spec.Backup.Store.Prefix = bucket, prefix
	})
	grantClass(t, ns, sourceName, ns)
	cachedEtcd(t, ns, func(etcd *druidv1alpha1.Etcd) error {
		if store := etcd.Spec.Backup.Store; *store.Container != bucket || !strings.HasPrefix(store.Prefix, prefix+"/") {
			return fmt.Errorf("the Etcd's store is %s/%s", *store.Container, store.Prefix)
		}
		return nil
	})
}

func cachedEtcd(t *testing.T, ns string, check func(*druidv1alpha1.Etcd) error) {
	t.Helper()
	testenv.Eventually(t, func() error {
		etcd := &druidv1alpha1.Etcd{}
		if err := cached.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: contract.EtcdName(sourceName)}, etcd); err != nil {
			return err
		}
		return check(etcd)
	})
}

type hiding struct {
	client.Reader
	name string
}

func (h hiding) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, secret := obj.(*corev1.Secret); secret && key.Name == h.name {
		return apierrors.NewNotFound(corev1.Resource("secrets"), key.Name)
	}
	return h.Reader.Get(ctx, key, obj, opts...)
}

type unlistedControlPlanes struct {
	client.Reader
}

var errUnlisted = errors.New("injected: the API server is down")

func (r unlistedControlPlanes) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
		return errUnlisted
	}
	return r.Reader.List(ctx, list, opts...)
}

type unreadableSecret struct {
	client.Reader
	name string
}

var errUnreadable = errors.New("injected: the Secret cannot be read")

func (r unreadableSecret) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == r.name {
		return errUnreadable
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

type uncachedSecret struct {
	client.Client
	name string
}

func (c uncachedSecret) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == c.name {
		return apierrors.NewNotFound(corev1.Resource("secrets"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type conflictOnce struct {
	client.Client
	name   string
	before func()
	done   *bool
}

func (c conflictOnce) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if obj.GetName() != c.name || *c.done {
		return c.Client.Patch(ctx, obj, patch, opts...)
	}
	*c.done = true
	if c.before != nil {
		c.before()
	}
	return apierrors.NewConflict(schema.GroupResource{}, c.name, errors.New("injected: the object changed"))
}

type missingControlPlanes struct {
	client.Client
}

func (c missingControlPlanes) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}
