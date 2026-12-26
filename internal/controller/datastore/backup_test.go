// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/metrics"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/testetcd"
)

const sourceName = "src"

type source struct {
	ns, credentials string
	uid             types.UID
	etcd            *kubernetes.Client
	keys            []byte
}

func newSource(t *testing.T, etcd *testetcd.Config, before func(*source)) *source {
	t.Helper()
	s := &source{ns: namespace(t), credentials: namespace(t), etcd: runEtcd(t, etcd)}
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

func createLease(t *testing.T, ns, name, holder string) {
	t.Helper()
	create(t, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: coordinationv1.LeaseSpec{HolderIdentity: new(holder)}})
}

func setLease(t *testing.T, ns, name string, holder int64) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		lease := &coordinationv1.Lease{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, lease); err != nil {
			return err
		}
		lease.Spec.HolderIdentity = new(strconv.FormatInt(holder, 10))
		return k8s.Update(t.Context(), lease)
	}); err != nil {
		t.Fatal(err)
	}
}

const operatorImage = "ghcr.io/lodia-io/lodia:test"

func (s *source) reconciler(c client.Client) *datastore.BackupReconciler {
	return &datastore.BackupReconciler{
		Druid: newDruid(), Client: jobsIn{Client: c, ns: s.ns}, Reader: readsJobsIn{Reader: apiReader, ns: s.ns}, EtcdClient: s.dial, Clock: clock.RealClock{}, Store: managerStore,
		Places: &rehearsal.Places{Max: 5}, OperatorImage: operatorImage, Sample: s.sampled,
	}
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

func (s *source) sealKey(t *testing.T, uid types.UID) *mvccpb.KeyValue {
	t.Helper()
	response, err := s.etcd.Client.Get(t.Context(), contract.BackupSealKey(uid))
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) == 0 {
		return nil
	}
	return response.Kvs[0]
}

func (s *source) sealKeys(t *testing.T) int64 {
	t.Helper()
	response, err := s.etcd.Client.Get(t.Context(), "/lodia.io/backups/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	return response.Count
}

func (s *source) runTasks(t *testing.T) {
	t.Helper()
	tasks := &druidv1alpha1.EtcdOpsTaskList{}
	if err := k8s.List(t.Context(), tasks, client.InNamespace(s.ns)); err != nil {
		t.Fatal(err)
	}
	for i := range tasks.Items {
		if tasks.Items[i].Status.State == nil {
			finishFlush(t, s.ns, tasks.Items[i].Name, druidv1alpha1.TaskStateSucceeded, time.Now())
		}
	}
	jobs := &batchv1.JobList{}
	if err := k8s.List(t.Context(), jobs, client.InNamespace(s.ns), client.MatchingLabels{"lodia.io/rehearsal": "restore"}); err != nil {
		t.Fatal(err)
	}
	for i := range jobs.Items {
		if job := &jobs.Items[i]; !ptr.Deref(job.Spec.Suspend, false) && len(job.Status.Conditions) == 0 && job.DeletionTimestamp.IsZero() {
			endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "the mark came back at revision 9; the restore's cleanup deletes 0 keys"})
		}
	}
	copies := &druidv1alpha1.EtcdCopyBackupsTaskList{}
	if err := k8s.List(t.Context(), copies, client.InNamespace(s.ns)); err != nil {
		t.Fatal(err)
	}
	for i := range copies.Items {
		if len(copies.Items[i].Status.Conditions) == 0 {
			finishCopy(t, s.ns, copies.Items[i].Name, druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
		}
	}
}

func finishFlush(t *testing.T, ns, name string, state druidv1alpha1.TaskState, at time.Time) {
	t.Helper()
	testenv.Eventually(t, func() error {
		err := druidtest.FinishSnapshot(t.Context(), k8s, ns, name, state, at)
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		return err
	})
}

func finishCopy(t *testing.T, ns, name string, conditionType druidv1alpha1.ConditionType, message string) {
	t.Helper()
	if err := druidtest.FinishCopy(t.Context(), k8s, ns, name, conditionType, message, time.Now()); err != nil {
		t.Fatal(err)
	}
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

func getFlush(t *testing.T, ns string, uid types.UID) *druidv1alpha1.EtcdOpsTask {
	t.Helper()
	flush := &druidv1alpha1.EtcdOpsTask{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: task(uid)}, flush); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		t.Fatal(err)
	}
	return flush
}

func getCopyTask(t *testing.T, ns string, uid types.UID) *druidv1alpha1.EtcdCopyBackupsTask {
	t.Helper()
	copyTask := &druidv1alpha1.EtcdCopyBackupsTask{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: task(uid)}, copyTask); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		t.Fatal(err)
	}
	return copyTask
}

func ownedByBackup(t *testing.T, obj client.Object, backup *lodiav1alpha1.Backup) {
	t.Helper()
	want := []metav1.OwnerReference{{APIVersion: "lodia.io/v1alpha1", Kind: "Backup", Name: backup.Name, UID: backup.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}
	if !reflect.DeepEqual(obj.GetOwnerReferences(), want) {
		t.Errorf("%s has ownerReferences %+v, want %+v", obj.GetName(), obj.GetOwnerReferences(), want)
	}
	if want := map[string]string{lodiav1alpha1.ControlPlaneLabel: sourceName}; !reflect.DeepEqual(obj.GetLabels(), want) {
		t.Errorf("%s has labels %v, want %v", obj.GetName(), obj.GetLabels(), want)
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

func sealed(backup *lodiav1alpha1.Backup) error {
	err := k8s.Get(context.Background(), client.ObjectKey{Namespace: backup.Namespace, Name: task(backup.UID)}, &druidv1alpha1.EtcdOpsTask{})
	if apierrors.IsNotFound(err) {
		return errors.New("no EtcdOpsTask yet")
	}
	return err
}

func (s *source) toCopy(t *testing.T, r *datastore.BackupReconciler) *lodiav1alpha1.Backup {
	t.Helper()
	createBackup(t, s.ns, "b", nil)
	backup := passes(t, r, s.ns, "b", sealed)
	finishFlush(t, s.ns, task(backup.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	return passes(t, r, s.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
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

func getJob(t *testing.T, ns string, uid types.UID) *batchv1.Job {
	t.Helper()
	job := &batchv1.Job{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: task(uid)}, job); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		t.Fatal(err)
	}
	return job
}

func TestABackupIsSealedCopiedAndRestoredByAJob(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	created := createBackup(t, src.ns, "before-upgrade", nil)
	cp := getControlPlane(t, src.ns, sourceName)
	etcd := getEtcd(t, src.ns, sourceName)

	started := passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src"))
	prefix := "prod/" + string(namespaceUID(t, src.ns)) + "/backups/" + string(created.UID)
	if want := (lodiav1alpha1.BackupStatus{
		Conditions:        started.Status.Conditions,
		SourceRef:         lodiav1alpha1.UIDReference{Name: sourceName, UID: cp.UID},
		KubernetesVersion: "v1.38.1",
		Networking:        cp.Spec.Networking,
		Snapshots: lodiav1alpha1.BackupSnapshotLocation{
			SnapshotLocation: lodiav1alpha1.SnapshotLocation{Provider: "S3", Endpoint: "https://s3.example.test", Bucket: "lodia-backups", Prefix: prefix, DatastoreClassName: etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation]},
			FromSecret:       &lodiav1alpha1.StoreSecretFields{Region: new("eu-central-1")},
		},
		QuotaBackendBytes: etcd.Spec.Etcd.Quota,
		StartTime:         started.Status.StartTime,
	}); started.Status.StartTime == nil || !equality.Semantic.DeepEqual(started.Status, want) {
		t.Fatalf("the started status is\n%+v\nwant\n%+v", started.Status, want)
	}
	if key := src.sealKey(t, created.UID); key != nil || getFlush(t, src.ns, created.UID) != nil {
		t.Fatalf("the first pass sealed or flushed: key %v", key)
	}

	passes(t, r, src.ns, created.Name, sealed)
	key := src.sealKey(t, created.UID)
	if key == nil || string(key.GetValue()) != string(created.UID) {
		t.Fatalf("the seal key is %v, want the Backup's UID", key)
	}
	revision := key.GetCreateRevision()
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting,
		fmt.Sprintf("the seal is in src's etcd; EtcdOpsTask %s, which asks for a full snapshot, is not admitted yet", task(created.UID))))
	flush := getFlush(t, src.ns, created.UID)
	if want := (druidv1alpha1.EtcdOpsTaskSpec{
		Config:                  druidv1alpha1.EtcdOpsTaskConfig{OnDemandSnapshot: &druidv1alpha1.OnDemandSnapshotConfig{Type: druidv1alpha1.OnDemandSnapshotTypeFull, TimeoutSecondsDelta: new(int32(60)), TimeoutSecondsFull: new(int32(900))}},
		TTLSecondsAfterFinished: new(int32(3600)),
		EtcdName:                new("src-etcd"),
	}); !reflect.DeepEqual(flush.Spec, want) {
		t.Errorf("the EtcdOpsTask's spec is %+v, want %+v", flush.Spec, want)
	}
	ownedByBackup(t, flush, created)
	if err := druidtest.StartSnapshot(t.Context(), k8s, src.ns, flush.Name, time.Now()); err != nil {
		t.Fatal(err)
	}
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "is InProgress"))
	if getCopyTask(t, src.ns, created.UID) != nil {
		t.Fatal("a snapshot task in progress let the copy start")
	}

	finishFlush(t, src.ns, flush.Name, druidv1alpha1.TaskStateSucceeded, time.Now())
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying,
		fmt.Sprintf("EtcdCopyBackupsTask %s copies the newest snapshots of src to lodia-backups/%s", task(created.UID), prefix)))
	copyTask := getCopyTask(t, src.ns, created.UID)
	store := etcd.Spec.Backup.Store
	target := store.DeepCopy()
	target.Prefix = prefix
	if want := (druidv1alpha1.EtcdCopyBackupsTaskSpec{
		SourceStore: *store, TargetStore: *target, MaxBackups: new(uint32(1)),
		PodLabels: map[string]string{"lodia.io/control-plane": "src", "app.kubernetes.io/name": "etcd-copy"},
	}); !reflect.DeepEqual(copyTask.Spec, want) {
		t.Errorf("the EtcdCopyBackupsTask's spec is %+v, want %+v", copyTask.Spec, want)
	}
	ownedByBackup(t, copyTask, created)
	if src.sealKey(t, created.UID).GetModRevision() != revision {
		t.Fatal("the seal was written again")
	}

	finishCopy(t, src.ns, task(created.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing,
		fmt.Sprintf("Job %s restores the copy at lodia-backups/%s, and waits for the Job controller to start it", task(created.UID), prefix)))
	keys := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: "before-upgrade.encryption-config"}, keys); err != nil {
		t.Fatal(err)
	}
	if keys.Type != corev1.SecretTypeOpaque || keys.Immutable == nil || !*keys.Immutable || !reflect.DeepEqual(keys.Data, map[string][]byte{"encryption-config.yaml": src.keys}) {
		t.Errorf("the Backup's keys are type %s, immutable %v, data %q; want an immutable Opaque Secret with the source's configuration", keys.Type, keys.Immutable, keys.Data)
	}
	if !reflect.DeepEqual(keys.Finalizers, []string{lodiav1alpha1.RestoreSourceFinalizer}) {
		t.Errorf("the Backup's keys have finalizers %v, want %s", keys.Finalizers, lodiav1alpha1.RestoreSourceFinalizer)
	}
	ownedByBackup(t, keys, created)
	job := getJob(t, src.ns, created.UID)
	if job == nil || ptr.Deref(job.Spec.Suspend, true) || !metav1.IsControlledBy(job, created) {
		t.Fatalf("the Job is %+v, want one resumed and controlled by the Backup", job)
	}
	pod := job.Spec.Template.Spec
	if want := []string{"/rehearsal/lodia", "rehearse", "check", "--data=/rehearsal/data", "--quota=" + strconv.FormatInt(etcd.Spec.Etcd.Quota.Value(), 10),
		"--mark-key=/lodia.io/backups/" + string(created.UID), "--mark-value=" + string(created.UID), "--restore-cleanup"}; !reflect.DeepEqual(pod.Containers[0].Command, want) {
		t.Errorf("the Job checks with %v, want %v", pod.Containers[0].Command, want)
	}
	if fetch := pod.InitContainers[1].Command; !slices.Contains(fetch, "--store-prefix="+prefix) || !slices.Contains(fetch, "--store-container=lodia-backups") {
		t.Errorf("the Job fetches with %v, want the copy's place %s", fetch, prefix)
	}
	if image := pod.InitContainers[0].Image; image != operatorImage {
		t.Errorf("the Job installs from %s, want the operator's %s", image, operatorImage)
	}
	if disk := pod.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage]; disk.Value() != 50<<20 {
		t.Errorf("the Job asks for %s of disk, want the sampled 50Mi", disk.String())
	}

	endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "the mark came back at revision 412; the restore's cleanup deletes 7 keys"})
	completed := passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted,
		fmt.Sprintf("copied to lodia-backups/%s, and restored by Job %s: the mark came back at revision 412; the restore's cleanup deletes 7 keys", prefix, task(created.UID))))
	if completed.Status.CompletionTime == nil || completed.Status.StartTime.Time != started.Status.StartTime.Time || !equality.Semantic.DeepEqual(completed.Status.QuotaBackendBytes, etcd.Spec.Etcd.Quota) {
		t.Errorf("the completed status lost a recorded field: %+v", completed.Status)
	}
	if answered := getJob(t, src.ns, created.UID); answered == nil || answered.Annotations["lodia.io/rehearsal-answer"] != "proven" {
		t.Errorf("the Job's answer is %v, want proven", answered)
	}

	done := passes(t, r, src.ns, created.Name, func(b *lodiav1alpha1.Backup) error {
		if b.Annotations[lodiav1alpha1.SealedUIDAnnotation] != string(b.UID) {
			return fmt.Errorf("annotations %v", b.Annotations)
		}
		if getFlush(t, src.ns, b.UID) != nil || getCopyTask(t, src.ns, b.UID) != nil || getJob(t, src.ns, b.UID) != nil {
			return errors.New("a task or the Job of the Backup is left")
		}
		return nil
	})
	consistently(t, func() error {
		if _, err := reconcileBackup(r, src.ns, created.Name); err != nil {
			return err
		}
		if again := getBackup(t, src.ns, created.Name); again.ResourceVersion != done.ResourceVersion {
			return fmt.Errorf("a pass of a sealed Backup moved it from resourceVersion %s to %s", done.ResourceVersion, again.ResourceVersion)
		}
		return nil
	})
}

func TestASnapshotTaskThatFailsIsSentAgainLaterEachTime(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	now := clocktesting.NewFakePassiveClock(time.Now())
	r := src.reconciler(cached)
	r.Clock = now
	for _, state := range []druidv1alpha1.TaskState{druidv1alpha1.TaskStateFailed, druidv1alpha1.TaskStateRejected} {
		t.Run(string(state), func(t *testing.T) {
			name := strings.ToLower(string(state))
			created := createBackup(t, src.ns, name, nil)
			backup := passes(t, r, src.ns, name, func(*lodiav1alpha1.Backup) error {
				if getFlush(t, src.ns, created.UID) == nil {
					return errors.New("no EtcdOpsTask yet")
				}
				return nil
			})
			started := backup.Status.StartTime.Time
			flush := getFlush(t, src.ns, created.UID)
			for _, round := range []struct{ finished, interval time.Duration }{{10 * time.Minute, 10 * time.Minute}, {3 * time.Hour, time.Hour}} {
				finished := started.Add(round.finished)
				next := finished.Add(round.interval)
				finishFlush(t, src.ns, flush.Name, state, finished)
				now.SetTime(next.Add(-time.Second))
				passes(t, r, src.ns, name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, fmt.Sprintf("EtcdOpsTask %s, which asks for a full snapshot, is %s at %s; the next goes at %s",
					flush.Name, state, finished.UTC().Format(time.RFC3339), next.UTC().Format(time.RFC3339))))
				for range 3 {
					result, err := reconcileBackup(r, src.ns, name)
					if err != nil || result.RequeueAfter != time.Second {
						t.Fatalf("a pass a second before the next flush returned %+v, %v; want a requeue in 1s", result, err)
					}
					if again := getFlush(t, src.ns, created.UID); again == nil || again.UID != flush.UID {
						t.Fatalf("the %s EtcdOpsTask, finished at %s, was replaced before %s", state, finished, next)
					}
				}
				now.SetTime(next)
				passes(t, r, src.ns, name, func(*lodiav1alpha1.Backup) error {
					if again := getFlush(t, src.ns, created.UID); again == nil || again.UID == flush.UID {
						return fmt.Errorf("no EtcdOpsTask at %s after the %s one", next, state)
					}
					return nil
				})
				flush = getFlush(t, src.ns, created.UID)
			}
			if getCopyTask(t, src.ns, created.UID) != nil {
				t.Fatalf("a snapshot task that ended %s let the copy start", state)
			}
		})
	}
}

func TestAFinishedFlushReplacedBeforeItsDeleteStays(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	now := clocktesting.NewFakePassiveClock(time.Now())
	r := src.reconciler(cached)
	r.Clock = now
	created := createBackup(t, src.ns, "replaced", nil)
	backup := passes(t, r, src.ns, created.Name, func(*lodiav1alpha1.Backup) error {
		if getFlush(t, src.ns, created.UID) == nil {
			return errors.New("no EtcdOpsTask yet")
		}
		return nil
	})
	finished := backup.Status.StartTime.Add(10 * time.Minute)
	finishFlush(t, src.ns, task(created.UID), druidv1alpha1.TaskStateFailed, finished)
	now.SetTime(finished.Add(10 * time.Minute))
	racing := &replacing{WithWatch: k8s, t: t, kind: &druidv1alpha1.EtcdOpsTask{}}
	racer := *r
	racer.Client = racing
	if _, err := reconcileBackup(&racer, src.ns, created.Name); !apierrors.IsConflict(err) {
		t.Fatalf("a pass whose finished EtcdOpsTask was replaced before its delete returned %v, want a conflict", err)
	}
	if racing.replaced == "" {
		t.Fatal("the pass deleted no EtcdOpsTask")
	}
	if again := getFlush(t, src.ns, created.UID); again == nil || again.UID != racing.replaced || !again.DeletionTimestamp.IsZero() {
		t.Fatalf("the EtcdOpsTask that replaced the finished one is %+v, want %s kept", again, racing.replaced)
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

func TestAWriteRefusedAtAnyStep(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	writes := seal(t, src, "refused-none", 0)
	if writes < 10 {
		t.Fatalf("a Backup took %d writes", writes)
	}
	for nth := 1; nth <= writes; nth++ {
		t.Run(strconv.Itoa(nth), func(t *testing.T) {
			seal(t, src, "refused-"+strconv.Itoa(nth), nth)
		})
	}
}

func seal(t *testing.T, src *source, name string, nth int) int {
	t.Helper()
	writes := 0
	r := src.reconciler(refusingNth{Client: cached, writes: &writes, nth: nth})
	created := createBackup(t, src.ns, name, nil)
	var revision int64
	copies := map[types.UID]bool{}
	for pass := 1; ; pass++ {
		if pass > 100 {
			t.Fatal("the Backup was not sealed in 100 passes")
		}
		src.runTasks(t)
		previous := writes
		_, err := reconcileBackup(r, src.ns, name)
		refused := previous < nth && nth <= writes
		if err != nil && !refused {
			t.Fatalf("pass %d failed though it refused no write: %v", pass, err)
		}
		if err == nil && refused {
			t.Fatalf("pass %d refused write %d and returned no error", pass, nth)
		}
		if _, err := src.etcd.Put(t.Context(), "/registry/written-meanwhile", strconv.Itoa(pass)); err != nil {
			t.Fatal(err)
		}
		backup := getBackup(t, src.ns, name)
		if key := src.sealKey(t, created.UID); key != nil {
			if revision == 0 {
				revision = key.GetCreateRevision()
			}
			if key.GetCreateRevision() != revision || key.GetModRevision() != revision {
				t.Fatalf("after pass %d the seal key was created at %d and written at %d, first created at %d", pass, key.GetCreateRevision(), key.GetModRevision(), revision)
			}
		}
		if copyTask := getCopyTask(t, src.ns, created.UID); copyTask != nil {
			copies[copyTask.UID] = true
		}
		if len(copies) > 1 {
			t.Fatalf("after pass %d the Backup had %d copy tasks", pass, len(copies))
		}
		if readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "restored by Job")(backup) == nil && backup.Annotations[lodiav1alpha1.SealedUIDAnnotation] == string(created.UID) &&
			getFlush(t, src.ns, created.UID) == nil && getCopyTask(t, src.ns, created.UID) == nil && getJob(t, src.ns, created.UID) == nil {
			if len(copies) != 1 || backup.Status.CompletionTime == nil {
				t.Fatalf("sealed with %d copy tasks: %+v", len(copies), backup.Status)
			}
			return writes
		}
		if err == nil {
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func TestTheMarkIsWrittenAfterTheSourceIsGone(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	created := createBackup(t, src.ns, "marked-late", nil)
	passes(t, r, src.ns, created.Name, func(b *lodiav1alpha1.Backup) error {
		src.runTasks(t)
		return readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "")(b)
	})
	writes := 0
	refusing := src.reconciler(refusingNth{Client: cached, writes: &writes, nth: 1})
	if _, err := reconcileBackup(refusing, src.ns, created.Name); !errors.Is(err, errRefused) {
		t.Fatalf("the pass with the mark refused returned %v", err)
	}
	b := getBackup(t, src.ns, created.Name)
	if b.Annotations[lodiav1alpha1.SealedUIDAnnotation] != "" {
		t.Fatalf("the refused mark is there: %v", b.Annotations)
	}
	if err := readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "restored by Job")(b); err != nil {
		t.Fatalf("the refused mark took what the rehearsal said: %v", err)
	}
	if getFlush(t, src.ns, created.UID) == nil || getCopyTask(t, src.ns, created.UID) == nil {
		t.Fatal("the tasks were deleted before the mark")
	}

	if err := k8s.Delete(t.Context(), getControlPlane(t, src.ns, sourceName)); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: sourceName}, &lodiav1alpha1.ControlPlane{}))
	})
	passes(t, r, src.ns, created.Name, func(b *lodiav1alpha1.Backup) error {
		if err := readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "")(b); err != nil {
			return err
		}
		if b.Annotations[lodiav1alpha1.SealedUIDAnnotation] != string(b.UID) {
			return fmt.Errorf("annotations %v", b.Annotations)
		}
		return nil
	})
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

func TestAPassFromAStaleBackupDropsNoRecordedField(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	created := createBackup(t, src.ns, "stale", nil)
	before := getBackup(t, src.ns, created.Name)
	backup := passes(t, r, src.ns, created.Name, sealed)

	r.Reader = staleBackup{Reader: apiReader, backup: before}
	result, err := reconcileBackup(r, src.ns, created.Name)
	if err != nil || result.RequeueAfter != consistency.Stale {
		t.Fatalf("a pass from a stale Backup returned %+v, %v; want a requeue after %s", result, err, consistency.Stale)
	}
	after := getBackup(t, src.ns, created.Name)
	if !reflect.DeepEqual(after.Status, backup.Status) {
		t.Fatalf("a pass from a stale Backup changed its status from\n%+v\nto\n%+v", backup.Status, after.Status)
	}
}

func TestABackupThatCannotBeTaken(t *testing.T) {
	t.Parallel()
	t.Run("NoBackupStore", func(t *testing.T) {
		ns := namespace(t)
		createClass(t, newClass(ns, "Retain"))
		create(t, controlPlane(ns, sourceName, ns))
		waitEtcd(t, ns, sourceName, namesGeneration(1))
		readyOn(t, ns, sourceName, 1)
		finalBackup(t, ns, (&source{ns: ns}).reconciler(cached), readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "the ControlPlane's class "+ns+" has no backup store"))
	})
	t.Run("ControlPlaneNotFound, absent", func(t *testing.T) {
		ns := namespace(t)
		r := (&source{ns: ns}).reconciler(cached)
		createBackup(t, ns, "b", nil)
		passes(t, r, ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
		if getBackup(t, ns, "b").Status.StartTime != nil {
			t.Fatal("a Backup of no ControlPlane started")
		}
	})
	t.Run("ControlPlaneNotFound, replaced", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		createBackup(t, src.ns, "b", nil)
		started := passes(t, r, src.ns, "b", sealed)
		if err := k8s.Delete(t.Context(), getControlPlane(t, src.ns, sourceName)); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error {
			return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: sourceName}, &lodiav1alpha1.ControlPlane{}))
		})
		create(t, controlPlane(src.ns, sourceName, src.ns))
		replacement := getControlPlane(t, src.ns, sourceName)
		testenv.Eventually(t, func() error {
			cp := &lodiav1alpha1.ControlPlane{}
			if err := cached.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: sourceName}, cp); err != nil {
				return err
			}
			if cp.UID != replacement.UID {
				return errors.New("the cache does not show the replacement yet")
			}
			return nil
		})
		later(r, 0).SetTime(started.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound,
			fmt.Sprintf("ControlPlane src has UID %s, not %s, which this Backup started from", replacement.UID, started.Status.SourceRef.UID)))
		unmoved(t, r, src.ns, "b")
	})
	t.Run("WaitingForDatastore", func(t *testing.T) {
		ns, credentialsNamespace := namespace(t), namespace(t)
		create(t, credentials(credentialsNamespace))
		createClass(t, fullClass(ns, credentialsNamespace))
		create(t, controlPlane(ns, sourceName, ns))
		r := (&source{ns: ns}).reconciler(cached)
		createBackup(t, ns, "b", nil)
		passes(t, r, ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src is False (Provisioning)"))
		if getBackup(t, ns, "b").Status.StartTime != nil {
			t.Fatal("a Backup of a ControlPlane without a ready etcd started")
		}
	})
	t.Run("WaitingForDatastore, after the start", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		created := createBackup(t, src.ns, "b", nil)
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src"))
		pause(t, src.ns, sourceName)
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src is True (Ready) for generation "))
		if src.sealKey(t, created.UID) != nil || getFlush(t, src.ns, created.UID) != nil {
			t.Fatal("a Backup was sealed while DatastoreReady describes an older generation")
		}
	})
	t.Run("WaitingForDatastore, an older generation", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		pause(t, src.ns, sourceName)
		cp := getControlPlane(t, src.ns, sourceName)
		ready := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if ready.Status != metav1.ConditionTrue || ready.ObservedGeneration == cp.Generation {
			t.Fatalf("DatastoreReady is %s for generation %d of %d", ready.Status, ready.ObservedGeneration, cp.Generation)
		}
		created := createBackup(t, src.ns, "b", nil)
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("DatastoreReady of src is True (Ready) for generation %d", ready.ObservedGeneration)))
		if getBackup(t, src.ns, "b").Status.StartTime != nil || src.sealKey(t, created.UID) != nil {
			t.Fatal("a Backup of a ControlPlane whose DatastoreReady describes an older generation started")
		}
	})
	t.Run("WaitingForDatastore, a foreign Etcd", func(t *testing.T) {
		src := &source{ns: leftAlone(t), etcd: runEtcd(t, nil)}
		create(t, &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "src-etcd", Namespace: src.ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: sourceName}},
			Spec: druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}, Backup: druidv1alpha1.BackupSpec{
				Store: &druidv1alpha1.StoreSpec{Provider: new(druidv1alpha1.StorageProvider("S3")), Container: new("lodia-backups"), Prefix: "prod/another/controlplanes/another"},
			}},
		})
		cp := controlPlane(src.ns, sourceName, src.ns)
		create(t, cp)
		buildertest.TakeUp(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady)
		r := src.reconciler(cached)
		created := createBackup(t, src.ns, "b", nil)
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "ControlPlane src controls no Etcd src-etcd"))
		if getBackup(t, src.ns, "b").Status.StartTime != nil || src.sealKeys(t) != 0 || getFlush(t, src.ns, created.UID) != nil {
			t.Fatal("a Backup started on an Etcd its source does not control")
		}
	})
	t.Run("Failed, the copy", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		backup := src.toCopy(t, r)
		finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskFailed, "BackoffLimitExceeded: the Job has reached the specified backoff limit")
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the copy failed: BackoffLimitExceeded: the Job has reached the specified backoff limit; create another Backup"))
		unmoved(t, r, src.ns, "b")
		if getCopyTask(t, src.ns, backup.UID) == nil {
			t.Fatal("the failed copy task is gone")
		}
	})
	t.Run("Failed, the source's keys", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		backup := src.toCopy(t, r)
		if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: src.ns, Name: "src-encryption-config"}}); err != nil {
			t.Fatal(err)
		}
		finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
		passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the source's encryption keys could not be read after the copy"))
		unmoved(t, r, src.ns, "b")
	})
}

func finalBackup(t *testing.T, ns string, r *datastore.BackupReconciler, check func(*lodiav1alpha1.Backup) error) {
	t.Helper()
	createBackup(t, ns, "b", nil)
	if backup := passes(t, r, ns, "b", check); backup.Status.StartTime != nil {
		t.Fatalf("the Backup started: %+v", backup.Status)
	}
	unmoved(t, r, ns, "b")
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

func TestASealThatDidNotComeBack(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	other := createBackup(t, src.ns, "another-uid", map[string]string{lodiav1alpha1.SealedUIDAnnotation: "0b6c3a51-7c8e-4f3c-9d55-2e2f1f3c4a10"})
	own := createBackup(t, src.ns, "own-uid", nil)
	patch := client.MergeFrom(own.DeepCopy())
	metav1.SetMetaDataAnnotation(&own.ObjectMeta, lodiav1alpha1.SealedUIDAnnotation, string(own.UID))
	if err := k8s.Patch(t.Context(), own, patch); err != nil {
		t.Fatal(err)
	}
	for _, backup := range []*lodiav1alpha1.Backup{other, own} {
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonSealLost,
			"the Backup was sealed as "+backup.Annotations[lodiav1alpha1.SealedUIDAnnotation]+"; its status, which says where the copy is, did not come back with it, so it is never sealed again"))
		unmoved(t, r, src.ns, backup.Name)
		if got := getBackup(t, src.ns, backup.Name).Status; got.StartTime != nil || got.QuotaBackendBytes != nil {
			t.Errorf("%s started: %+v", backup.Name, got)
		}
		if getFlush(t, src.ns, backup.UID) != nil || getCopyTask(t, src.ns, backup.UID) != nil {
			t.Errorf("%s has a task", backup.Name)
		}
	}
	if n := src.sealKeys(t); n != 0 {
		t.Fatalf("the source's etcd holds %d seal keys", n)
	}
}

func TestACompletedBackupMarkedWithAnotherUIDIsSealLost(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	created := createBackup(t, src.ns, "restored", nil)
	backup := passes(t, r, src.ns, created.Name, func(b *lodiav1alpha1.Backup) error {
		src.runTasks(t)
		if err := readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "")(b); err != nil {
			return err
		}
		if b.Annotations[lodiav1alpha1.SealedUIDAnnotation] != string(b.UID) || getFlush(t, src.ns, b.UID) != nil || getCopyTask(t, src.ns, b.UID) != nil {
			return fmt.Errorf("not tidied: annotations %v", b.Annotations)
		}
		return nil
	})
	key := src.sealKey(t, created.UID)
	const mark = "0b6c3a51-7c8e-4f3c-9d55-2e2f1f3c4a10"
	patch := client.MergeFrom(backup.DeepCopy())
	metav1.SetMetaDataAnnotation(&backup.ObjectMeta, lodiav1alpha1.SealedUIDAnnotation, mark)
	if err := k8s.Patch(t.Context(), backup, patch); err != nil {
		t.Fatal(err)
	}
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonSealLost, "the Backup was sealed as "+mark))
	unmoved(t, r, src.ns, created.Name)
	if getFlush(t, src.ns, created.UID) != nil || getCopyTask(t, src.ns, created.UID) != nil {
		t.Error("a task of the Backup is back")
	}
	if again := src.sealKey(t, created.UID); src.sealKeys(t) != 1 || again.GetModRevision() != key.GetModRevision() {
		t.Errorf("the source's etcd holds %d seal keys, this one written at %d, first at %d", src.sealKeys(t), again.GetModRevision(), key.GetModRevision())
	}
}

func TestAnOwnerlessKeySecretIsNotAdopted(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	ownerless := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "b.encryption-config", Namespace: src.ns},
		Data:       map[string][]byte{lodiav1alpha1.EncryptionConfigKey: []byte("not the source's")},
	}
	create(t, ownerless)
	backup := src.toCopy(t, r)
	finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
		"Secret b.encryption-config exists and it has no controller; Lodia writes it only where none exists: delete it"))
	if result, err := reconcileBackup(r, src.ns, "b"); err != nil || result.RequeueAfter != time.Minute {
		t.Fatalf("a pass held by the Secret returned %+v, %v; want a requeue after a minute", result, err)
	}
	if after := (&corev1.Secret{}); k8s.Get(t.Context(), client.ObjectKeyFromObject(ownerless), after) != nil || after.ResourceVersion != ownerless.ResourceVersion {
		t.Fatalf("the ownerless Secret was written: %+v", after.ObjectMeta)
	}

	if err := k8s.Delete(t.Context(), ownerless); err != nil {
		t.Fatal(err)
	}
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, ""))
}

func TestKeysHeldForAPredecessorBackupAreLetGo(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	const predecessor = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
	left := heldKeys(t, &lodiav1alpha1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: src.ns, UID: predecessor}})
	if err := k8s.Delete(t.Context(), left); err != nil {
		t.Fatal(err)
	}
	backup := src.toCopy(t, r)
	finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
		"Secret b.encryption-config exists and its controller is Backup b with UID "+predecessor))
	testenv.Eventually(t, func() error { return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(left), &corev1.Secret{})) })
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, ""))
}

func TestABackupDeletedBeforeItIsSealedGoesWithItsPartialCopy(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	backup := src.toCopy(t, r)
	cp := controlPlane(src.ns, "restored", src.ns)
	cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: backup.Name}}
	create(t, cp)
	plantGeneration(t, src.ns, cp.Name)
	waitCondition(t, src.ns, cp.Name, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForBackup, "Backup b is Copying: ")
	if err := k8s.Delete(t.Context(), getBackup(t, src.ns, backup.Name)); err != nil {
		t.Fatal(err)
	}
	finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	for range 10 {
		if apierrors.IsNotFound(k8s.Get(t.Context(), client.ObjectKeyFromObject(backup), &lodiav1alpha1.Backup{})) {
			break
		}
		if _, err := reconcileBackup(r, src.ns, backup.Name); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(backup), &lodiav1alpha1.Backup{}))
	})
	if calls := managerStore.callsTo(backup.Status.Snapshots.Prefix); len(calls) != 1 {
		t.Errorf("the store was called %d times for the partial copy at %s, want once", len(calls), backup.Status.Snapshots.Prefix)
	}
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: task(backup.UID)}, &druidv1alpha1.EtcdCopyBackupsTask{})); err != nil {
		t.Errorf("the copy task: %v", err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: "b.encryption-config"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a Backup deleted while it copied wrote its keys: %v", err)
	}
	waitCondition(t, src.ns, cp.Name, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupNotFound, "no Backup b")
}

func TestASealTheEtcdRefuses(t *testing.T) {
	t.Parallel()
	src := newSource(t, &testetcd.Config{QuotaBackendBytes: 1 << 20}, nil)
	for i := 0; ; i++ {
		_, err := src.etcd.Put(t.Context(), fmt.Sprintf("/filler/%d", i), strings.Repeat("x", 256<<10))
		if err != nil {
			break
		}
	}
	r := src.reconciler(cached)
	created := createBackup(t, src.ns, "refused", nil)
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting,
		`etcd of src refuses the seal: etcdserver: mvcc: database space exceeded; see https://docs.lodia.io/runbooks/etcd-full/`))
	if result, err := reconcileBackup(r, src.ns, created.Name); err != nil || result.RequeueAfter != time.Minute {
		t.Fatalf("a refused seal returned %+v, %v; want a requeue after a minute", result, err)
	}
	if getFlush(t, src.ns, created.UID) != nil {
		t.Fatal("a refused seal asked for a snapshot")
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
	waitBackupReady(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "Etcd plain-etcd has no backup store: its class has none")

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

func TestTheCopyFollowsTheSourcesEtcdNotItsClass(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	etcd := getEtcd(t, src.ns, sourceName)
	if err := k8s.Delete(t.Context(), credentials(src.credentials)); err != nil {
		t.Fatal(err)
	}
	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: src.ns}, class); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(class.DeepCopy())
	class.Spec.Backup.Store.Prefix, class.Spec.Backup.Store.Bucket = "moved", "other-bucket"
	if err := k8s.Patch(t.Context(), class, patch); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, src.ns, sourceName, metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound, "DatastoreClass "+src.ns+" is held")
	backup := src.toCopy(t, r)
	prefix := "prod/" + string(namespaceUID(t, src.ns)) + "/backups/" + string(backup.UID)
	if got := backup.Status.Snapshots; got.Bucket != "lodia-backups" || got.Prefix != prefix {
		t.Errorf("status.snapshots is %+v, want the Etcd's bucket lodia-backups and the prefix %s", got, prefix)
	}
	copyTask := getCopyTask(t, src.ns, backup.UID)
	if got := copyTask.Spec.SourceStore; got.Prefix != etcd.Spec.Backup.Store.Prefix || *got.Container != "lodia-backups" {
		t.Errorf("the copy's source is %s/%s, want the Etcd's lodia-backups/%s", *got.Container, got.Prefix, etcd.Spec.Backup.Store.Prefix)
	}
	if got := copyTask.Spec.TargetStore; got.Prefix != prefix || *got.Container != "lodia-backups" {
		t.Errorf("the copy's target is %s/%s, want lodia-backups/%s", *got.Container, got.Prefix, prefix)
	}
}

func runBackupReconciler(t *testing.T, s *source) client.Reader {
	t.Helper()
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	options.DefaultNamespaces = map[string]cache.Config{s.ns: {}}
	mgr, err := ctrl.NewManager(asOperator, ctrl.Options{
		Scheme:     k8s.Scheme(),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      options,
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := s.reconciler(mgr.GetClient())
	r.Reader = readsJobsIn{Reader: mgr.GetAPIReader(), ns: s.ns}
	if err := r.SetupWithManager(mgr, 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	return mgr.GetClient()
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

func TestTheWatchesBringTheNextPass(t *testing.T) {
	t.Parallel()
	var backups client.Reader
	src := newSource(t, nil, func(s *source) {
		backups = runBackupReconciler(t, s)
		createBackup(t, s.ns, "early", nil)
		awaitBackup(t, s.ns, "early", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
	})
	early := awaitBackup(t, src.ns, "early", sealed)
	finishFlush(t, src.ns, task(early.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	awaitBackup(t, src.ns, "early", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
	finishCopy(t, src.ns, task(early.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	awaitBackup(t, src.ns, "early", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, ""))
	job := getJob(t, src.ns, early.UID)
	running := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-running", Namespace: src.ns, Labels: map[string]string{batchv1.ControllerUidLabel: string(job.UID)}},
		Spec:       corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, NodeName: "node-1", Containers: []corev1.Container{{Name: "check", Image: "etcd"}}},
	}
	create(t, running)
	running.Status.Phase = corev1.PodRunning
	if err := k8s.Status().Update(t.Context(), running); err != nil {
		t.Fatal(err)
	}
	startJob(t, job, time.Now())
	awaitBackup(t, src.ns, "early", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the answer of pod "+running.Name))
	endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "the mark came back"})
	awaitBackup(t, src.ns, "early", readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "restored by Job"))

	setEtcdStatus(t, src.ns, sourceName, druidtest.Condition(druidtest.Ready(false, time.Now(), time.Now())))
	late := createBackup(t, src.ns, "late", nil)
	awaitBackup(t, src.ns, late.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "etcd-druid takes no snapshot of Etcd src-etcd before it reports it as Ready"))
	setEtcdStatus(t, src.ns, sourceName)
	awaitBackup(t, src.ns, late.Name, sealed)
	setEtcdStatus(t, src.ns, sourceName, druidtest.Condition(druidtest.Ready(false, time.Now(), time.Now())))
	finishFlush(t, src.ns, task(late.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	awaitBackup(t, src.ns, late.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
	setEtcdStatus(t, src.ns, sourceName)

	ready := meta.FindStatusCondition(getControlPlane(t, src.ns, sourceName).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	setPaused(t, src.ns, sourceName, true)
	generation := getControlPlane(t, src.ns, sourceName).Generation
	testenv.Eventually(t, func() error {
		cp := &lodiav1alpha1.ControlPlane{}
		if err := backups.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: sourceName}, cp); err != nil {
			return err
		}
		if !ptr.Deref(cp.Spec.Paused, false) || cp.Generation < generation {
			return fmt.Errorf("the Backup controller's cache holds the ControlPlane at generation %d, paused %t, want it paused at %d", cp.Generation, ptr.Deref(cp.Spec.Paused, false), generation)
		}
		return nil
	})
	createBackup(t, src.ns, "held", nil)
	awaitBackup(t, src.ns, "held", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, fmt.Sprintf("DatastoreReady of src is True (Ready) for generation %d", ready.ObservedGeneration)))
	if getBackup(t, src.ns, "held").Status.StartTime != nil {
		t.Fatal("the held Backup started while the ControlPlane is paused")
	}
	setPaused(t, src.ns, sourceName, false)
	awaitBackup(t, src.ns, "held", func(b *lodiav1alpha1.Backup) error {
		if b.Status.StartTime == nil {
			return errors.New("not started")
		}
		return nil
	})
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

func TestAStoreMovedBeforeTheCopyFailsTheBackup(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	created := createBackup(t, src.ns, "moved", nil)
	backup := passes(t, r, src.ns, created.Name, sealed)
	finishFlush(t, src.ns, task(backup.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	moveStore(t, src.ns, "other-bucket", "moved")
	ns := string(namespaceUID(t, src.ns))
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf(
		"the source's backup store moved from S3 https://s3.example.test lodia-backups/prod/%s to S3 https://s3.example.test other-bucket/moved/%s while the Backup was taken, and the snapshots that hold the seal are in the first; create another Backup", ns, ns)))
	unmoved(t, r, src.ns, created.Name)
	if getCopyTask(t, src.ns, created.UID) != nil {
		t.Fatal("a copy task from the moved store")
	}
}

func TestAStoreMovedAwayAndBackWhileTheMemberRestartsFailsTheBackup(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(k8s)
	created := createBackup(t, src.ns, "restart", nil)
	passes(t, r, src.ns, created.Name, sealed)
	setEtcdStatus(t, src.ns, sourceName, druidtest.Members(1, 0))
	waitCondition(t, src.ns, sourceName, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "has 0 of 1 members ready")
	moveStore(t, src.ns, "other-bucket", "moved")
	if _, err := reconcileBackup(r, src.ns, created.Name); err != nil {
		t.Fatal(err)
	}
	finishFlush(t, src.ns, task(created.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	moveStore(t, src.ns, "lodia-backups", "prod")
	setEtcdStatus(t, src.ns, sourceName)
	waitCondition(t, src.ns, sourceName, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	ns := string(namespaceUID(t, src.ns))
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf(
		"the source's backup store moved from S3 https://s3.example.test lodia-backups/prod/%s to S3 https://s3.example.test other-bucket/moved/%s while the Backup was taken", ns, ns)))
	unmoved(t, r, src.ns, created.Name)
	if getCopyTask(t, src.ns, created.UID) != nil {
		t.Fatal("a copy task from a store moved away and back while the member restarted")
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

type storeKeyMove struct {
	key, was, is string
	data         map[string]string
}

func TestAStoreMovedThroughTheCredentialsFailsTheBackup(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		provider lodiav1alpha1.StoreProvider
		data     map[string]string
		want     lodiav1alpha1.StoreSecretFields
		moves    []storeKeyMove
		rotated  map[string]string
	}{{
		name:     "S3",
		provider: "S3",
		data:     map[string]string{"accessKeyID": "key-1", "secretAccessKey": "secret-1", "endpoint": "https://s3.a.test", "region": "eu-central-1"},
		want:     lodiav1alpha1.StoreSecretFields{Endpoint: new("https://s3.a.test"), Region: new("eu-central-1")},
		moves: []storeKeyMove{
			{"endpoint", `"https://s3.a.test"`, `"https://s3.b.test"`, map[string]string{"accessKeyID": "key-1", "secretAccessKey": "secret-1", "endpoint": "https://s3.b.test", "region": "eu-central-1"}},
			{"region", `"eu-central-1"`, `"cn-north-1"`, map[string]string{"accessKeyID": "key-1", "secretAccessKey": "secret-1", "endpoint": "https://s3.a.test", "region": "cn-north-1"}},
		},
		rotated: map[string]string{"accessKeyID": "key-2", "secretAccessKey": "secret-2", "endpoint": "https://s3.a.test", "region": "eu-central-1"},
	}, {
		name:     "S3 from a JSON key",
		provider: "S3",
		data:     map[string]string{"aws.json": `{"accessKeyID":"key-1","secretAccessKey":"secret-1","region":"eu-central-1"}`, "endpoint": "https://s3.ignored.test", "region": "us-east-1"},
		want:     lodiav1alpha1.StoreSecretFields{Region: new("eu-central-1")},
		moves: []storeKeyMove{
			{"endpoint", "unset", `"https://s3.b.test"`, map[string]string{"aws.json": `{"accessKeyID":"key-1","secretAccessKey":"secret-1","region":"eu-central-1","endpoint":"https://s3.b.test"}`, "endpoint": "https://s3.ignored.test", "region": "us-east-1"}},
		},
		rotated: map[string]string{"aws.json": `{"accessKeyID":"key-2","secretAccessKey":"secret-2","region":"eu-central-1"}`, "endpoint": "https://s3.ignored.test", "region": "us-east-1"},
	}, {
		name:     "GCS",
		provider: "GCS",
		data:     map[string]string{"serviceaccount.json": `{"type":"service_account","project_id":"lodia-a","private_key":"key-1","storageAPIEndpoint":"https://ignored.test"}`, "storageAPIEndpoint": "https://storage.a.test/storage/v1/"},
		want:     lodiav1alpha1.StoreSecretFields{StorageAPIEndpoint: new("https://storage.a.test/storage/v1/")},
		moves: []storeKeyMove{
			{"storageAPIEndpoint", `"https://storage.a.test/storage/v1/"`, `"https://storage.b.test/storage/v1/"`, map[string]string{"serviceaccount.json": `{"type":"service_account","project_id":"lodia-a","private_key":"key-1","storageAPIEndpoint":"https://ignored.test"}`, "storageAPIEndpoint": "https://storage.b.test/storage/v1/"}},
		},
		rotated: map[string]string{"serviceaccount.json": `{"type":"service_account","project_id":"lodia-a","private_key":"key-2"}`, "storageAPIEndpoint": "https://storage.a.test/storage/v1/"},
	}, {
		name:     "ABS",
		provider: "ABS",
		data:     map[string]string{"storageAccount": "account-a", "storageKey": "key-1"},
		want:     lodiav1alpha1.StoreSecretFields{StorageAccount: new("account-a")},
		moves: []storeKeyMove{
			{"storageAccount", `"account-a"`, `"account-b"`, map[string]string{"storageAccount": "account-b", "storageKey": "key-1"}},
			{"domain", "unset", `"blob.core.chinacloudapi.cn"`, map[string]string{"storageAccount": "account-a", "storageKey": "key-1", "domain": "blob.core.chinacloudapi.cn"}},
		},
		rotated: map[string]string{"storageAccount": "account-a", "storageKey": "key-2"},
	}, {
		name:     "Swift",
		provider: "Swift",
		data:     map[string]string{"authURL": "https://keystone.a.test/v3", "tenantName": "tenant-a", "domainName": "domain-a", "username": "lodia", "password": "password-1", "region": "RegionOne"},
		want:     lodiav1alpha1.StoreSecretFields{AuthURL: new("https://keystone.a.test/v3"), TenantName: new("tenant-a"), DomainName: new("domain-a")},
		moves: []storeKeyMove{
			{"authURL", `"https://keystone.a.test/v3"`, `"https://keystone.b.test/v3"`, map[string]string{"authURL": "https://keystone.b.test/v3", "tenantName": "tenant-a", "domainName": "domain-a", "username": "lodia", "password": "password-1", "region": "RegionOne"}},
			{"tenantName", `"tenant-a"`, `"tenant-b"`, map[string]string{"authURL": "https://keystone.a.test/v3", "tenantName": "tenant-b", "domainName": "domain-a", "username": "lodia", "password": "password-1", "region": "RegionOne"}},
			{"domainName", `"domain-a"`, `"domain-b"`, map[string]string{"authURL": "https://keystone.a.test/v3", "tenantName": "tenant-a", "domainName": "domain-b", "username": "lodia", "password": "password-1", "region": "RegionOne"}},
		},
		rotated: map[string]string{"authURL": "https://keystone.a.test/v3", "tenantName": "tenant-a", "domainName": "domain-a", "username": "lodia", "password": "password-2", "region": "RegionTwo"},
	}} {
		t.Run(c.name, func(t *testing.T) {
			src := newSource(t, nil, func(s *source) {
				create(t, credentialsSecret(s, "first", c.data))
				editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) {
					class.Spec.Backup.Store.Provider, class.Spec.Backup.Store.Region, class.Spec.Backup.Store.SecretRef.Name = c.provider, "", "first"
					if c.provider == "Swift" {
						class.Spec.Backup.Store.Endpoint = ""
					}
				})
			})
			r := src.reconciler(cached)
			start := func(name string) *lodiav1alpha1.Backup {
				createBackup(t, src.ns, name, nil)
				started := passes(t, r, src.ns, name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src"))
				if got := started.Status.Snapshots; got.Provider != c.provider || !reflect.DeepEqual(got.FromSecret, &c.want) {
					t.Fatalf("status.snapshots is %s with fromSecret %+v, want %s with %+v", got.Provider, got.FromSecret, c.provider, c.want)
				}
				return started
			}
			for _, move := range c.moves {
				t.Run(move.key, func(t *testing.T) {
					created := start(strings.ToLower(move.key))
					useCredentials(t, src, move.key, move.data)
					passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf(
						"the source's backup store moved from Secret src-etcd-backup's %s %s to %s while the Backup was taken, and the snapshots that hold the seal are in the first; create another Backup", move.key, move.was, move.is)))
					unmoved(t, r, src.ns, created.Name)
					useCredentials(t, src, "first", c.data)
				})
			}
			t.Run("keys rotated", func(t *testing.T) {
				created := start("rotated")
				useCredentials(t, src, "rotated", c.rotated)
				passes(t, r, src.ns, created.Name, sealed)
				finishFlush(t, src.ns, task(created.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
				passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
				finishCopy(t, src.ns, task(created.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
				passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, ""))
			})
		})
	}
}

func credentialsSecret(s *source, name string, data map[string]string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: strings.ToLower(name), Namespace: s.credentials}, StringData: data}
}

func useCredentials(t *testing.T, s *source, name string, data map[string]string) {
	t.Helper()
	secret := credentialsSecret(s, name, data)
	if err := k8s.Create(t.Context(), secret); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	editClass(t, s.ns, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Backup.Store.SecretRef.Name = secret.Name
	})
	testenv.Eventually(t, func() error {
		copied := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: s.ns, Name: sourceName + "-etcd-backup"}, copied); err != nil {
			return err
		}
		if len(copied.Data) != len(data) {
			return fmt.Errorf("%s-etcd-backup holds %d keys, want %d", sourceName, len(copied.Data), len(data))
		}
		for key, value := range data {
			if string(copied.Data[key]) != value {
				return fmt.Errorf("%s-etcd-backup holds %s %q, want %q", sourceName, key, copied.Data[key], value)
			}
		}
		return nil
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

func TestABackupWaitsForTheCredentialsCopy(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	hidden := src.reconciler(cached)
	hidden.Reader = hiding{hidden.Reader, "src-etcd-backup"}
	unreadable := src.reconciler(cached)
	unreadable.Reader = unreadableSecret{Reader: unreadable.Reader, name: "src-etcd-backup"}
	created := createBackup(t, src.ns, "early", nil)
	testenv.Eventually(t, func() error {
		if _, err := reconcileBackup(unreadable, src.ns, created.Name); !errors.Is(err, errUnreadable) {
			return fmt.Errorf("a pass that cannot read the credentials copy returned %s, want its error", fmt.Sprint(err))
		}
		return nil
	})
	b := getBackup(t, src.ns, created.Name)
	if err := readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "the next step failed and is tried again: read Secret src-etcd-backup: "+errUnreadable.Error())(b); err != nil || b.Status.StartTime != nil {
		t.Fatalf("a pass that could not read the credentials copy left startTime %v: %v", b.Status.StartTime, err)
	}
	waiting := readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "no Secret src-etcd-backup, whose keys name part of the store")
	for _, sealedYet := range []bool{false, true} {
		passes(t, hidden, src.ns, created.Name, waiting)
		result, err := reconcileBackup(hidden, src.ns, created.Name)
		if err != nil || result.RequeueAfter != 10*time.Second {
			t.Fatalf("a pass without the copy returned %+v, %v; want a requeue in 10s", result, err)
		}
		if backup := getBackup(t, src.ns, created.Name); (backup.Status.StartTime != nil) != sealedYet || (getFlush(t, src.ns, created.UID) != nil) != sealedYet {
			t.Fatalf("a pass without the copy left startTime %v and the snapshot task %v", backup.Status.StartTime, getFlush(t, src.ns, created.UID))
		}
		passes(t, r, src.ns, created.Name, sealed)
	}
	finishFlush(t, src.ns, task(created.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
	finishCopy(t, src.ns, task(created.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	passes(t, hidden, src.ns, created.Name, waiting)
	if result, err := reconcileBackup(hidden, src.ns, created.Name); err != nil || result.RequeueAfter != 10*time.Second {
		t.Fatalf("a pass with the copy and without the credentials copy returned %+v, %v; want a requeue in 10s", result, err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: lodiav1alpha1.BackupEncryptionConfigSecretName(created.Name)}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the keys were written without the credentials copy: %v", err)
	}
}

var restoredSource = lodiav1alpha1.UIDReference{Name: sourceName, UID: "5e1f7c3a-0000-4000-8000-000000000001"}

func ownKeys(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	keysOf(t, cp, metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane")))
}

func keysOf(t *testing.T, cp *lodiav1alpha1.ControlPlane, controller *metav1.OwnerReference) {
	t.Helper()
	keys := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: cp.Name + "-encryption-config", Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}},
		Data:       map[string][]byte{lodiav1alpha1.EncryptionConfigKey: []byte("keys")},
	}
	if controller != nil {
		keys.OwnerReferences = []metav1.OwnerReference{*controller}
	}
	create(t, keys)
}

func completeRestore(t *testing.T, cp *lodiav1alpha1.ControlPlane, backup *lodiav1alpha1.Backup) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh := getControlPlane(t, cp.Namespace, cp.Name)
		fresh.Status.Restore = lodiav1alpha1.RestoreStatus{BackupRef: lodiav1alpha1.UIDReference{Name: backup.Name, UID: backup.UID}, SourceRef: restoredSource, CompletionTime: metav1.Now()}
		return k8s.Status().Update(t.Context(), fresh)
	}); err != nil {
		t.Fatal(err)
	}
}

func readyNames(t *testing.T, backup *lodiav1alpha1.Backup, holder string) {
	t.Helper()
	want := "the Backup goes once ControlPlane " + holder + ", which restores from the Backup, has an encryption configuration of its own and a completed restore"
	c := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonCompleted || c.Message != want {
		t.Fatalf("Backup %s's Ready is %+v, want True, Completed, saying %q", backup.Name, c, want)
	}
}

func heldKeys(t *testing.T, backup *lodiav1alpha1.Backup) *corev1.Secret {
	t.Helper()
	keys := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: backup.Name + ".encryption-config", Namespace: backup.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: sourceName},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))},
			Finalizers:      []string{lodiav1alpha1.RestoreSourceFinalizer},
		},
		Immutable: new(true),
		Data:      map[string][]byte{lodiav1alpha1.EncryptionConfigKey: []byte("the source's keys")},
	}
	create(t, keys)
	return keys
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

func TestTheRestoreSourceFinalizer(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(ns, credentialsNamespace))
	r := &datastore.BackupReconciler{Druid: newDruid(), Client: cached, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
	pass := func(t *testing.T, r *datastore.BackupReconciler, name string) {
		t.Helper()
		for range 10 {
			result, err := reconcileBackup(r, ns, name)
			if err != nil {
				t.Fatal(err)
			}
			if result.RequeueAfter == 0 || result.RequeueAfter >= 10*time.Second || apierrors.IsNotFound(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &lodiav1alpha1.Backup{})) {
				return
			}
		}
		t.Fatalf("ten passes of Backup %s did not settle", name)
	}
	untilError := func(r *datastore.BackupReconciler, name string) error {
		for range 5 {
			if _, err := reconcileBackup(r, ns, name); err != nil {
				return err
			}
		}
		return nil
	}
	held := func(t *testing.T, name string) {
		t.Helper()
		b := getBackup(t, ns, name)
		if !controllerutil.ContainsFinalizer(b, lodiav1alpha1.RestoreSourceFinalizer) {
			t.Fatalf("Backup %s lacks %s: %v", name, lodiav1alpha1.RestoreSourceFinalizer, b.Finalizers)
		}
	}
	heldBy := func(t *testing.T, name, holder string) {
		t.Helper()
		held(t, name)
		c := meta.FindStatusCondition(getBackup(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionCopyDeleted)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonDeleting || !strings.Contains(c.Message, "ControlPlane "+holder+",") {
			t.Fatalf("Backup %s's CopyDeleted is %+v, want False, Deleting, held by ControlPlane %s", name, c, holder)
		}
	}
	heldAndKept := func(t *testing.T, name, holder string) {
		t.Helper()
		held(t, name)
		b := getBackup(t, ns, name)
		readyNames(t, b, holder)
		if c := meta.FindStatusCondition(b.Status.Conditions, lodiav1alpha1.ConditionCopyDeleted); c != nil {
			t.Fatalf("Backup %s, whose copy stays, has CopyDeleted %+v, which refuses later restores", name, c)
		}
	}
	released := func(t *testing.T, name string) {
		t.Helper()
		testenv.Eventually(t, func() error {
			return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &lodiav1alpha1.Backup{}))
		})
	}
	keysHeld := func(t *testing.T, keys *corev1.Secret) bool {
		t.Helper()
		got := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(keys), got); err != nil {
			t.Fatal(err)
		}
		return controllerutil.ContainsFinalizer(got, lodiav1alpha1.RestoreSourceFinalizer)
	}
	backup := func(t *testing.T, name string, edit func(*lodiav1alpha1.Backup)) (*lodiav1alpha1.Backup, *corev1.Secret) {
		t.Helper()
		sealedBackup(t, ns, name, restoredSource, edit)
		pass(t, r, name)
		held(t, name)
		b := getBackup(t, ns, name)
		return b, heldKeys(t, b)
	}
	restoring := func(t *testing.T, name, backup string) *lodiav1alpha1.ControlPlane {
		t.Helper()
		cp := controlPlane(ns, name, "no-such-class")
		cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: backup}}
		create(t, cp)
		return getControlPlane(t, ns, name)
	}
	deleteBackup := func(t *testing.T, name string, opts ...client.DeleteOption) {
		t.Helper()
		if err := k8s.Delete(t.Context(), getBackup(t, ns, name), opts...); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("held until the keys and the restore are there", func(t *testing.T) {
		b, _ := backup(t, "kept", nil)
		cp := restoring(t, "first", b.Name)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		heldBy(t, b.Name, "first")
		ownKeys(t, cp)
		pass(t, r, b.Name)
		heldBy(t, b.Name, "first")
		completeRestore(t, cp, b)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("held by a restore that completed without its keys", func(t *testing.T) {
		b, _ := backup(t, "keyless", nil)
		cp := restoring(t, "keyless", b.Name)
		completeRestore(t, cp, b)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		heldBy(t, b.Name, "keyless")
		ownKeys(t, cp)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	for _, c := range []struct {
		name, backup string
		controller   func(*lodiav1alpha1.ControlPlane) *metav1.OwnerReference
	}{
		{"a predecessor's", "beside-predecessor", func(cp *lodiav1alpha1.ControlPlane) *metav1.OwnerReference {
			predecessor := cp.DeepCopy()
			predecessor.UID = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
			return metav1.NewControllerRef(predecessor, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))
		}},
		{"ownerless", "beside-ownerless", func(*lodiav1alpha1.ControlPlane) *metav1.OwnerReference { return nil }},
	} {
		t.Run("held beside "+c.name+" keys", func(t *testing.T) {
			b, _ := backup(t, c.backup, nil)
			cp := restoring(t, c.backup, b.Name)
			keysOf(t, cp, c.controller(cp))
			completeRestore(t, cp, b)
			deleteBackup(t, b.Name)
			pass(t, r, b.Name)
			heldBy(t, b.Name, c.backup)
		})
	}
	t.Run("released by the ControlPlane's deletion", func(t *testing.T) {
		b, _ := backup(t, "orphaned", nil)
		cp := controlPlane(ns, "deleted", "no-such-class")
		cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: b.Name}}
		cp.Finalizers = []string{"test.lodia.io/hold"}
		create(t, cp)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		heldBy(t, b.Name, "deleted")
		if err := k8s.Delete(t.Context(), cp); err != nil {
			t.Fatal(err)
		}
		if deleting := getControlPlane(t, ns, cp.Name); deleting.DeletionTimestamp.IsZero() {
			t.Fatalf("ControlPlane %s is not being deleted", cp.Name)
		}
		pass(t, r, b.Name)
		released(t, b.Name)
		if err := k8s.Patch(t.Context(), cp, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("not held by a restore of another Backup", func(t *testing.T) {
		restoring(t, "elsewhere", "another")
		b, _ := backup(t, "unnamed", nil)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("not held by a restore of a predecessor Backup of its name that lacks its keys", func(t *testing.T) {
		b, _ := backup(t, "keyless-successor", nil)
		cp := restoring(t, "keyless-successor", b.Name)
		predecessor := b.DeepCopy()
		predecessor.UID = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
		completeRestore(t, cp, predecessor)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("a ControlPlane the cache does not hold yet", func(t *testing.T) {
		b, _ := backup(t, "fresh", nil)
		restoring(t, "fresh", b.Name)
		deleteBackup(t, b.Name)
		blind := &datastore.BackupReconciler{Druid: newDruid(), Client: missingControlPlanes{Client: cached}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		pass(t, blind, b.Name)
		heldBy(t, b.Name, "fresh")
	})
	t.Run("keys the cache does not hold yet", func(t *testing.T) {
		b, keys := backup(t, "uncached", nil)
		cp := restoring(t, "uncached", b.Name)
		deleteBackup(t, b.Name)
		blind := &datastore.BackupReconciler{Druid: newDruid(), Client: uncachedSecret{Client: cached, name: keys.Name}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		pass(t, blind, b.Name)
		heldBy(t, b.Name, "uncached")
		ownKeys(t, cp)
		completeRestore(t, cp, b)
		pass(t, blind, b.Name)
		released(t, b.Name)
		if keysHeld(t, keys) {
			t.Fatalf("%s is held after its Backup went", keys.Name)
		}
	})
	t.Run("held while the ControlPlanes cannot be listed", func(t *testing.T) {
		b, _ := backup(t, "unlisted", nil)
		deleteBackup(t, b.Name)
		down := &datastore.BackupReconciler{Druid: newDruid(), Client: cached, Reader: unlistedControlPlanes{apiReader}, Clock: clock.RealClock{}, Store: managerStore}
		if err := untilError(down, b.Name); !errors.Is(err, errUnlisted) {
			t.Fatalf("a pass that cannot list the ControlPlanes returned %v, want the List's error", err)
		}
		held(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("held while its keys cannot be read", func(t *testing.T) {
		b, keys := backup(t, "unreadable", nil)
		deleteBackup(t, b.Name)
		down := &datastore.BackupReconciler{Druid: newDruid(), Client: cached, Reader: unreadableSecret{Reader: apiReader, name: keys.Name}, Clock: clock.RealClock{}, Store: managerStore}
		if err := untilError(down, b.Name); !errors.Is(err, errUnreadable) {
			t.Fatalf("a pass that cannot read %s returned %v, want the Get's error", keys.Name, err)
		}
		held(t, b.Name)
		if !keysHeld(t, keys) {
			t.Fatalf("a pass that cannot read %s let it go", keys.Name)
		}
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("held while the release of its keys conflicts", func(t *testing.T) {
		b, keys := backup(t, "conflicting", nil)
		deleteBackup(t, b.Name)
		done := false
		racing := &datastore.BackupReconciler{Druid: newDruid(), Client: conflictOnce{Client: cached, name: keys.Name, done: &done}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		for range 5 {
			result, err := reconcileBackup(racing, ns, b.Name)
			if done {
				if err != nil || result.RequeueAfter != consistency.Stale {
					t.Fatalf("a pass whose release of %s conflicts returned %+v, %v; want a requeue after %s", keys.Name, result, err, consistency.Stale)
				}
				break
			}
		}
		if !done {
			t.Fatalf("five passes never released %s", keys.Name)
		}
		held(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	for _, c := range []struct {
		name, backup string
		edit         func(*lodiav1alpha1.Backup)
	}{
		{"failed", "unsealed-failed", func(b *lodiav1alpha1.Backup) {
			b.Annotations = nil
			readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the copy failed")(b)
		}},
		{"marked with another UID", "unsealed-marked-elsewhere", func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.SealedUIDAnnotation] = "5e1f7c3a-0000-4000-8000-0000000000ff"
		}},
	} {
		t.Run("an unsealed Backup "+c.name+" goes once its copy is deleted, its keys first", func(t *testing.T) {
			b := sealedBackup(t, ns, c.backup, restoredSource, func(b *lodiav1alpha1.Backup) {
				c.edit(b)
				b.Finalizers = []string{lodiav1alpha1.RestoreSourceFinalizer}
			})
			keys := heldKeys(t, b)
			restoring(t, c.backup, b.Name)
			deleteBackup(t, b.Name)
			pass(t, r, b.Name)
			released(t, b.Name)
			if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(keys), keys); err != nil || controllerutil.ContainsFinalizer(keys, lodiav1alpha1.RestoreSourceFinalizer) {
				t.Fatalf("%s is held after its Backup went: %v, %v", keys.Name, err, keys.Finalizers)
			}
		})
	}
	t.Run("a Completed Backup deleted before its mark gets it and is held", func(t *testing.T) {
		b := sealedBackup(t, ns, "unmarked", restoredSource, func(b *lodiav1alpha1.Backup) {
			b.Annotations = nil
			b.Finalizers = []string{lodiav1alpha1.RestoreSourceFinalizer}
		})
		keys := heldKeys(t, b)
		cp := restoring(t, "unmarked", b.Name)
		deleteBackup(t, b.Name)
		writes := 0
		refusing := &datastore.BackupReconciler{Druid: newDruid(), Client: refusingNth{Client: cached, writes: &writes, nth: 1}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		if _, err := reconcileBackup(refusing, ns, b.Name); !errors.Is(err, errRefused) {
			t.Fatalf("a pass whose mark is refused returned %v", err)
		}
		if mark := getBackup(t, ns, b.Name).Annotations[lodiav1alpha1.SealedUIDAnnotation]; mark != "" {
			t.Fatalf("the refused mark is there: %q", mark)
		}
		held(t, b.Name)
		racing := &datastore.BackupReconciler{Druid: newDruid(), Client: conflictOnce{Client: cached, name: b.Name, done: new(bool)}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		pass(t, racing, b.Name)
		heldBy(t, b.Name, "unmarked")
		if !keysHeld(t, keys) {
			t.Fatalf("the pass that marked Backup %s let %s go while a restore lacks it", b.Name, keys.Name)
		}
		if mark := getBackup(t, ns, b.Name).Annotations[lodiav1alpha1.SealedUIDAnnotation]; mark != string(b.UID) {
			t.Fatalf("Backup %s is marked %q, want its UID %s", b.Name, mark, b.UID)
		}
		ownKeys(t, cp)
		completeRestore(t, cp, b)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("its keys outlast a foreground deletion and go first", func(t *testing.T) {
		b, keys := backup(t, "foreground", func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] = "true"
		})
		cp := restoring(t, "foreground", b.Name)
		deleteBackup(t, b.Name, client.PropagationPolicy(metav1.DeletePropagationForeground))
		if err := k8s.Delete(t.Context(), keys); err != nil {
			t.Fatal(err)
		}
		pass(t, r, b.Name)
		held(t, b.Name)
		readyNames(t, getBackup(t, ns, b.Name), "foreground")
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(keys), keys); err != nil || keys.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(keys, lodiav1alpha1.RestoreSourceFinalizer) {
			t.Fatalf("%s is not held while its restore lacks the keys: %v, %v", keys.Name, err, keys.Finalizers)
		}
		ownKeys(t, cp)
		completeRestore(t, cp, b)
		for _, refused := range []struct {
			nth  int
			what string
		}{{1, "the keys"}, {2, "the Backup"}} {
			writes := 0
			refusing := &datastore.BackupReconciler{Druid: newDruid(), Client: refusingNth{Client: cached, writes: &writes, nth: refused.nth}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
			if _, err := reconcileBackup(refusing, ns, b.Name); !errors.Is(err, errRefused) {
				t.Fatalf("a pass whose release of %s is refused returned %v", refused.what, err)
			}
			held(t, b.Name)
		}
		testenv.Eventually(t, func() error { return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(keys), &corev1.Secret{})) })
		pass(t, r, b.Name)
		if finalizers := getBackup(t, ns, b.Name).Finalizers; !reflect.DeepEqual(finalizers, []string{metav1.FinalizerDeleteDependents}) {
			t.Fatalf("Backup %s has finalizers %v, want only the garbage collector's", b.Name, finalizers)
		}
	})
	t.Run("not held by a restore created once its keys went in a foreground deletion", func(t *testing.T) {
		b, keys := backup(t, "late-foreground", nil)
		deleteBackup(t, b.Name, client.PropagationPolicy(metav1.DeletePropagationForeground))
		if err := k8s.Delete(t.Context(), keys); err != nil {
			t.Fatal(err)
		}
		done := false
		racing := &datastore.BackupReconciler{Druid: newDruid(), Client: conflictOnce{Client: cached, name: b.Name, before: func() { restoring(t, "late-foreground", b.Name) }, done: &done}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		pass(t, racing, b.Name)
		testenv.Eventually(t, func() error { return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(keys), &corev1.Secret{})) })
		completeRestore(t, getControlPlane(t, ns, "late-foreground"), b)
		pass(t, r, b.Name)
		if finalizers := getBackup(t, ns, b.Name).Finalizers; !reflect.DeepEqual(finalizers, []string{metav1.FinalizerDeleteDependents}) {
			t.Fatalf("Backup %s has finalizers %v, want only the garbage collector's", b.Name, finalizers)
		}
	})
	t.Run("held by a restore created once its keys were let go in a background deletion that keeps the copy", func(t *testing.T) {
		b, keys := backup(t, "late-background", func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] = "true"
		})
		deleteBackup(t, b.Name)
		done := false
		racing := &datastore.BackupReconciler{Druid: newDruid(), Client: conflictOnce{Client: cached, name: b.Name, before: func() { restoring(t, "late-background", b.Name) }, done: &done}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		pass(t, racing, b.Name)
		if keysHeld(t, keys) {
			t.Fatalf("%s is still held after the release let it go", keys.Name)
		}
		late := getControlPlane(t, ns, "late-background")
		pass(t, r, b.Name)
		heldAndKept(t, b.Name, "late-background")
		ownKeys(t, late)
		pass(t, r, b.Name)
		heldAndKept(t, b.Name, "late-background")
		completeRestore(t, late, b)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("a Backup whose copy stays names once each restore that holds it", func(t *testing.T) {
		b, _ := backup(t, "kept-twice", func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] = "true"
		})
		first, second := restoring(t, "kept-twice-a", b.Name), restoring(t, "kept-twice-b", b.Name)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		heldAndKept(t, b.Name, first.Name)
		said := getBackup(t, ns, b.Name).ResourceVersion
		pass(t, r, b.Name)
		if now := getBackup(t, ns, b.Name).ResourceVersion; now != said {
			t.Errorf("a pass that found the same holder wrote Backup %s", b.Name)
		}
		ownKeys(t, first)
		completeRestore(t, first, b)
		pass(t, r, b.Name)
		heldAndKept(t, b.Name, second.Name)
		ownKeys(t, second)
		completeRestore(t, second, b)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("not held by a restore created once its keys were let go in a background deletion that deletes the copy", func(t *testing.T) {
		b, keys := backup(t, "late-deleting", nil)
		deleteBackup(t, b.Name)
		done := false
		racing := &datastore.BackupReconciler{Druid: newDruid(), Client: conflictOnce{Client: cached, name: b.Name, before: func() { restoring(t, "late-deleting", b.Name) }, done: &done}, Reader: apiReader, Clock: clock.RealClock{}, Store: managerStore}
		for range 10 {
			if done {
				break
			}
			if _, err := reconcileBackup(racing, ns, b.Name); err != nil {
				t.Fatal(err)
			}
		}
		if keysHeld(t, keys) {
			t.Fatalf("%s is still held after the release let it go", keys.Name)
		}
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("a copy kept by the annotation goes with no call to the store", func(t *testing.T) {
		b, _ := backup(t, "kept-copy", func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.KeepSnapshotsAnnotation] = "true"
		})
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
		if calls := managerStore.callsTo(b.Status.Snapshots.Prefix); len(calls) > 0 {
			t.Fatalf("the store was called for a kept copy: %+v", calls)
		}
	})
	keyless := func(t *testing.T, name string) *lodiav1alpha1.Backup {
		t.Helper()
		return sealedBackup(t, ns, name, restoredSource, func(b *lodiav1alpha1.Backup) {
			b.Finalizers = []string{lodiav1alpha1.RestoreSourceFinalizer}
		})
	}
	t.Run("held by a restore with its keys and incomplete beside one without them once the Backup's keys are gone", func(t *testing.T) {
		b := keyless(t, "keys-gone")
		restoring(t, "a-keyless", b.Name)
		own := restoring(t, "b-own", b.Name)
		ownKeys(t, own)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		held(t, b.Name)
		completeRestore(t, own, b)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("not held by an incomplete restore without keys once the Backup's keys are gone", func(t *testing.T) {
		b := keyless(t, "incomplete-keys-gone")
		restoring(t, "incomplete-keys-gone", b.Name)
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("held while a restore's own keys cannot be read", func(t *testing.T) {
		b := keyless(t, "own-unreadable")
		own := restoring(t, "own-unreadable", b.Name)
		ownKeys(t, own)
		deleteBackup(t, b.Name)
		name := lodiav1alpha1.EncryptionConfigSecret.Name(own.Name)
		down := &datastore.BackupReconciler{Druid: newDruid(), Client: cached, Reader: unreadableSecret{Reader: apiReader, name: name}, Clock: clock.RealClock{}, Store: managerStore}
		if err := untilError(down, b.Name); !errors.Is(err, errUnreadable) {
			t.Fatalf("a pass that cannot read %s returned %v, want the Get's error", name, err)
		}
		held(t, b.Name)
	})
	t.Run("held by a restore without keys while another Backup controls the Backup's keys", func(t *testing.T) {
		b, keys := backup(t, "foreign-keys", nil)
		restoring(t, "foreign-keys", b.Name)
		deleteBackup(t, b.Name)
		other := b.DeepCopy()
		other.UID = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a31"
		ref := metav1.NewControllerRef(other, lodiav1alpha1.GroupVersion.WithKind("Backup"))
		patch := `{"metadata":{"ownerReferences":[{"apiVersion":"` + ref.APIVersion + `","kind":"Backup","name":"` + ref.Name + `","uid":"` + string(ref.UID) + `","controller":true}]}}`
		if err := k8s.Patch(t.Context(), keys, client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
			t.Fatal(err)
		}
		pass(t, r, b.Name)
		held(t, b.Name)
	})
	t.Run("not held by a ControlPlane restored from a predecessor Backup of its name", func(t *testing.T) {
		b, _ := backup(t, "successor", nil)
		cp := restoring(t, "restored-before", b.Name)
		ownKeys(t, cp)
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			fresh := getControlPlane(t, ns, cp.Name)
			fresh.Status.Restore = lodiav1alpha1.RestoreStatus{BackupRef: lodiav1alpha1.UIDReference{Name: b.Name, UID: "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a32"}, SourceRef: restoredSource, CompletionTime: metav1.Now()}
			return k8s.Status().Update(t.Context(), fresh)
		}); err != nil {
			t.Fatal(err)
		}
		deleteBackup(t, b.Name)
		pass(t, r, b.Name)
		released(t, b.Name)
	})
	t.Run("held by a restore without keys while its keys that lost their controller exist", func(t *testing.T) {
		b, keys := backup(t, "orphaned-keys", nil)
		restoring(t, "orphaned-keys", b.Name)
		deleteBackup(t, b.Name, client.PropagationPolicy(metav1.DeletePropagationOrphan))
		if err := k8s.Patch(t.Context(), keys, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"ownerReferences":null}}`))); err != nil {
			t.Fatal(err)
		}
		pass(t, r, b.Name)
		if finalizers := getBackup(t, ns, b.Name).Finalizers; !slices.Contains(finalizers, lodiav1alpha1.RestoreSourceFinalizer) {
			t.Fatalf("Backup %s has finalizers %v, want %s kept", b.Name, finalizers, lodiav1alpha1.RestoreSourceFinalizer)
		}
	})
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

func TestTheRestoreSourceFinalizerFollowsItsEvents(t *testing.T) {
	t.Parallel()
	for _, keysFirst := range []bool{false, true} {
		name := map[bool]string{false: "restored-then-keyed", true: "keyed-then-restored"}[keysFirst]
		t.Run(name, func(t *testing.T) {
			s := &source{ns: namespace(t), credentials: namespace(t)}
			create(t, credentials(s.credentials))
			createClass(t, fullClass(s.ns, s.credentials))
			backup := sealedBackup(t, s.ns, name, restoredSource, nil)
			heldKeys(t, backup)
			runBackupReconciler(t, s)
			awaitBackup(t, s.ns, backup.Name, func(b *lodiav1alpha1.Backup) error {
				if !controllerutil.ContainsFinalizer(b, lodiav1alpha1.RestoreSourceFinalizer) {
					return errors.New("no finalizer yet")
				}
				return nil
			})
			exists := func() error {
				return k8s.Get(t.Context(), client.ObjectKeyFromObject(backup), &lodiav1alpha1.Backup{})
			}
			cp := controlPlane(s.ns, name, "no-such-class")
			cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: backup.Name}}
			create(t, cp)
			if err := k8s.Delete(t.Context(), getBackup(t, s.ns, backup.Name)); err != nil {
				t.Fatal(err)
			}
			consistently(t, exists)
			steps := []func(){
				func() { completeRestore(t, cp, backup) },
				func() { ownKeys(t, getControlPlane(t, s.ns, cp.Name)) },
			}
			if keysFirst {
				slices.Reverse(steps)
			}
			steps[0]()
			consistently(t, exists)
			steps[1]()
			testenv.Eventually(t, func() error { return gone(exists()) })
		})
	}
}
