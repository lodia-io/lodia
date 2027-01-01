// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"fmt"
	"strconv"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
)

func (s *Store) FullSnapshotLease() string {
	return druidv1alpha1.GetFullSnapshotLeaseName(s.etcd.ObjectMeta)
}

// FullSnapshotRevision is what the full snapshot Lease shows, and a store that moved can lack it.
// The sidecar writes the last revision of each full snapshot there after its upload, and never lowers it
// (etcd-backup-restore@v0.46.0 pkg/health/heartbeat/heartbeat.go#L200-L222).
func (e *Engine) FullSnapshotRevision(ctx context.Context, reader client.Reader, s *Store) (int64, bool, error) {
	etcd := s.etcd
	name := druidv1alpha1.GetFullSnapshotLeaseName(etcd.ObjectMeta)
	lease := &coordinationv1.Lease{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: etcd.Namespace, Name: name}, lease); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("read Lease %s: %w", name, err)
	}
	// etcd-druid adopts the Lease of a predecessor with the holder that it has.
	if lease.CreationTimestamp.Before(&etcd.CreationTimestamp) {
		return 0, true, nil
	}
	if revision, err := strconv.ParseInt(ptr.Deref(lease.Spec.HolderIdentity, ""), 10, 64); err == nil {
		return revision, false, nil
	}
	return 0, false, nil
}

// Snapshot is the task of a full snapshot.
type Snapshot struct {
	task *druidv1alpha1.EtcdOpsTask
}

// SnapshotOf is nil where there is no such task.
func (e *Engine) SnapshotOf(ctx context.Context, reader client.Reader, key client.ObjectKey) (*Snapshot, error) {
	task := &druidv1alpha1.EtcdOpsTask{}
	if err := reader.Get(ctx, key, task); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read EtcdOpsTask %s: %w", key.Name, err)
	}
	return &Snapshot{task: task}, nil
}

// FullSnapshot asks for a full snapshot of s, which takes everything written before it.
func (e *Engine) FullSnapshot(ctx context.Context, c client.Client, manager string, meta metav1.ObjectMeta, s *Store) error {
	task := &druidv1alpha1.EtcdOpsTask{
		ObjectMeta: meta,
		Spec: druidv1alpha1.EtcdOpsTaskSpec{
			Config:   druidv1alpha1.EtcdOpsTaskConfig{OnDemandSnapshot: &druidv1alpha1.OnDemandSnapshotConfig{Type: druidv1alpha1.OnDemandSnapshotTypeFull}},
			EtcdName: new(s.etcd.Name),
		},
	}
	if err := c.Create(ctx, task, client.FieldOwner(manager)); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create EtcdOpsTask %s: %w", meta.Name, err)
	}
	return nil
}

// Succeeded is a full snapshot that the leader's sidecar took after the task was created, and saved
// (etcd-druid@v0.40.1 internal/controller/etcdopstask/handler/ondemandsnapshot/ondemandsnapshot.go#L102-L160, etcd-backup-restore@v0.46.0 pkg/server/httpAPI.go#L303-L315).
func (t *Snapshot) Succeeded() bool {
	return ptr.Deref(t.task.Status.State, "") == druidv1alpha1.TaskStateSucceeded
}

func (t *Snapshot) Ended() bool { return t.task.IsCompleted() }

func (t *Snapshot) State() string { return string(ptr.Deref(t.task.Status.State, "not admitted yet")) }

// NoSnapshotYet is empty once etcd-druid takes a snapshot task: it rejects one while its own Ready of the Etcd, which it writes on a timer, is not True
// (etcd-druid@v0.40.1 internal/controller/etcdopstask/handler/ondemandsnapshot/ondemandsnapshot.go#L181-L188).
func (s *Store) NoSnapshotYet() string {
	if s.etcd.IsReady() {
		return ""
	}
	return fmt.Sprintf("etcd-druid takes no snapshot of Etcd %s before it reports it as Ready", s.etcd.Name)
}

// RestoredSnapshot asks for full snapshots until the caller finds one that holds what it needs, since a task does not say which revision it reached.
// It counts the wait of Resend from when the Etcd became Ready.
func (e *Engine) RestoredSnapshot(ctx context.Context, c client.Client, clk clock.PassiveClock, meta metav1.ObjectMeta, s *Store) (string, time.Duration, error) {
	t, err := e.SnapshotOf(ctx, c, client.ObjectKey{Namespace: meta.Namespace, Name: meta.Name})
	switch {
	case err != nil:
		return "", 0, err
	case t == nil && s.NoSnapshotYet() != "":
		return "not created: " + s.NoSnapshotYet(), 0, nil
	case t == nil:
		return "created", 0, e.FullSnapshot(ctx, c, contract.BuilderFieldManager, meta, s)
	case !t.Ended():
		return t.State(), 0, nil
	}
	etcd, task := s.etcd, t.task
	// An outage after the task's startedAt
	// (etcd-druid@v0.40.1 internal/controller/etcdopstask/utils.go#L91-L94)
	// must not shorten the wait: a task that was not rejected can have taken a snapshot.
	start := etcd.CreationTimestamp.Time
	if ready := druidv1alpha1.GetCondition(etcd, druidv1alpha1.ConditionTypeReady); ready != nil && ready.Status == druidv1alpha1.ConditionTrue &&
		(*task.Status.State == druidv1alpha1.TaskStateRejected || !ready.LastTransitionTime.After(ptr.Deref(task.Status.StartedAt, task.CreationTimestamp).Time)) {
		start = ready.LastTransitionTime.Time
	}
	return e.Resend(ctx, c, clk.Now(), t, start)
}

// Resend deletes a task that has ended, so that the next pass sends another
// (etcd-druid@v0.40.1 api/core/v1alpha1/etcdopstask.go#L137-L161).
// It waits as long after the end as the asking had taken from start, an hour at most: each task costs a full snapshot.
func (e *Engine) Resend(ctx context.Context, c client.Client, now time.Time, t *Snapshot, start time.Time) (string, time.Duration, error) {
	task := t.task
	// The end of the task (etcd-druid@v0.40.1 internal/controller/etcdopstask/utils.go#L95-L96).
	finished := ptr.Deref(task.Status.LastTransitionTime, metav1.Time{}).Time
	next := finished.Add(min(time.Hour, finished.Sub(start)))
	if wait := next.Sub(now); wait > 0 {
		return fmt.Sprintf("%s at %s; the next goes at %s", *task.Status.State, finished.UTC().Format(time.RFC3339), next.UTC().Format(time.RFC3339)), wait, nil
	}
	if err := client.IgnoreNotFound(c.Delete(ctx, task, client.Preconditions{UID: &task.UID})); err != nil {
		return "", 0, fmt.Errorf("delete EtcdOpsTask %s: %w", task.Name, err)
	}
	return string(*task.Status.State) + ", deleted for another", 0, nil
}

type Copy struct {
	task *druidv1alpha1.EtcdCopyBackupsTask
}

func (e *Engine) CopyOf(ctx context.Context, reader client.Reader, key client.ObjectKey) (*Copy, error) {
	task := &druidv1alpha1.EtcdCopyBackupsTask{}
	if err := reader.Get(ctx, key, task); err != nil {
		return nil, err
	}
	return &Copy{task: task}, nil
}

func (c *Copy) Failed() (string, time.Time, bool) {
	failed := copyCondition(c.task, druidv1alpha1.EtcdCopyBackupsTaskFailed)
	if failed == nil {
		return "", time.Time{}, false
	}
	why := failed.Message
	if why == "" {
		why = ptr.Deref(c.task.Status.LastError, failed.Reason)
	}
	return apistatus.Line(why), failed.LastTransitionTime.Time, true
}

func (c *Copy) Succeeded() bool {
	return copyCondition(c.task, druidv1alpha1.EtcdCopyBackupsTaskSucceeded) != nil
}

func copyCondition(task *druidv1alpha1.EtcdCopyBackupsTask, conditionType druidv1alpha1.ConditionType) *druidv1alpha1.Condition {
	for i := range task.Status.Conditions {
		if c := &task.Status.Conditions[i]; c.Type == conditionType && c.Status == druidv1alpha1.ConditionTrue {
			return c
		}
	}
	return nil
}

// CopyTo copies the newest snapshots of from's store to another location, with the same credentials.
// The name in meta has 56 characters at most: with "-worker" after it, it is a label of the Job's pods
// (etcd-druid@v0.40.1 internal/controller/etcdcopybackupstask/reconciler.go#L389-L396).
func (e *Engine) CopyTo(ctx context.Context, c client.Client, manager string, meta metav1.ObjectMeta, from *Store, to lodiav1alpha1.SnapshotLocation) error {
	store := from.etcd.Spec.Backup.Store
	target := store.DeepCopy()
	target.Provider = new(druidv1alpha1.StorageProvider(to.Provider))
	target.Container = new(to.Bucket)
	target.EndpointOverride = nil
	if to.Endpoint != "" {
		target.EndpointOverride = new(to.Endpoint)
	}
	target.Prefix = to.Prefix
	return createCopy(ctx, c, manager, &druidv1alpha1.EtcdCopyBackupsTask{
		ObjectMeta: meta,
		Spec:       druidv1alpha1.EtcdCopyBackupsTaskSpec{SourceStore: *store.DeepCopy(), TargetStore: *target, MaxBackups: new(uint32(1)), PodLabels: copyPodLabels(meta.Labels[lodiav1alpha1.ControlPlaneLabel])},
	})
}

// CopyFrom copies every set at from, without maxBackups: a restore takes the set of the highest revision, and a copy of one set the set saved last
// (etcd-backup-restore@v0.46.0 pkg/miscellaneous/miscellaneous.go#L129-L150, #L175-L177).
func (e *Engine) CopyFrom(ctx context.Context, c client.Client, meta metav1.ObjectMeta, from lodiav1alpha1.SnapshotLocation, secret string, to *Store) error {
	source := druidv1alpha1.StoreSpec{
		Provider:  new(druidv1alpha1.StorageProvider(from.Provider)),
		Container: new(from.Bucket),
		Prefix:    from.Prefix,
		SecretRef: &corev1.SecretReference{Name: secret},
	}
	if from.Endpoint != "" {
		source.EndpointOverride = new(from.Endpoint)
	}
	return createCopy(ctx, c, contract.BuilderFieldManager, &druidv1alpha1.EtcdCopyBackupsTask{
		ObjectMeta: meta,
		Spec:       druidv1alpha1.EtcdCopyBackupsTaskSpec{SourceStore: source, TargetStore: *to.etcd.Spec.Backup.Store.DeepCopy(), PodLabels: copyPodLabels(meta.Labels[lodiav1alpha1.ControlPlaneLabel])},
	})
}

func createCopy(ctx context.Context, c client.Client, manager string, task *druidv1alpha1.EtcdCopyBackupsTask) error {
	if err := c.Create(ctx, task, client.FieldOwner(manager)); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create EtcdCopyBackupsTask %s: %w", task.Name, err)
	}
	return nil
}

func (e *Engine) DeleteCopy(ctx context.Context, c client.Client, copied *Copy) error {
	return c.Delete(ctx, copied.task, client.Preconditions{UID: &copied.task.UID})
}

// copyPodLabels reach a copy Job's pods as the task's podLabels
// (etcd-druid@v0.40.1 api/core/v1alpha1/etcdcopybackupstask.go#L40-L42).
func copyPodLabels(cp string) map[string]string {
	return map[string]string{lodiav1alpha1.ControlPlaneLabel: cp, lodiav1alpha1.ComponentLabel: "etcd-copy"}
}
