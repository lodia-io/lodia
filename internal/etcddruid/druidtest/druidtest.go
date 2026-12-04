// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package druidtest writes what etcd-druid v0.39.2 writes, for tests that run
// no etcd-druid: an Etcd's status, the removal of its annotation, and its
// tasks' outcomes, and the pods and Jobs it makes. It is Lodia's reading of
// etcd-druid in one place, and it
// belongs to test files.
package druidtest

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/gardener/etcd-druid/api/core/v1alpha1/crds"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

// CRDs returns etcd-druid's CRDs for Kubernetes 1.35, the minor of
// ENVTEST_K8S_VERSION.
func CRDs() ([]*apiextensionsv1.CustomResourceDefinition, error) {
	manifests, err := crds.GetAll("1.35")
	if err != nil {
		return nil, err
	}
	var out []*apiextensionsv1.CustomResourceDefinition
	for name, manifest := range manifests {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := yaml.Unmarshal([]byte(manifest), crd); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		out = append(out, crd)
	}
	return out, nil
}

// An Option changes the status SetStatus writes of the Etcd it names.
type Option func(etcd string, generation int64, s *druidv1alpha1.EtcdStatus)

// SetStatus writes the status of the Etcd of the ControlPlane cp as
// etcd-druid reports one whose spec it reconciled and whose one member, the
// leader, runs that spec and renews its Leases, then as each option says; the
// last operation stays as it is. etcd-druid stamps the generation it
// reconciled (internal/controller/etcd/reconcile_complete.go#L33-L41), counts
// the StatefulSet's pods (internal/controller/etcd/reconcile_status.go#L70-L92),
// lists the members from their Leases (internal/health/etcdmember/check_ready.go#L59-L111)
// and writes the condition of each of its checks, which keeps its transition
// time while its status holds
// (internal/health/status/check.go#L36-L44, internal/health/condition/builder.go#L91-L117),
// BackupReady only for an Etcd with a store
// (internal/health/condition/check_backup_ready.go#L43-L47).
func SetStatus(ctx context.Context, c client.Client, namespace, cp string, options ...Option) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		etcd := &druidv1alpha1.Etcd{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: contract.EtcdName(cp)}, etcd); err != nil {
			return err
		}
		etcd.Status = druidv1alpha1.EtcdStatus{
			LastOperation:      etcd.Status.LastOperation,
			ObservedGeneration: new(etcd.Generation),
			Ready:              new(true),
			Replicas:           1,
			ReadyReplicas:      1,
			CurrentReplicas:    1,
			Conditions:         synced(etcd),
			Members: []druidv1alpha1.EtcdMemberStatus{{
				Name: druidv1alpha1.GetOrdinalPodName(etcd.ObjectMeta, 0), ID: new("8e9e05c52164694d"), Role: new(druidv1alpha1.EtcdRoleLeader),
				Status: druidv1alpha1.EtcdMemberStatusReady, Reason: "LeaseSucceeded", LastTransitionTime: metav1.Now(),
			}},
		}
		for _, option := range options {
			option(etcd.Name, etcd.Generation, &etcd.Status)
		}
		return c.Status().Update(ctx, etcd)
	})
}

func synced(etcd *druidv1alpha1.Etcd) []druidv1alpha1.Condition {
	now := metav1.Now()
	condition := func(conditionType druidv1alpha1.ConditionType, status druidv1alpha1.ConditionStatus, reason, message string) druidv1alpha1.Condition {
		transition := now
		if old := druidv1alpha1.GetCondition(etcd, conditionType); old != nil && old.Status == status {
			transition = old.LastTransitionTime
		}
		return druidv1alpha1.Condition{Type: conditionType, Status: status, Reason: reason, Message: message, LastTransitionTime: transition, LastUpdateTime: now}
	}
	conditions := []druidv1alpha1.Condition{
		condition(druidv1alpha1.ConditionTypeAllMembersReady, druidv1alpha1.ConditionTrue, "AllMembersReady", "All members are ready"),
		condition(druidv1alpha1.ConditionTypeAllMembersUpdated, druidv1alpha1.ConditionTrue, "AllMembersUpdated", "All members reflect latest desired spec"),
		condition(druidv1alpha1.ConditionTypeClusterIDMismatch, druidv1alpha1.ConditionFalse, "NoClusterIDMismatchDetected", "No cluster ID mismatch detected among ETCD members"),
		condition(druidv1alpha1.ConditionTypeDataVolumesReady, druidv1alpha1.ConditionTrue, "NoWarningsFoundForDataVolumes", "No warning events found for PVCs used by StatefulSet "+etcd.Namespace+"/"+etcd.Name),
		condition(druidv1alpha1.ConditionTypeReady, druidv1alpha1.ConditionTrue, "Quorate", "The majority of ETCD members is ready"),
	}
	if store := etcd.Spec.Backup.Store; store != nil && ptr.Deref(store.Provider, "") != "" {
		conditions = append(conditions, condition(druidv1alpha1.ConditionTypeBackupReady, druidv1alpha1.ConditionTrue, "BackupSucceeded", "Snapshot backup succeeded"))
	}
	return conditions
}

func put(s *druidv1alpha1.EtcdStatus, condition druidv1alpha1.Condition) {
	if i := slices.IndexFunc(s.Conditions, func(c druidv1alpha1.Condition) bool { return c.Type == condition.Type }); i >= 0 {
		s.Conditions[i] = condition
		return
	}
	s.Conditions = append(s.Conditions, condition)
}

// Members counts replicas pods of the StatefulSet, ready of them ready, and
// the Etcd Ready while all are (internal/controller/etcd/reconcile_status.go#L73-L78).
func Members(replicas, ready int32) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		s.Replicas, s.CurrentReplicas, s.ReadyReplicas, s.Ready = replicas, replicas, ready, new(ready == replicas)
	}
}

// Member lists the member of the ordinal given in that state, adding it to
// the members when it is not listed.
func Member(ordinal int, status druidv1alpha1.EtcdMemberConditionStatus, reason string) Option {
	return func(etcd string, _ int64, s *druidv1alpha1.EtcdStatus) {
		name := etcd + "-" + strconv.Itoa(ordinal)
		if i := slices.IndexFunc(s.Members, func(m druidv1alpha1.EtcdMemberStatus) bool { return m.Name == name }); i >= 0 {
			s.Members[i].Status, s.Members[i].Reason = status, reason
			return
		}
		s.Members = append(s.Members, druidv1alpha1.EtcdMemberStatus{Name: name, Status: status, Reason: reason, LastTransitionTime: metav1.Now()})
	}
}

// Unlisted leaves the member of the ordinal given out of the members, as for
// one whose Lease no member renewed yet (internal/health/etcdmember/check_ready.go#L70-L78).
func Unlisted(ordinal int) Option {
	return func(etcd string, _ int64, s *druidv1alpha1.EtcdStatus) {
		name := etcd + "-" + strconv.Itoa(ordinal)
		s.Members = slices.DeleteFunc(s.Members, func(m druidv1alpha1.EtcdMemberStatus) bool { return m.Name == name })
	}
}

// Unobserved stamps the generation before the Etcd's.
func Unobserved() Option {
	return func(_ string, generation int64, s *druidv1alpha1.EtcdStatus) {
		s.ObservedGeneration = new(generation - 1)
	}
}

// Observed stamps the generation given.
func Observed(generation int64) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		s.ObservedGeneration = new(generation)
	}
}

// SyncedAt writes the time of a status sync into every condition the sync
// writes, which leaves ScaleOperationComplete as it was
// (internal/health/condition/builder.go#L91-L128).
func SyncedAt(at time.Time) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		for i := range s.Conditions {
			if s.Conditions[i].Type != druidv1alpha1.ConditionTypeScaleOperationComplete {
				s.Conditions[i].LastUpdateTime = metav1.NewTime(at)
			}
		}
	}
}

// NotAllUpdated reports a member that does not run the Etcd's spec yet
// (internal/health/condition/check_all_members_updated.go#L48-L51), as a
// change from True, which moves the transition to the sync.
func NotAllUpdated() Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		i := slices.IndexFunc(s.Conditions, func(c druidv1alpha1.Condition) bool {
			return c.Type == druidv1alpha1.ConditionTypeAllMembersUpdated
		})
		c := &s.Conditions[i]
		c.Status, c.Reason, c.Message, c.LastTransitionTime = druidv1alpha1.ConditionFalse, "NotAllMembersUpdated", "At least one member is not yet updated", c.LastUpdateTime
	}
}

// LastError reports an error of the last reconcile
// (internal/controller/utils/etcdstatus.go#L76-L94).
func LastError(code druidapicommon.ErrorCode, description string) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		s.LastErrors = []druidapicommon.LastError{{Code: code, Description: description, ObservedAt: metav1.Now()}}
	}
}

// Scale reports a scale in flight for the reason given
// (internal/controller/etcd/reconcile_scale.go#L51-L96), and for an empty
// one a scale completed (internal/controller/etcd/reconcile_spec.go#L124-L144).
func Scale(reason string) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		complete := druidv1alpha1.Condition{
			Type: druidv1alpha1.ConditionTypeScaleOperationComplete, Status: druidv1alpha1.ConditionTrue, Reason: druidv1alpha1.ScaleOperationReasonNoScaleOperation,
			LastTransitionTime: metav1.Now(), LastUpdateTime: metav1.Now(),
		}
		if reason != "" {
			complete.Status, complete.Reason = druidv1alpha1.ConditionFalse, reason
		}
		put(s, complete)
	}
}

// BackupReady reports etcd-druid's BackupReady
// (internal/health/condition/check_backup_ready.go#L34-L125).
func BackupReady(status druidv1alpha1.ConditionStatus, reason, message string) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		put(s, druidv1alpha1.Condition{
			Type: druidv1alpha1.ConditionTypeBackupReady, Status: status, Reason: reason, Message: message, LastTransitionTime: metav1.Now(), LastUpdateTime: metav1.Now(),
		})
	}
}

// Ready is etcd-druid's Ready condition, a quorum of the members ready or
// not, turned so at transition and written at update
// (internal/health/condition/check_ready.go#L42-L56).
func Ready(quorate bool, transition, update time.Time) druidv1alpha1.Condition {
	ready := druidv1alpha1.Condition{
		Type: druidv1alpha1.ConditionTypeReady, Status: druidv1alpha1.ConditionFalse, Reason: "QuorumLost", Message: "The majority of ETCD members is not ready",
		LastTransitionTime: metav1.NewTime(transition), LastUpdateTime: metav1.NewTime(update),
	}
	if quorate {
		ready.Status, ready.Reason, ready.Message = druidv1alpha1.ConditionTrue, "Quorate", "The majority of ETCD members is ready"
	}
	return ready
}

// Condition writes a condition Ready gave.
func Condition(condition druidv1alpha1.Condition) Option {
	return func(_ string, _ int64, s *druidv1alpha1.EtcdStatus) {
		put(s, condition)
	}
}

// Run writes the last operation of a spec reconcile under run in state at, as
// etcd-druid writes one at the start and at the end of every spec reconcile
// (internal/controller/utils/etcdstatus.go#L45-L94).
func Run(ctx context.Context, c client.Client, namespace, cp, run string, state druidapicommon.LastOperationState, at time.Time) error {
	return lastOperation(ctx, c, namespace, cp, druidapicommon.LastOperation{RunID: run, Type: druidv1alpha1.LastOperationTypeReconcile, State: state, Description: "etcd-druid's stand-in", LastUpdateTime: metav1.NewTime(at)})
}

func lastOperation(ctx context.Context, c client.Client, namespace, cp string, last druidapicommon.LastOperation) error {
	content, err := json.Marshal(last)
	if err != nil {
		return err
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdName(cp), Namespace: namespace}}
	return c.Status().Patch(ctx, etcd, client.RawPatch(types.MergePatchType, []byte(`{"status":{"lastOperation":`+string(content)+`}}`)), client.FieldOwner("etcd-druid"))
}

// Served removes etcd-druid's annotation, as the end of every spec reconcile
// that succeeded does (internal/controller/etcd/reconcile_complete.go#L44-L55).
func Served(ctx context.Context, c client.Client, namespace, cp string) error {
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdName(cp), Namespace: namespace}}
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+druidv1alpha1.DruidOperationAnnotation+`":null}}}`))
	return c.Patch(ctx, etcd, patch, client.FieldOwner("etcd-druid"))
}

// FinishSnapshot writes the state an EtcdOpsTask of name ended in at
// (internal/controller/etcdopstask/utils.go#L86-L97).
func FinishSnapshot(ctx context.Context, c client.Client, namespace, name string, state druidv1alpha1.TaskState, at time.Time) error {
	task := &druidv1alpha1.EtcdOpsTask{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
		return err
	}
	task.Status.State = new(state)
	task.Status.LastTransitionTime = new(metav1.NewTime(at))
	return c.Status().Update(ctx, task)
}

// StartSnapshot writes that etcd-druid took up an EtcdOpsTask of name at
// (internal/controller/etcdopstask/utils.go#L91-L94).
func StartSnapshot(ctx context.Context, c client.Client, namespace, name string, at time.Time) error {
	task := &druidv1alpha1.EtcdOpsTask{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
		return err
	}
	task.Status.State, task.Status.StartedAt = new(druidv1alpha1.TaskStateInProgress), new(metav1.NewTime(at))
	return c.Status().Update(ctx, task)
}

// FinishCopy writes the condition an EtcdCopyBackupsTask of name ended with
// at, Succeeded or Failed, carried over from its Job's
// (internal/controller/etcdcopybackupstask/reconciler.go#L249-L274).
func FinishCopy(ctx context.Context, c client.Client, namespace, name string, conditionType druidv1alpha1.ConditionType, message string, at time.Time) error {
	task := &druidv1alpha1.EtcdCopyBackupsTask{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
		return err
	}
	task.Status.Conditions = []druidv1alpha1.Condition{{
		Type: conditionType, Status: druidv1alpha1.ConditionTrue, Reason: "Job" + string(conditionType), Message: message,
		LastTransitionTime: metav1.NewTime(at), LastUpdateTime: metav1.NewTime(at),
	}}
	return c.Status().Update(ctx, task)
}

// Etcd writes the Etcd of the ControlPlane cp, as the Datastore controller
// keeps it, with the quota and the resources of etcd given and nothing else
// a test reads: it creates it, or sets those two on the one there.
func Etcd(ctx context.Context, c client.Client, namespace, cp string, quota *resource.Quantity, resources corev1.ResourceRequirements) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		etcd := &druidv1alpha1.Etcd{}
		err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: contract.EtcdName(cp)}, etcd)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		etcd.Spec.Etcd.Quota, etcd.Spec.Etcd.Resources = quota, &resources
		if err == nil {
			return c.Update(ctx, etcd)
		}
		etcd.ObjectMeta = metav1.ObjectMeta{Namespace: namespace, Name: contract.EtcdName(cp)}
		etcd.Spec.Replicas, etcd.Spec.Labels = 1, map[string]string{lodiav1alpha1.ControlPlaneLabel: cp}
		return c.Create(ctx, etcd)
	})
}

// MemberPod creates the pod of member ordinal of the Etcd of the ControlPlane
// cp, with the labels etcd-druid's StatefulSet gives it
// (internal/component/statefulset/builder.go#L132-L138, #L205-L209), on a node
// and Running, so that only a forced deletion or a terminal phase ends it.
func MemberPod(ctx context.Context, c client.Client, namespace, cp string, ordinal int) (*corev1.Pod, error) {
	etcd := contract.EtcdName(cp)
	labels := druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: etcd})
	labels[druidv1alpha1.LabelComponentKey], labels[druidv1alpha1.LabelAppNameKey] = "etcd-statefulset", etcd
	return runningPod(ctx, c, namespace, etcd+"-"+strconv.Itoa(ordinal), labels)
}

// CopyPod creates a pod of the Job of the EtcdCopyBackupsTask task, with the
// labels etcd-druid gives it, the task's podLabels over its own while the
// task exists (internal/controller/etcdcopybackupstask/reconciler.go#L389-L400),
// Running.
func CopyPod(ctx context.Context, c client.Client, namespace, task string) (*corev1.Pod, error) {
	copied := &druidv1alpha1.EtcdCopyBackupsTask{}
	if err := client.IgnoreNotFound(c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: task}, copied)); err != nil {
		return nil, err
	}
	labels := map[string]string{
		druidv1alpha1.LabelComponentKey: "etcd-copy-backups-job",
		druidv1alpha1.LabelPartOfKey:    task,
		druidv1alpha1.LabelManagedByKey: druidv1alpha1.LabelManagedByValue,
		druidv1alpha1.LabelAppNameKey:   task + "-worker",
	}
	maps.Copy(labels, copied.Spec.PodLabels)
	return runningPod(ctx, c, namespace, task+"-worker-x1y2z", labels)
}

// CompactionJob creates the compaction Job of the Etcd of the ControlPlane
// cp, with the labels etcd-druid gives it
// (internal/controller/compaction/reconciler.go#L716-L724).
func CompactionJob(ctx context.Context, c client.Client, namespace, cp string) (*batchv1.Job, error) {
	etcd := contract.EtcdName(cp)
	labels := druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: etcd})
	labels[druidv1alpha1.LabelComponentKey], labels[druidv1alpha1.LabelAppNameKey] = "etcd-snapshot-compaction-job", druidv1alpha1.GetCompactionJobName(metav1.ObjectMeta{Name: etcd})
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: labels[druidv1alpha1.LabelAppNameKey], Namespace: namespace, Labels: labels},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: labels},
			Spec:       corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "compact-backup", Image: "etcdbrctl"}}},
		}},
	}
	return job, c.Create(ctx, job)
}

// HoldCopy puts etcd-druid's finalizer on the EtcdCopyBackupsTask name, which
// etcd-druid keeps until the task's Job is gone
// (internal/controller/etcdcopybackupstask/reconciler.go#L148-L212), and
// ReleaseCopy takes it off.
func HoldCopy(ctx context.Context, c client.Client, namespace, name string) error {
	return copyFinalizer(ctx, c, namespace, name, true)
}

func ReleaseCopy(ctx context.Context, c client.Client, namespace, name string) error {
	return copyFinalizer(ctx, c, namespace, name, false)
}

func copyFinalizer(ctx context.Context, c client.Client, namespace, name string, held bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		task := &druidv1alpha1.EtcdCopyBackupsTask{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
			return err
		}
		task.Finalizers = slices.DeleteFunc(task.Finalizers, func(f string) bool { return f == druidapicommon.EtcdFinalizerName })
		if held {
			task.Finalizers = append(task.Finalizers, druidapicommon.EtcdFinalizerName)
		}
		return c.Update(ctx, task)
	})
}

func runningPod(ctx context.Context, c client.Client, namespace, name string, labels map[string]string) (*corev1.Pod, error) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: labels},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "main", Image: "etcd-wrapper"}}},
	}
	if err := c.Create(ctx, pod); err != nil {
		return nil, err
	}
	pod.Status.Phase = corev1.PodRunning
	return pod, c.Status().Update(ctx, pod)
}
