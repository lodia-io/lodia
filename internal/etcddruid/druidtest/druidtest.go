// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package druidtest writes what etcd-druid v0.40.1 writes, for tests that run no etcd-druid.
// The paths in its comments are of that version.
package druidtest

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/gardener/etcd-druid/api/core/v1alpha1/crds"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	"go.lodia.io/lodia/internal/contract"
)

const (
	Namespace  = "druid-system"
	Deployment = "etcd-druid"
	Version    = "v0.40.1"
)

func CRDs() ([]*apiextensionsv1.CustomResourceDefinition, error) {
	// The minor of ENVTEST_K8S_VERSION.
	manifests, err := crds.GetAll("1.38")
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

// Install runs etcd-druid's Deployment, which reader, a user with the chart's Role, may read.
func Install(ctx context.Context, c client.Client, reader string) error {
	labels := map[string]string{"app.kubernetes.io/name": Deployment}
	druid := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: Deployment, Namespace: Namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd-druid", Image: "europe-docker.pkg.dev/gardener-project/releases/gardener/etcd-druid:" + Version}}},
			},
		},
	}
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: Namespace}},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "lodia-etcd-druid", Namespace: Namespace},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{appsv1.GroupName}, Resources: []string{"deployments"}, ResourceNames: []string{Deployment}, Verbs: []string{"get"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "lodia-etcd-druid", Namespace: Namespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "lodia-etcd-druid"},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: reader}},
		},
		druid,
	} {
		if err := c.Create(ctx, obj); err != nil {
			return err
		}
	}
	druid.Status = appsv1.DeploymentStatus{ObservedGeneration: druid.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	return c.Status().Update(ctx, druid)
}

// SetupWithManager has mgr serve every request that an Etcd be reconciled, through c.
func SetupWithManager(mgr ctrl.Manager, c client.Client) error {
	return ctrl.NewControllerManagedBy(mgr).Named("etcd-druid").For(&druidv1alpha1.Etcd{}).Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		cp, ok := contract.ControlPlaneOfEtcd(req.Name)
		if !ok {
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, Serve(ctx, c, req.Namespace, cp)
	}))
}

var serving sync.Mutex

// Serve is a spec reconcile and the roll after it, for an Etcd that asks for one: every member runs the spec and is ready.
func Serve(ctx context.Context, c client.Client, namespace, cp string) error {
	// So a test that has served a request and then writes a status finds no other pass on its way over it.
	serving.Lock()
	defer serving.Unlock()
	etcd := &druidv1alpha1.Etcd{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: contract.EtcdName(cp)}, etcd); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !etcd.DeletionTimestamp.IsZero() || !druidv1alpha1.HasReconcileOperationAnnotation(etcd.ObjectMeta) {
		return nil
	}
	sts, err := StatefulSet(ctx, c, etcd)
	if err != nil {
		return err
	}
	members := etcd.Spec.Replicas
	if *sts.Spec.Replicas != members {
		sts.Spec.Replicas = new(members)
		if err := c.Update(ctx, sts); err != nil {
			return err
		}
	}
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation, Replicas: members, ReadyReplicas: members, CurrentReplicas: members, UpdatedReplicas: members, AvailableReplicas: members,
	}
	if err := c.Status().Update(ctx, sts); err != nil {
		return err
	}
	options := []Option{Members(members, members)}
	for ordinal := range members {
		options = append(options, Member(int(ordinal), druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"))
	}
	if err := SetStatus(ctx, c, namespace, cp, options...); err != nil {
		return err
	}
	if err := Run(ctx, c, namespace, cp, string(uuid.NewUUID()), druidv1alpha1.LastOperationStateSucceeded, time.Now()); err != nil {
		return err
	}
	return Served(ctx, c, namespace, cp)
}

type Option func(etcd string, s *druidv1alpha1.EtcdStatus)

// SetStatus writes the status of an Etcd that etcd-druid has reconciled, with one member that is ready, and then applies the options.
// The StatefulSet gets the same count of members before, since the Etcd's is a copy of it.
func SetStatus(ctx context.Context, c client.Client, namespace, cp string, options ...Option) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		etcd := &druidv1alpha1.Etcd{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: contract.EtcdName(cp)}, etcd); err != nil {
			return err
		}
		// etcd-druid stamps the generation (internal/controller/etcd/reconcile_complete.go#L33-L41), counts the StatefulSet's pods (internal/controller/etcd/reconcile_status.go#L70-L92) and lists the members by their Leases (internal/health/etcdmember/check_ready.go#L59-L111).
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
			option(etcd.Name, &etcd.Status)
		}
		if err := countMembers(ctx, c, etcd); err != nil {
			return err
		}
		return c.Status().Update(ctx, etcd)
	})
}

func countMembers(ctx context.Context, c client.Client, etcd *druidv1alpha1.Etcd) error {
	sts, err := StatefulSet(ctx, c, etcd)
	if err != nil {
		return err
	}
	s, replicas, ready := &sts.Status, etcd.Status.Replicas, etcd.Status.ReadyReplicas
	// etcd-druid sets no minReadySeconds (internal/component/statefulset/builder.go#L125-L162), so a member that is ready is available.
	s.Replicas, s.CurrentReplicas, s.ReadyReplicas, s.AvailableReplicas = replicas, replicas, ready, ready
	s.UpdatedReplicas = min(s.UpdatedReplicas, replicas)
	return c.Status().Update(ctx, sts)
}

// StatefulSet is the Etcd's, which it creates with an empty pod if there is none (internal/component/statefulset/builder.go#L125-L162).
// One of a deleted Etcd goes first, as etcd-druid deletes it before it lets its Etcd go (internal/controller/etcd/reconcile_delete.go).
func StatefulSet(ctx context.Context, c client.Client, etcd *druidv1alpha1.Etcd) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{}
	err := c.Get(ctx, client.ObjectKeyFromObject(etcd), sts)
	switch {
	case err == nil && metav1.IsControlledBy(sts, etcd):
		return sts, nil
	case err == nil:
		if err := c.Delete(ctx, sts, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			return nil, err
		}
	case !apierrors.IsNotFound(err):
		return nil, err
	}
	selector := druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)
	labels := maps.Clone(selector)
	labels[druidv1alpha1.LabelComponentKey], labels[druidv1alpha1.LabelAppNameKey] = "etcd-statefulset", etcd.Name
	sts = &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: etcd.Name, Namespace: etcd.Namespace, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(etcd.ObjectMeta)},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: new(etcd.Spec.Replicas), Selector: &metav1.LabelSelector{MatchLabels: selector}, ServiceName: druidv1alpha1.GetPeerServiceName(etcd.ObjectMeta),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Image: "etcd"}}},
			},
		},
	}
	return sts, c.Create(ctx, sts)
}

// synced are the conditions of etcd-druid's checks (internal/health/status/check.go#L36-L44).
// Each keeps its transition time while its status holds (internal/health/condition/builder.go#L91-L117).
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
	// Only with a store (internal/health/condition/check_backup_ready.go#L43-L47).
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

// Members has the Etcd Ready only while every pod is (internal/controller/etcd/reconcile_status.go#L73-L78).
func Members(replicas, ready int32) Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
		s.Replicas, s.CurrentReplicas, s.ReadyReplicas, s.Ready = replicas, replicas, ready, new(ready == replicas)
	}
}

func Member(ordinal int, status druidv1alpha1.EtcdMemberConditionStatus, reason string) Option {
	return func(etcd string, s *druidv1alpha1.EtcdStatus) {
		name := etcd + "-" + strconv.Itoa(ordinal)
		if i := slices.IndexFunc(s.Members, func(m druidv1alpha1.EtcdMemberStatus) bool { return m.Name == name }); i >= 0 {
			s.Members[i].Status, s.Members[i].Reason = status, reason
			return
		}
		s.Members = append(s.Members, druidv1alpha1.EtcdMemberStatus{Name: name, Status: status, Reason: reason, LastTransitionTime: metav1.Now()})
	}
}

// Unlisted is for a member that never renewed its Lease (internal/health/etcdmember/check_ready.go#L70-L78).
func Unlisted(ordinal int) Option {
	return func(etcd string, s *druidv1alpha1.EtcdStatus) {
		name := etcd + "-" + strconv.Itoa(ordinal)
		s.Members = slices.DeleteFunc(s.Members, func(m druidv1alpha1.EtcdMemberStatus) bool { return m.Name == name })
	}
}

func Observed(generation int64) Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
		s.ObservedGeneration = new(generation)
	}
}

func SyncedAt(at time.Time) Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
		for i := range s.Conditions {
			// A sync leaves this one as it was (internal/health/condition/builder.go#L91-L128).
			if s.Conditions[i].Type != druidv1alpha1.ConditionTypeScaleOperationComplete {
				s.Conditions[i].LastUpdateTime = metav1.NewTime(at)
			}
		}
	}
}

// NotAllUpdated is for a member that does not run the spec yet (internal/health/condition/check_all_members_updated.go#L48-L51).
// The condition was True before, so its transition is at the sync.
func NotAllUpdated() Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
		i := slices.IndexFunc(s.Conditions, func(c druidv1alpha1.Condition) bool {
			return c.Type == druidv1alpha1.ConditionTypeAllMembersUpdated
		})
		c := &s.Conditions[i]
		c.Status, c.Reason, c.Message, c.LastTransitionTime = druidv1alpha1.ConditionFalse, "NotAllMembersUpdated", "At least one member is not yet updated", c.LastUpdateTime
	}
}

// LastError is of the last reconcile (internal/controller/utils/etcdstatus.go#L76-L94).
func LastError(code druidapicommon.ErrorCode, description string) Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
		s.LastErrors = []druidapicommon.LastError{{Code: code, Description: description, ObservedAt: metav1.Now()}}
	}
}

// Scale is in flight with a reason (internal/controller/etcd/reconcile_scale.go#L51-L96), and completed without one (internal/controller/etcd/reconcile_spec.go#L124-L144).
func Scale(reason string) Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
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

// Ready is etcd-druid's condition (internal/health/condition/check_ready.go#L42-L56).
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

func Condition(condition druidv1alpha1.Condition) Option {
	return func(_ string, s *druidv1alpha1.EtcdStatus) {
		put(s, condition)
	}
}

// Run is what etcd-druid writes at the start and at the end of a spec reconcile (internal/controller/utils/etcdstatus.go#L45-L94).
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

// Served is the end of a spec reconcile that succeeded (internal/controller/etcd/reconcile_complete.go#L44-L55).
func Served(ctx context.Context, c client.Client, namespace, cp string) error {
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdName(cp), Namespace: namespace}}
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+druidv1alpha1.DruidOperationAnnotation+`":null}}}`))
	return c.Patch(ctx, etcd, patch, client.FieldOwner("etcd-druid"))
}

// FinishSnapshot is the end of an EtcdOpsTask (internal/controller/etcdopstask/utils.go#L86-L97).
func FinishSnapshot(ctx context.Context, c client.Client, namespace, name string, state druidv1alpha1.TaskState, at time.Time) error {
	task := &druidv1alpha1.EtcdOpsTask{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
		return err
	}
	task.Status.State = new(state)
	task.Status.LastTransitionTime = new(metav1.NewTime(at))
	return c.Status().Update(ctx, task)
}

// StartSnapshot is the admission of an EtcdOpsTask (internal/controller/etcdopstask/utils.go#L91-L94).
func StartSnapshot(ctx context.Context, c client.Client, namespace, name string, at time.Time) error {
	task := &druidv1alpha1.EtcdOpsTask{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
		return err
	}
	task.Status.State, task.Status.StartedAt = new(druidv1alpha1.TaskStateInProgress), new(metav1.NewTime(at))
	return c.Status().Update(ctx, task)
}

// FinishCopy writes the condition that etcd-druid carries over from the Job (internal/controller/etcdcopybackupstask/reconciler.go#L249-L274).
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

// Saved is what the sidecar writes into a snapshot Lease.
type Saved struct {
	At time.Time
	// Revision is the last one of the newest snapshot of the Lease's kind.
	Revision int64
}

// SnapshotLeases are the two that etcd-druid creates with a store, without a time or a holder (internal/component/snapshotlease/snapshotlease.go#L85-L108).
// The sidecar then writes the time of the last full snapshot into one, and of the last period into the other.
func SnapshotLeases(ctx context.Context, c client.Client, namespace, cp string, full, delta *Saved) error {
	etcd := metav1.ObjectMeta{Name: contract.EtcdName(cp)}
	for name, saved := range map[string]*Saved{druidv1alpha1.GetFullSnapshotLeaseName(etcd): full, druidv1alpha1.GetDeltaSnapshotLeaseName(etcd): delta} {
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
		if err := client.IgnoreAlreadyExists(c.Create(ctx, lease)); err != nil {
			return err
		}
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := c.Get(ctx, client.ObjectKeyFromObject(lease), lease); err != nil {
				return err
			}
			lease.Spec = coordinationv1.LeaseSpec{}
			if saved != nil {
				lease.Spec = coordinationv1.LeaseSpec{RenewTime: new(metav1.NewMicroTime(saved.At)), HolderIdentity: new(strconv.FormatInt(saved.Revision, 10))}
			}
			return c.Update(ctx, lease)
		}); err != nil {
			return err
		}
	}
	return nil
}

// MemberPod has the labels of etcd-druid's StatefulSet (internal/component/statefulset/builder.go#L134-L140, #L207-L211).
func MemberPod(ctx context.Context, c client.Client, namespace, cp string, ordinal int) (*corev1.Pod, error) {
	etcd := contract.EtcdName(cp)
	labels := druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: etcd})
	labels[druidv1alpha1.LabelComponentKey], labels[druidv1alpha1.LabelAppNameKey] = "etcd-statefulset", etcd
	return runningPod(ctx, c, namespace, etcd+"-"+strconv.Itoa(ordinal), labels)
}

// CopyPod has etcd-druid's labels, and the task's podLabels over them (internal/controller/etcdcopybackupstask/reconciler.go#L389-L400).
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

// CompactionJob has etcd-druid's labels (internal/controller/compaction/reconciler.go#L716-L724).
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

// HoldCopy puts etcd-druid's finalizer on a copy task, which stays until its Job is gone (internal/controller/etcdcopybackupstask/reconciler.go#L148-L212).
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
		// On a node, so that only a forced deletion or a terminal phase ends the pod.
		Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "main", Image: "etcd-wrapper"}}},
	}
	if err := c.Create(ctx, pod); err != nil {
		return nil, err
	}
	pod.Status.Phase = corev1.PodRunning
	return pod, c.Status().Update(ctx, pod)
}

// BackupRestore is the sidecar's container and its store's Secret volume, as etcd-druid renders them of etcd, without the data volume.
// The flags, variables and mount are the store's
// (internal/component/statefulset/builder.go#L405-L436, #L522-L526, #L554-L564, #L344-L367, #L882-L922, internal/store/store.go#L109-L150).
func BackupRestore(etcd *druidv1alpha1.Etcd) (corev1.Container, corev1.Volume) {
	store := etcd.Spec.Backup.Store
	provider := string(ptr.Deref(store.Provider, ""))
	args := []string{"server", "--server-port=8080", "--enable-snapshot-lease-renewal=true", "--storage-provider=" + provider, "--store-prefix=" + store.Prefix}
	if store.EndpointOverride != nil {
		args = append(args, "--store-endpoint-override="+*store.EndpointOverride)
	}
	quota := int64(8 << 30)
	if etcd.Spec.Etcd.Quota != nil {
		quota = etcd.Spec.Etcd.Quota.Value()
	}
	args = append(args, "--data-dir=/var/etcd/data/new.etcd", "--embedded-etcd-quota-bytes="+strconv.FormatInt(quota, 10))
	credentials, mountPath := "AWS_APPLICATION_CREDENTIALS", "/var/etcd-backup"
	switch provider {
	case "GCS":
		credentials, mountPath = "GOOGLE_APPLICATION_CREDENTIALS", "/var/.gcp/"
	case "ABS":
		credentials = "AZURE_APPLICATION_CREDENTIALS"
	case "Swift":
		credentials = "OPENSTACK_APPLICATION_CREDENTIALS"
	}
	credentialsPath := mountPath
	if provider == "GCS" {
		credentialsPath += "serviceaccount.json"
	}
	return corev1.Container{
		Name:  "backup-restore",
		Image: "europe-docker.pkg.dev/gardener-project/releases/gardener/etcdbrctl:v0.46.0",
		Args:  args,
		Env: []corev1.EnvVar{
			{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
			{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
			{Name: "STORAGE_CONTAINER", Value: ptr.Deref(store.Container, "")},
			{Name: credentials, Value: credentialsPath},
		},
		Resources:    ptr.Deref(etcd.Spec.Backup.Resources, corev1.ResourceRequirements{}),
		VolumeMounts: []corev1.VolumeMount{{Name: "etcd-backup-secret", MountPath: mountPath}},
	}, corev1.Volume{
		Name:         "etcd-backup-secret",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: store.SecretRef.Name, DefaultMode: new(int32(0o640))}},
	}
}

// RunMembers writes the containers of etcd and of its sidecar into the template of etcd's StatefulSet, and the members, each ready or not, as pods of that template.
// The scheduling constraints are the Etcd's (internal/component/statefulset/builder.go#L182-L184).
func RunMembers(ctx context.Context, c client.Client, etcd *druidv1alpha1.Etcd, ready ...bool) error {
	sidecar, volume := BackupRestore(etcd)
	labels := druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)
	labels[druidv1alpha1.LabelComponentKey], labels[druidv1alpha1.LabelAppNameKey] = "etcd-statefulset", etcd.Name
	spec := corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "etcd", Image: "europe-docker.pkg.dev/gardener-project/releases/gardener/etcd-wrapper:v0.8.5", Resources: ptr.Deref(etcd.Spec.Etcd.Resources, corev1.ResourceRequirements{})},
			sidecar,
		},
		Volumes:     []corev1.Volume{volume},
		Tolerations: etcd.Spec.SchedulingConstraints.Tolerations,
		Affinity:    etcd.Spec.SchedulingConstraints.Affinity,
	}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sts, err := StatefulSet(ctx, c, etcd)
		if err != nil {
			return err
		}
		template := &sts.Spec.Template.Spec
		template.Containers, template.Tolerations, template.Affinity = spec.Containers, spec.Tolerations, spec.Affinity
		template.Volumes = append(slices.DeleteFunc(template.Volumes, func(v corev1.Volume) bool { return v.Name == volume.Name }), volume)
		return c.Update(ctx, sts)
	}); err != nil {
		return err
	}
	for i, isReady := range ready {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: etcd.Name + "-" + strconv.Itoa(i), Namespace: etcd.Namespace}}
		if err := client.IgnoreNotFound(c.Delete(ctx, pod, client.GracePeriodSeconds(0))); err != nil {
			return err
		}
		pod.Labels, pod.Spec = labels, *spec.DeepCopy()
		pod.Spec.NodeName = "node-1"
		if err := c.Create(ctx, pod); err != nil {
			return err
		}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		if isReady {
			pod.Status.Conditions[0].Status = corev1.ConditionTrue
		}
		if err := c.Status().Update(ctx, pod); err != nil {
			return err
		}
	}
	return nil
}
