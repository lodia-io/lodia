// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package datastore is the Datastore controller, with the backup reconciler and the sampler of etcd.
package datastore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	clientv3 "go.etcd.io/etcd/client/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statusapply"
	"go.lodia.io/lodia/internal/wake"
)

const (
	Name         = "datastore"
	FieldManager = "lodia/" + Name
)

// maxRevision is the MaxLength of status.datastore.operatorRevision.
const maxRevision = 128

type Reconciler struct {
	client.Client
	// Reader must not be a cache.
	Reader client.Reader
	Events events.EventRecorder
	Druid  *etcddruid.Engine
	// Revision is the running operator's, granted or not.
	Revision          string
	OperatorNamespace string
	Network           egress.Network
	// Resources are the operator configuration's defaults.resources.
	Resources  map[string]lodiav1alpha1.Resources
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock
	Latches    *Latches
	Store      Store
	// Places are the backup reconciler's, too.
	Places        *rehearsal.Places
	OperatorImage string
	// Sample gives the size of the database that a rehearsal restores, if the etcd was sampled.
	Sample func(key types.NamespacedName, uid types.UID) (EtcdSample, bool)

	written consistency.Writes
}

type Store interface {
	Delete(ctx context.Context, location objectstore.Location, credentials objectstore.Credentials) (objectstore.Progress, error)
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	certificates, err := predicate.LabelSelectorPredicate(metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{{Key: lodiav1alpha1.EtcdCertificatesLabel, Operator: metav1.LabelSelectorOpExists}},
	})
	if err != nil {
		return err
	}
	backupCopy := predicate.NewPredicateFuncs(func(secret client.Object) bool {
		cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
		return ok && secret.GetName() == lodiav1alpha1.EtcdBackupSecret.Name(cp)
	})
	caBundle := predicate.NewPredicateFuncs(func(secret client.Object) bool {
		cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
		return ok && secret.GetName() == lodiav1alpha1.CABundleSecret.Name(cp)
	})
	etcdPolicy := predicate.NewPredicateFuncs(func(policy client.Object) bool {
		cp, ok := policy.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
		return ok && slices.Contains(etcddruid.PolicyNames(cp), policy.GetName())
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(datastoreWatch)).
		Owns(r.Druid.StoreObject(), builder.WithPredicates(r.Druid.StoreChanged())).
		Watches(r.Druid.RolloutObject(), handler.EnqueueRequestsFromMapFunc(r.Druid.ControlPlaneOf), builder.OnlyMetadata).
		Owns(&networkingv1.NetworkPolicy{}, builder.WithPredicates(etcdPolicy)).
		Owns(r.Druid.CopyTaskObject()).
		Owns(r.Druid.SnapshotTaskObject()).
		Owns(&batchv1.Job{}).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(controlPlaneOf), builder.WithPredicates(predicate.Or(certificates, backupCopy, caBundle))).
		Watches(&lodiav1alpha1.DatastoreClass{}, handler.EnqueueRequestsFromMapFunc(r.controlPlanesUsing)).
		Watches(&lodiav1alpha1.Backup{}, handler.EnqueueRequestsFromMapFunc(restore.RestoresOf(r.Client))).
		WatchesRawSource(source.Channel(r.Latches.told, &handler.EnqueueRequestForObject{})).
		Complete(r)
}

var datastoreWatch = wake.On(datastoreReads, datastoreWakes)

func datastoreReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp, lodiav1alpha1.KeepSnapshotsAnnotation)
	if target := cp.Status.Target; target != nil {
		c.Status.Target = &lodiav1alpha1.Target{OperatorRevision: target.OperatorRevision, DatastoreClass: target.DatastoreClass}
	}
	if components := cp.Status.Components; components != nil {
		detected := func(component lodiav1alpha1.ComponentStatus) lodiav1alpha1.ComponentStatus {
			return lodiav1alpha1.ComponentStatus{MemberRestoreDetectionTime: component.MemberRestoreDetectionTime.DeepCopy()}
		}
		c.Status.Components = &lodiav1alpha1.ComponentsStatus{
			APIServer:         lodiav1alpha1.APIServerStatus{ComponentStatus: detected(components.APIServer.ComponentStatus)},
			ControllerManager: detected(components.ControllerManager),
			Scheduler:         detected(components.Scheduler),
		}
	}
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Whole, lodiav1alpha1.ConditionBackupReady: wake.Whole})
	c.Status.Restore = cp.Status.Restore
	c.Status.MemberRestore = *cp.Status.MemberRestore.DeepCopy()
	c.Status.Snapshots = cp.Status.Snapshots
	c.Status.Datastore = *cp.Status.Datastore.DeepCopy()
	return c
}

func datastoreWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c, lodiav1alpha1.DatastoreFinalizer)
	// A pass only writes it back, or compares it to skip a write (applyStatus).
	c.Status.Datastore = lodiav1alpha1.DatastoreStatus{}
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{
		lodiav1alpha1.ConditionDatastoreReady: wake.Status | wake.Reason,
		lodiav1alpha1.ConditionBackupReady:    wake.Status | wake.Reason,
	})
	return c
}

func controlPlaneOf(_ context.Context, secret client.Object) []reconcile.Request {
	name, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: secret.GetNamespace(), Name: name}}}
}

func (r *Reconciler) controlPlanesUsing(ctx context.Context, class client.Object) []reconcile.Request {
	controlPlanes := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, controlPlanes); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes of a DatastoreClass", "class", class.GetName())
		return nil
	}
	var requests []reconcile.Request
	for i := range controlPlanes.Items {
		cp := &controlPlanes.Items[i]
		// Also one that names no class, since the default may have moved.
		if name := cp.Spec.DatastoreClassName; name == "" || name == class.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		}
	}
	return requests
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=lodia.io,resources=datastoreclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch;create;patch;delete
// No call needs the delete on secrets and networkpolicies.
// Without it OwnerReferencesPermissionEnforcement refuses the ownerRef of an adoption.
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=list;patch;delete
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// The chart writes the get on etcd-druid's Deployment as a Role in its namespace, which no marker can name.

// Reconcile ends a pass that conflicts without an error, and the next one decides again from a new read.
// A second try of the same write would land what the old read decided.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, cp); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		r.Druid.Forget(req.NamespacedName)
		r.written.Forget(req.NamespacedName)
		err := r.releaseCopy(ctx, req.Namespace, req.Name, r.goneController(ctx, req.Namespace, req.Name))
		if errors.As(err, new(conflicted)) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	cp = datastoreReads(cp)
	if ptr.Deref(cp.Spec.Paused, false) {
		return ctrl.Result{}, nil
	}
	l, err := r.lock(ctx, cp)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if l == nil {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	result, err := r.reconcile(ctx, cp, l)
	if errors.As(err, new(conflicted)) {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	return result, err
}

type conflicted struct{ error }

func (r *Reconciler) reconcile(ctx context.Context, cp *lodiav1alpha1.ControlPlane, l *lock) (ctrl.Result, error) {
	if !cp.DeletionTimestamp.IsZero() {
		requeueAfter, err := r.finalize(ctx, cp, l)
		return ctrl.Result{RequeueAfter: requeueAfter}, err
	}
	// A rehearsal's step waits for the pass after the one that writes True: it dials the etcd, and the API server's start waits for that write.
	// So this is read before applyStatus puts the pass's own conditions into cp.
	wasReady := meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if !controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
		err := r.setFinalizer(ctx, cp, l, true)
		switch {
		case apierrors.IsNotFound(err):
			return ctrl.Result{}, nil
		case apierrors.IsConflict(err):
			return ctrl.Result{RequeueAfter: consistency.Stale}, nil
		case err != nil:
			return ctrl.Result{}, err
		}
	}
	if meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady) == nil {
		first := statusapply.FirstPass(cp, lodiav1alpha1.ConditionDatastoreReady)
		backup := first
		backup.Type = lodiav1alpha1.ConditionBackupReady
		if err := r.applyStatus(ctx, cp, l, cp.Status.Datastore, cp.Status.Snapshots, cp.Status.Restore, first, backup); err != nil {
			return ctrl.Result{}, err
		}
	}
	if granted(cp) == "" {
		return ctrl.Result{}, r.waitForTarget(ctx, cp, l)
	}
	out, err := r.reconcileEtcd(ctx, cp)
	if out == nil {
		return ctrl.Result{}, err
	}
	if out.etcd != nil {
		blocked, policyErr := r.applyMembersPolicy(ctx, cp, out.etcd, out.tried)
		if blocked == nil && policyErr != nil {
			return ctrl.Result{}, errors.Join(err, policyErr)
		}
		if blocked != nil {
			out.requeueAfter = cmp.Or(out.requeueAfter, time.Minute)
			out.condition = statusapply.Refusing(out.condition, *blocked)
			out.condition.ObservedGeneration = statusapply.Described(cp, out.condition.Type)
		}
		err = errors.Join(err, policyErr)
	}
	ready := out.tried.on(out.condition)
	if out.tried != nil {
		err = errors.Join(err, out.tried.refusals)
	}
	backup, wake, backupErr := r.backupReady(ctx, cp, out.etcd, wasReady && ready.Status == metav1.ConditionTrue)
	err = errors.Join(err, backupErr)
	if r.held(cp) {
		ready.ObservedGeneration, backup.ObservedGeneration = statusapply.Described(cp, ready.Type), statusapply.Described(cp, backup.Type)
	}
	ready = r.memberRestored(cp, l, ready)
	snapshots := snapshotsStatus(cp, out.etcd)
	if out.snapshots != nil {
		snapshots = *out.snapshots
	}
	if statusErr := r.applyStatus(ctx, cp, l, datastoreStatus(cp, out.etcd, out.rollout, out.applied), snapshots, out.restore, ready, backup); statusErr != nil || err != nil {
		// A conflict yields to the pass's own error, which is logged and counted.
		if err != nil && errors.As(statusErr, new(conflicted)) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, errors.Join(err, statusErr)
	}
	return ctrl.Result{RequeueAfter: sooner(out.requeueAfter, wake)}, nil
}

// lock is what every status apply of a pass carries.
// A write conflicts once another has landed since the copy that decided it, a previous leader's included.
type lock struct {
	key types.NamespacedName
	// version is that of the pass's copy, or of its own last write.
	version string
	// record is status.memberRestore.
	record lodiav1alpha1.MemberRestoreStatus
	// writes is the latch of the record, dropped once that has landed.
	writes *latch
}

// lock returns none while the cache is behind the controller's own last write.
func (r *Reconciler) lock(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*lock, error) {
	key := client.ObjectKeyFromObject(cp)
	// The latch before the base's read: a record that replaces the one read here was then written after the restore that the latch tells.
	taken, latched := r.Latches.take(key)
	usable, err := r.written.Usable(ctx, r.Reader, cp)
	if err != nil {
		return nil, fmt.Errorf("read ControlPlane %s: %w", cp.Name, err)
	}
	if !usable {
		return nil, nil
	}
	l := &lock{key: key, version: cp.ResourceVersion, record: cp.Status.MemberRestore}
	if !latched || taken.uid != cp.UID {
		return l, nil
	}
	base := taken.base
	if !taken.based {
		// Live, since the leader before may have written a record that the cache does not hold yet.
		current, err := consistency.Live(ctx, r.Reader, cp)
		if err != nil {
			return nil, fmt.Errorf("read ControlPlane %s: %w", cp.Name, err)
		}
		base = current.Status.MemberRestore
		r.Latches.setBase(key, taken, base)
	}
	record := taken.record(base)
	// Any other record stays, since the roll for it serves this restore, too.
	// A cached one older than the base is never written back: the lock is on the cached version, so the write conflicts.
	switch {
	case same(cp.Status.MemberRestore, base):
		l.record, l.writes = record, &taken
	case same(cp.Status.MemberRestore, record):
		r.Latches.drop(key, taken)
	}
	return l, nil
}

// memberRestored turns Ready into MemberRestored until the record was reported once and its roll is done.
func (r *Reconciler) memberRestored(cp *lodiav1alpha1.ControlPlane, l *lock, ready metav1.Condition) metav1.Condition {
	record := l.record
	// @todo: end MemberRestored at its first report for a member restored from snapshots once etcd-backup-restore restores with RevisionBump and MarkCompacted; one that starts empty still waits for the roll (todo.md).
	if record == (lodiav1alpha1.MemberRestoreStatus{}) || ready.Status != metav1.ConditionTrue || ready.Reason != lodiav1alpha1.ReasonReady || record.ReportTime != nil && rolled(cp, record.DetectionTime) {
		return ready
	}
	if record.ReportTime == nil {
		reported := record
		reported.ReportTime = new(metav1.NewTime(r.Clock.Now()).Rfc3339Copy())
		l.record = reported
	}
	ready.Reason, ready.Message = lodiav1alpha1.ReasonMemberRestored, restoredMessage(record)
	return ready
}

func rolled(cp *lodiav1alpha1.ControlPlane, detectionTime metav1.Time) bool {
	c := cp.Status.Components
	if c == nil {
		return false
	}
	for _, component := range []lodiav1alpha1.ComponentStatus{c.APIServer.ComponentStatus, c.ControllerManager, c.Scheduler} {
		if component.MemberRestoreDetectionTime == nil || !component.MemberRestoreDetectionTime.Equal(&detectionTime) {
			return false
		}
	}
	return true
}

func restoredMessage(record lodiav1alpha1.MemberRestoreStatus) string {
	at := record.DetectionTime.UTC().Format(time.RFC3339)
	const roll = "Lodia rolls the API server, then the controller manager and the scheduler"
	if record.From == lodiav1alpha1.MemberRestoreFromEmpty {
		return fmt.Sprintf("member %s was found started empty at %s: every write is lost and the tenant's cluster starts again from nothing; %s", record.Member, at, roll)
	}
	return fmt.Sprintf("member %s was found restored from the store's snapshots at %s: the writes etcd acknowledged after the last delta snapshot are lost; %s", record.Member, at, roll)
}

// held says whether cp waits for the grant of the running operator revision (docs/decisions/release-by-grant.md).
func (r *Reconciler) held(cp *lodiav1alpha1.ControlPlane) bool {
	return granted(cp) != r.Revision
}

func granted(cp *lodiav1alpha1.ControlPlane) string {
	if cp.Status.Target == nil {
		return ""
	}
	return cp.Status.Target.OperatorRevision
}

func (r *Reconciler) waitForTarget(ctx context.Context, cp *lodiav1alpha1.ControlPlane, l *lock) error {
	waiting := notReady(lodiav1alpha1.ReasonWaitingForTarget, "waiting for Lifecycle to set status.target.operatorRevision")
	backup := waiting
	backup.Type = lodiav1alpha1.ConditionBackupReady
	return r.applyStatus(ctx, cp, l, cp.Status.Datastore, cp.Status.Snapshots, cp.Status.Restore,
		statusapply.Wait(cp, meta.FindStatusCondition(cp.Status.Conditions, waiting.Type), waiting),
		statusapply.Wait(cp, meta.FindStatusCondition(cp.Status.Conditions, backup.Type), backup))
}

// outcome is what a pass reports. A nil one writes no status, and a refusal has an error beside it.
type outcome struct {
	etcd    *etcddruid.Store
	rollout *etcddruid.Rollout
	// applied says that etcd is the answer to this pass's apply.
	// The cache's can be older than the class that the last pass reported.
	applied bool
	tried   *trial
	restore lodiav1alpha1.RestoreStatus
	// snapshots, when set, is recorded in place of what snapshotsStatus gives.
	snapshots    *lodiav1alpha1.SnapshotLocation
	condition    metav1.Condition
	requeueAfter time.Duration
}

type pass struct {
	cp           *lodiav1alpha1.ControlPlane
	current      *etcddruid.Store
	claims       []corev1.PersistentVolumeClaim
	class        *lodiav1alpha1.DatastoreClass
	secrets      []metav1.PartialObjectMetadata
	generation   int
	namespaceUID types.UID
	rollout      *etcddruid.Rollout
	check        restoreCheck
	members      int32
	rendered     *etcddruid.Store
	// copied says that rendered is the stored Etcd, which a held pass applies, and keep that the Etcd keeps what its class gave it.
	copied, keep bool
	// tried is set where trying says so, also in a granted pass, which tries nothing.
	tried *trial
	// held is a note for DatastoreReady. It and refusal are reported whichever step the pass ends on.
	held        string
	heldFor     time.Duration
	refusal     error
	jobPolicies []metav1.Condition
	// heldReason is DatastoreReady's reason while the class is held for its credentials and the condition is True.
	// A False one keeps its own reason. Under heldReason Lifecycle grants no slot, and fails a change in one.
	heldReason string
}

func (r *Reconciler) reconcileEtcd(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*outcome, error) {
	p := &pass{cp: cp}
	if trying(cp) {
		p.tried = &trial{}
	}
	out, err := r.takeSteps(ctx, p)
	if out != nil {
		out.restore = cmp.Or(out.restore, cp.Status.Restore)
		out.condition.Message = note(out.condition.Message, p.held)
		out.tried = p.tried
		foldJobPolicies(cp, out, p.jobPolicies)
	}
	return out, errors.Join(err, p.refusal)
}

func foldJobPolicies(cp *lodiav1alpha1.ControlPlane, out *outcome, blocked []metav1.Condition) {
	for i, c := range blocked {
		// Another owner's policy may be outside the cache, and then brings no event.
		out.requeueAfter = cmp.Or(out.requeueAfter, time.Minute)
		if out.etcd == nil && i == 0 {
			out.condition = c
			continue
		}
		out.condition = statusapply.Refusing(out.condition, c)
		if out.etcd != nil {
			out.condition.ObservedGeneration = statusapply.Described(cp, out.condition.Type)
		}
	}
}

func (r *Reconciler) takeSteps(ctx context.Context, p *pass) (*outcome, error) {
	if out, err := r.readInputs(ctx, p); out != nil || err != nil {
		return out, err
	}
	if err := r.applyJobPolicies(ctx, p); err != nil {
		return nil, err
	}
	if out, err := r.holdClass(ctx, p); out != nil || err != nil {
		return out, err
	}
	if err := r.renderEtcd(ctx, p); err != nil {
		return nil, err
	}
	if out, err := r.gateFirstEtcd(ctx, p); out != nil || err != nil {
		return out, err
	}
	return r.applyEtcd(ctx, p)
}

func (r *Reconciler) readInputs(ctx context.Context, p *pass) (*outcome, error) {
	cp := p.cp
	current, err := r.Druid.Current(ctx, r.Client, r.Reader, cp)
	if err != nil {
		return nil, err
	}
	// The apply would take over an Etcd of another ControlPlane's or of nobody's, and this one would start on another tenant's data.
	if current != nil && !current.ControlledBy(cp) {
		return &outcome{condition: notReady(lodiav1alpha1.ReasonVolumesExist, current.Foreign()), requeueAfter: time.Minute}, nil
	}
	p.current = current
	if p.rollout, err = r.Druid.Rollout(ctx, r.Reader, current); err != nil {
		return nil, err
	}
	if current == nil {
		if p.claims, err = r.claims(ctx, cp); err != nil {
			return nil, err
		}
	}
	name, byClaims := className(cp, current, p.claims)
	class, unresolved, err := r.class(ctx, name, byClaims)
	if err != nil {
		return nil, err
	}
	// An Etcd whose class is gone keeps what that and the defaults gave it, and still takes new certificates.
	if class == nil && current == nil {
		var requeueAfter time.Duration
		// Claims are outside the cache, so deleting them brings no event.
		if byClaims {
			requeueAfter = time.Minute
		}
		return &outcome{condition: unresolved, requeueAfter: requeueAfter}, nil
	}
	p.class = class
	if p.secrets, err = r.secrets(ctx, cp); err != nil {
		return nil, err
	}
	generation, found := newestCompleteGeneration(cp, p.secrets)
	if named, ok := r.Druid.NamedGeneration(cp.Name, current); ok && (!found || named > generation) {
		generation, found = named, true
	}
	if !found {
		var roles []string
		for _, role := range contract.EtcdCertificateRoles() {
			roles = append(roles, string(role))
		}
		message := fmt.Sprintf("waiting for a complete generation of the etcd certificates that this ControlPlane controls: the Secrets %s-etcd-{%s}-<g> labelled %s=<g>",
			cp.Name, strings.Join(roles, ","), lodiav1alpha1.EtcdCertificatesLabel)
		return &outcome{etcd: current, rollout: p.rollout, condition: notReady(lodiav1alpha1.ReasonWaitingForCertificates, message)}, nil
	}
	p.generation = generation
	if current == nil {
		if foreign := foreignClaims(cp, p.claims); len(foreign) > 0 {
			message := fmt.Sprintf("the claims %s of another ControlPlane stand where the etcd of %s would be created: delete them to start empty, or keep them, and this ControlPlane waits",
				strings.Join(foreign, ", "), cp.Name)
			return &outcome{condition: notReady(lodiav1alpha1.ReasonVolumesExist, message), requeueAfter: time.Minute}, nil
		}
	}
	return nil, nil
}

func (r *Reconciler) holdClass(ctx context.Context, p *pass) (*outcome, error) {
	class := p.class
	if class == nil {
		return nil, nil
	}
	// An edit of the class waits for its grant, and so does a class created again under the name
	// (docs/decisions/upgrades-and-maintenance-windows.md).
	// A new Etcd takes the class as it is.
	waits := p.current != nil && generationOf(class) != grantedClass(p.cp)
	if waits {
		p.keep = true
		if recorded, _ := p.current.RecordedClass(); recorded.DatastoreClassGeneration != generationOf(class) {
			generation := strconv.FormatInt(class.Generation, 10)
			if recorded.UID != class.UID {
				generation += " of UID " + string(class.UID)
			}
			p.held = fmt.Sprintf("DatastoreClass %s generation %s waits for status.target.datastoreClass", class.Name, generation)
		}
	}
	if class.Spec.Backup == (lodiav1alpha1.EtcdBackup{}) {
		return nil, nil
	}
	moved, err := r.storeMoved(ctx, p, class, waits)
	if err != nil {
		return nil, err
	}
	// The grant's first pass would copy nothing for a class that still waits.
	tried := p.tried
	if waits {
		tried = nil
	}
	blocked, err := r.copyCredentials(ctx, p.cp, class, p.secrets, moved, tried)
	if blocked == nil && err != nil {
		return nil, err
	}
	p.refusal = errors.Join(p.refusal, err)
	if blocked != nil && p.current == nil {
		message := fmt.Sprintf("DatastoreClass %s cannot be applied yet: %s", class.Name, blocked.cause)
		return &outcome{condition: notReady(lodiav1alpha1.ReasonProvisioning, message), requeueAfter: time.Minute}, nil
	}
	// The class is held whole: the rest of an edit could add a store whose credentials cannot be copied.
	if blocked != nil {
		p.held = note(p.held, fmt.Sprintf("DatastoreClass %s is held: %s", class.Name, blocked.cause))
		p.keep, p.heldFor, p.heldReason = true, time.Minute, blocked.reason
	}
	return nil, nil
}

func grantedClass(cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.DatastoreClassGeneration {
	if cp.Status.Target == nil {
		return lodiav1alpha1.DatastoreClassGeneration{}
	}
	return cp.Status.Target.DatastoreClass
}

func generationOf(class *lodiav1alpha1.DatastoreClass) lodiav1alpha1.DatastoreClassGeneration {
	return lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: class.Generation}
}

// storeMoved says whether the pass leaves the Etcd on another store than its class names.
// The sidecar mounts <cp>-etcd-backup, so the keys of a store must not come before the Etcd names it.
// While a granted move waits for etcd-druid, the sidecar does have the new keys and still the old store.
func (r *Reconciler) storeMoved(ctx context.Context, p *pass, class *lodiav1alpha1.DatastoreClass, waits bool) (bool, error) {
	if p.current == nil || !r.held(p.cp) && !waits {
		return false, nil
	}
	// Live: from a stale cache only the Etcd's apply conflicts, and the keys land before that.
	etcd, err := r.Druid.Reread(ctx, r.Reader, p.current)
	if err != nil {
		return false, err
	}
	if p.namespaceUID, err = r.namespaceUID(ctx, p.cp); err != nil {
		return false, err
	}
	return !etcd.OnStore(p.cp, class.Spec.Backup, p.namespaceUID), nil
}

func (r *Reconciler) namespaceUID(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (types.UID, error) {
	namespace := &corev1.Namespace{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: cp.Namespace}, namespace); err != nil {
		return "", fmt.Errorf("read Namespace %s: %w", cp.Namespace, err)
	}
	return namespace.UID, nil
}

func (r *Reconciler) renderEtcd(ctx context.Context, p *pass) error {
	cp := p.cp
	p.copied = p.current != nil && r.held(cp)
	class := p.class
	if p.keep {
		class = nil
	}
	var err error
	if !p.copied && class != nil && class.Spec.Backup != (lodiav1alpha1.EtcdBackup{}) {
		if p.namespaceUID, err = r.namespaceUID(ctx, cp); err != nil {
			return err
		}
	}
	if err := r.restoreMembers(ctx, p); err != nil {
		return err
	}
	if p.copied {
		p.rendered = r.Druid.Copy(cp, p.current, p.rollout, p.generation)
		p.held = note(p.held, p.current.KeptCap(p.class))
		return nil
	}
	var capped string
	p.rendered, capped = r.Druid.Render(cp, class, p.namespaceUID, p.generation, p.current, p.claims, p.rollout, p.members, r.Resources)
	p.rendered.Stamp(r.Revision)
	if p.keep {
		capped = p.current.KeptCap(p.class)
	}
	p.held = note(p.held, capped)
	return nil
}

func (r *Reconciler) applyEtcd(ctx context.Context, p *pass) (*outcome, error) {
	cp, rendered := p.cp, p.rendered
	etcd, err := r.Druid.Apply(ctx, r.Client, FieldManager, rendered)
	if err != nil {
		err = fmt.Errorf("apply Etcd %s: %w", rendered.Name(), err)
		if apistatus.Refused(err) && !replaced(err) {
			why, heldErr := r.whyRefused(ctx, rendered, err)
			condition, readErr := r.refusing(ctx, p, p.current, notReady(lodiav1alpha1.ReasonRefused, "the API server refuses "+sent(p, rendered)+why))
			if readErr != nil {
				return nil, errors.Join(err, heldErr, readErr)
			}
			return &outcome{etcd: p.current, rollout: p.rollout, restore: p.check.restored, condition: condition}, errors.Join(err, heldErr)
		}
		return nil, err
	}
	if p.copied && p.tried != nil {
		if err := r.tryEtcd(ctx, p, etcd); err != nil {
			return nil, err
		}
	}
	class, _ := etcd.Class()
	if err := r.labelClaims(ctx, cp, class); err != nil {
		return nil, err
	}
	requested, waiting, requestErr := r.Druid.RequestReconcile(ctx, r.Client, r.Reader, r.Clock, FieldManager, etcd)
	if requested == nil {
		return nil, requestErr
	}
	p.held = note(p.held, waiting)
	// The rollout read before the apply can be older than a request that the answer shows as served.
	if p.rollout, err = r.Druid.Rollout(ctx, r.Reader, requested); err != nil {
		return nil, errors.Join(requestErr, err)
	}
	if requestErr != nil {
		condition, readErr := r.refusing(ctx, p, etcd, notReady(lodiav1alpha1.ReasonRefused, etcd.RequestRefused()))
		if readErr != nil {
			return nil, errors.Join(requestErr, readErr)
		}
		return &outcome{etcd: etcd, rollout: p.rollout, applied: true, restore: p.check.restored, condition: condition}, requestErr
	}
	etcd = requested
	absent, err := r.missingSecrets(ctx, cp, etcd, p.secrets)
	if err != nil {
		return nil, err
	}
	condition := p.check.reported(cp, etcd.Readiness(p.rollout, absent))
	if condition.Status == metav1.ConditionTrue && p.heldReason != "" {
		condition.Reason = p.heldReason
	}
	if !p.copied {
		condition.Message = note(condition.Message, etcd.MemberNote(p.members))
	}
	requeueAfter := p.heldFor
	if !etcd.Served() {
		requeueAfter = r.Druid.Poll
	}
	return &outcome{etcd: etcd, rollout: p.rollout, applied: true, restore: p.check.restored, condition: condition, requeueAfter: sooner(requeueAfter, p.check.requeueAfter)}, nil
}

func sent(p *pass, rendered *etcddruid.Store) string {
	if p.copied && rendered == p.rendered {
		return fmt.Sprintf("Etcd %s on certificate generation %d, the rest of its spec as stored", rendered.Name(), p.generation)
	}
	class, _ := rendered.Class()
	return fmt.Sprintf("Etcd %s on certificate generation %d with the fields of DatastoreClass %s generation %s", rendered.Name(), p.generation, class, rendered.ClassGeneration())
}

func (r *Reconciler) whyRefused(ctx context.Context, rendered *etcddruid.Store, refused error) (string, error) {
	held, explained, err := r.Druid.HeldEmpty(ctx, r.Reader, FieldManager, rendered, refused)
	var why string
	if len(held) > 0 {
		why = ": the apply empties " + strings.Join(held, ", and ") + "; the API server leaves an object emptied while another manager holds it null, or empty without the fields it requires, and the Etcd's schema refuses either"
	}
	switch {
	case len(held) == 0:
		why += "; the reason is in Lodia's log"
	case !explained:
		why += "; the rest of the refusal is in Lodia's log"
	}
	return why, err
}

func (r *Reconciler) refusing(ctx context.Context, p *pass, etcd *etcddruid.Store, refused metav1.Condition) (metav1.Condition, error) {
	if etcd == nil {
		return refused, nil
	}
	absent, err := r.missingSecrets(ctx, p.cp, etcd, p.secrets)
	if err != nil {
		return metav1.Condition{}, err
	}
	c := statusapply.Refusing(p.check.reported(p.cp, etcd.Readiness(p.rollout, absent)), refused)
	c.ObservedGeneration = statusapply.Described(p.cp, c.Type)
	return c, nil
}

// sooner takes 0 for no requeue.
func sooner(a, b time.Duration) time.Duration {
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

func note(message, held string) string {
	switch {
	case held == "":
		return message
	case message == "":
		return held
	}
	return message + "; " + held
}

// replaced says whether an apply was refused for its UID: another Etcd has taken the name since the cache read it.
func replaced(err error) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) || status.Status().Details == nil {
		return false
	}
	for _, cause := range status.Status().Details.Causes {
		if cause.Field == "metadata.uid" {
			return true
		}
	}
	return false
}

// className is the class that the Etcd records, or else this ControlPlane's claims, so that an Etcd created again over them keeps it.
func className(cp *lodiav1alpha1.ControlPlane, current *etcddruid.Store, claims []corev1.PersistentVolumeClaim) (string, bool) {
	if current != nil {
		if recorded, ok := current.Class(); ok {
			return recorded, false
		}
	} else if i := slices.IndexFunc(claims, func(claim corev1.PersistentVolumeClaim) bool {
		return claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] == string(cp.UID) && claim.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != ""
	}); i >= 0 {
		return claims[i].Annotations[lodiav1alpha1.DatastoreClassAnnotation], true
	}
	return cp.Spec.DatastoreClassName, false
}

func (r *Reconciler) class(ctx context.Context, name string, byClaims bool) (*lodiav1alpha1.DatastoreClass, metav1.Condition, error) {
	if name != "" {
		class := &lodiav1alpha1.DatastoreClass{}
		if err := r.Get(ctx, client.ObjectKey{Name: name}, class); err != nil {
			if apierrors.IsNotFound(err) && byClaims {
				return nil, notReady(lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass "+name+", which the claims of this ControlPlane record, does not exist"), nil
			}
			if apierrors.IsNotFound(err) {
				return nil, notReady(lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass "+name+" does not exist"), nil
			}
			return nil, metav1.Condition{}, err
		}
		return class, metav1.Condition{}, nil
	}
	classes := &lodiav1alpha1.DatastoreClassList{}
	if err := r.List(ctx, classes); err != nil {
		return nil, metav1.Condition{}, err
	}
	var defaults []*lodiav1alpha1.DatastoreClass
	for i := range classes.Items {
		if classes.Items[i].Annotations[lodiav1alpha1.DefaultClassAnnotation] == "true" {
			defaults = append(defaults, &classes.Items[i])
		}
	}
	switch len(defaults) {
	case 1:
		return defaults[0], metav1.Condition{}, nil
	case 0:
		return nil, notReady(lodiav1alpha1.ReasonDatastoreClassNotFound, "no DatastoreClass is annotated "+lodiav1alpha1.DefaultClassAnnotation+`: "true"`), nil
	default:
		names := make([]string, 0, len(defaults))
		for _, class := range defaults {
			names = append(names, class.Name)
		}
		slices.Sort(names)
		return nil, notReady(lodiav1alpha1.ReasonDatastoreClassAmbiguous, fmt.Sprintf("%d DatastoreClasses are annotated %s: %q, exactly one may be: %s",
			len(defaults), lodiav1alpha1.DefaultClassAnnotation, "true", strings.Join(names, ", "))), nil
	}
}

func (r *Reconciler) secrets(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]metav1.PartialObjectMetadata, error) {
	secrets := &metav1.PartialObjectMetadataList{}
	secrets.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
	if err := r.List(ctx, secrets, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name}); err != nil {
		return nil, err
	}
	return secrets.Items, nil
}

func (r *Reconciler) secret(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string, secrets []metav1.PartialObjectMetadata) (*metav1.PartialObjectMetadata, error) {
	if i := slices.IndexFunc(secrets, func(s metav1.PartialObjectMetadata) bool { return s.Name == name }); i >= 0 {
		return &secrets[i], nil
	}
	secret := &metav1.PartialObjectMetadata{}
	secret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, secret); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return secret, nil
}

func (r *Reconciler) missingSecrets(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, secrets []metav1.PartialObjectMetadata) ([]string, error) {
	var missing []string
	for _, name := range etcd.Secrets() {
		secret, err := r.secret(ctx, cp, name, secrets)
		if err != nil {
			return nil, err
		}
		if secret == nil {
			missing = append(missing, name)
		}
	}
	return missing, nil
}

func newestCompleteGeneration(cp *lodiav1alpha1.ControlPlane, secrets []metav1.PartialObjectMetadata) (int, bool) {
	labelled := make(map[string]string, len(secrets))
	for _, secret := range secrets {
		if generation, ok := secret.Labels[lodiav1alpha1.EtcdCertificatesLabel]; ok && secret.DeletionTimestamp.IsZero() && metav1.IsControlledBy(&secret, cp) {
			labelled[secret.Name] = generation
		}
	}
	newest, found := 0, false
	for _, label := range labelled {
		generation, err := strconv.Atoi(label)
		if err != nil || generation < 0 || (found && generation <= newest) {
			continue
		}
		complete := true
		for _, certificate := range contract.EtcdCertificateRoles() {
			if labelled[contract.EtcdCertificateSecretName(cp.Name, certificate, generation)] != label {
				complete = false
				break
			}
		}
		if complete {
			newest, found = generation, true
		}
	}
	return newest, found
}

// claims goes by the name, as the StatefulSet does when it attaches one, and not by a label, which a claim made by hand lacks.
func (r *Reconciler) claims(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]corev1.PersistentVolumeClaim, error) {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.Reader.List(ctx, list, client.InNamespace(cp.Namespace)); err != nil {
		return nil, err
	}
	var claims []corev1.PersistentVolumeClaim
	for _, claim := range list.Items {
		if _, ok := r.Druid.ClaimOrdinal(cp.Name, claim.Name); ok {
			claims = append(claims, claim)
		}
	}
	return claims, nil
}

func memberCount(cp *lodiav1alpha1.ControlPlane) int32 {
	if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		return 3
	}
	return 1
}

// claimedMembers counts up to the highest ordinal, so that a member whose claim is gone counts, too.
func (r *Reconciler) claimedMembers(cp string, claims []corev1.PersistentVolumeClaim, limit int32) int32 {
	held := 1
	for _, claim := range claims {
		if ordinal, ok := r.Druid.ClaimOrdinal(cp, claim.Name); ok {
			held = max(held, min(ordinal, int(limit)-1)+1)
		}
	}
	return int32(held)
}

// foreignClaims are those without this ControlPlane's UID (docs/decisions/etcd-data-belongs-to-a-uid.md).
func foreignClaims(cp *lodiav1alpha1.ControlPlane, claims []corev1.PersistentVolumeClaim) []string {
	var foreign []string
	for _, claim := range claims {
		if claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) {
			foreign = append(foreign, claim.Name)
		}
	}
	slices.Sort(foreign)
	return foreign
}

// labelClaims has the claims carry what their reclaim goes by, the UID and the class, since they outlive the Etcd.
func (r *Reconciler) labelClaims(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class string) error {
	claims, err := r.claims(ctx, cp)
	if err != nil {
		return err
	}
	for i := range claims {
		claim := &claims[i]
		if _, labelled := claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel]; labelled {
			continue
		}
		patch := client.MergeFrom(claim.DeepCopy())
		metav1.SetMetaDataLabel(&claim.ObjectMeta, lodiav1alpha1.ControlPlaneUIDLabel, string(cp.UID))
		metav1.SetMetaDataAnnotation(&claim.ObjectMeta, lodiav1alpha1.DatastoreClassAnnotation, class)
		if err := client.IgnoreNotFound(r.Patch(ctx, claim, patch, client.FieldOwner(FieldManager))); err != nil {
			return err
		}
	}
	return nil
}

// blocked is why a class's credentials cannot be copied.
type blocked struct {
	reason, cause string
}

// copyCredentials puts the class's Secret where etcd-druid mounts it from, the Etcd's namespace.
// With moved, a copy that exists stays as it is. A refusal returns an error for the log, too.
func (r *Reconciler) copyCredentials(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass, secrets []metav1.PartialObjectMetadata, moved bool, tried *trial) (*blocked, error) {
	store := class.Spec.Backup.Store
	source := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: store.SecretRef.Namespace, Name: store.SecretRef.Name}, source); err != nil {
		if apierrors.IsNotFound(err) {
			return &blocked{lodiav1alpha1.ReasonSecretNotFound, fmt.Sprintf("its credentials Secret %s/%s is missing", store.SecretRef.Namespace, store.SecretRef.Name)}, nil
		}
		return nil, fmt.Errorf("read the credentials Secret %s/%s of DatastoreClass %s: %w", store.SecretRef.Namespace, store.SecretRef.Name, class.Name, err)
	}
	name := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	existing, err := r.secret(ctx, cp, name, secrets)
	if err != nil {
		return nil, err
	}
	secret := copyApply(cp, credentialsData(source, store.Region), existing == nil || held(existing))
	if existing != nil {
		if ref := ownership.ControlledElsewhere(existing, cp); ref != nil {
			// The predecessor that this copy was kept for is gone, so nothing needs it any more.
			if !existing.DeletionTimestamp.IsZero() {
				if err := r.releaseCopy(ctx, cp.Namespace, cp.Name, func(controller *metav1.OwnerReference) (bool, error) {
					return controller != nil && controller.UID == ref.UID, nil
				}); err != nil {
					return nil, err
				}
			}
			return &blocked{lodiav1alpha1.ReasonObjectsControlledElsewhere, fmt.Sprintf("%s is controlled by %s %s with UID %s", name, ref.Kind, ref.Name, ref.UID)}, nil
		}
		if moved {
			if tried == nil {
				return nil, nil
			}
			return nil, tried.answer("Secret "+name, r.Apply(ctx, secret, client.FieldOwner(FieldManager), client.ForceOwnership, client.DryRunAll), inTheLog)
		}
	}
	if err := r.Apply(ctx, secret, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		err = fmt.Errorf("apply Secret %s: %w", name, err)
		if apistatus.Refused(err) {
			return &blocked{lodiav1alpha1.ReasonRefused, fmt.Sprintf("the API server refuses %s; the reason is in Lodia's log", name)}, err
		}
		return nil, err
	}
	return nil, nil
}

func credentialsData(source *corev1.Secret, region string) map[string][]byte {
	data := maps.Clone(source.Data)
	// The sidecar reads the region from the Secret.
	if region != "" {
		if data == nil {
			data = map[string][]byte{}
		}
		data["region"] = []byte(region)
	}
	return data
}

func copyApply(cp *lodiav1alpha1.ControlPlane, data map[string][]byte, held bool) *corev1ac.SecretApplyConfiguration {
	secret := corev1ac.Secret(lodiav1alpha1.EtcdBackupSecret.Name(cp.Name), cp.Namespace).
		WithLabels(map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}).
		WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(lodiav1alpha1.GroupVersion.String()).
			WithKind("ControlPlane").
			WithName(cp.Name).
			WithUID(cp.UID).
			WithController(true).
			WithBlockOwnerDeletion(true)).
		WithData(data)
	if held {
		secret.WithFinalizers(lodiav1alpha1.DatastoreFinalizer)
	}
	return secret
}

// held is false for a copy that is being deleted without the finalizer: the API server refuses to add one then
// (k8s.io/apimachinery@v0.37.3 pkg/api/validation/objectmeta.go#L126-L134).
func held(copied client.Object) bool {
	return copied.GetDeletionTimestamp().IsZero() || controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer)
}

func (r *Reconciler) reclaimClaims(ctx context.Context, cp *lodiav1alpha1.ControlPlane) error {
	log := logf.FromContext(ctx)
	claims, err := r.claims(ctx, cp)
	if err != nil {
		return err
	}
	for i := range claims {
		claim := &claims[i]
		if claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) || !claim.DeletionTimestamp.IsZero() {
			continue
		}
		class := &lodiav1alpha1.DatastoreClass{}
		name := claim.Annotations[lodiav1alpha1.DatastoreClassAnnotation]
		if name == "" {
			log.Info("keeping the claim, it records no class", "claim", claim.Name)
			continue
		}
		err := r.Get(ctx, client.ObjectKey{Name: name}, class)
		switch {
		case apierrors.IsNotFound(err):
			log.Info("keeping the claim, its class is gone", "claim", claim.Name, "class", name)
			continue
		case err != nil:
			return err
		case class.Spec.Storage.ReclaimPolicy != "Delete":
			continue
		}
		log.Info("deleting the claim", "claim", claim.Name, "class", name)
		if err := client.IgnoreNotFound(r.Delete(ctx, claim, client.Preconditions{UID: &claim.UID})); err != nil {
			return err
		}
	}
	return nil
}

// setFinalizer patches and never applies: an apply would create a ControlPlane that the cache still shows after its deletion.
// It locks on the version of the pass's own last write, which a status write of the same pass has moved past cp's.
func (r *Reconciler) setFinalizer(ctx context.Context, cp *lodiav1alpha1.ControlPlane, l *lock, held bool) error {
	cp.ResourceVersion = l.version
	patch := client.MergeFromWithOptions(cp.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if held {
		controllerutil.AddFinalizer(cp, lodiav1alpha1.DatastoreFinalizer)
	} else {
		controllerutil.RemoveFinalizer(cp, lodiav1alpha1.DatastoreFinalizer)
	}
	err := r.Patch(ctx, cp, patch, client.FieldOwner(FieldManager))
	r.written.Wrote(cp, err)
	if err == nil {
		*cp = *datastoreReads(cp)
		l.version = cp.ResourceVersion
	}
	return err
}

func datastoreStatus(cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, rollout *etcddruid.Rollout, applied bool) lodiav1alpha1.DatastoreStatus {
	if etcd == nil {
		return lodiav1alpha1.DatastoreStatus{}
	}
	host, port := etcd.Endpoint()
	status := lodiav1alpha1.DatastoreStatus{
		EtcdServers:  []lodiav1alpha1.HostPort{{Host: host, Port: port}},
		RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(etcd.Members()), ReadyReplicas: new(etcd.ReadyMembers(rollout))},
	}
	if applied {
		status.UpdatedReplicas = etcd.UpdatedMembers(rollout)
	}
	class := ptr.Deref(etcd.ClassStatus(), lodiav1alpha1.DatastoreClassStatus{})
	if stamp := etcd.Revision(); applied && etcd.RolledOut(rollout) && len(stamp) <= maxRevision {
		status.ClassRef, status.OperatorRevision = class, stamp
		return status
	}
	status.ClassRef, status.OperatorRevision = cp.Status.Datastore.ClassRef, cp.Status.Datastore.OperatorRevision
	// A first class, or one of another name, is reported before the etcd has rolled out.
	// Lifecycle finds the edits of a class by this report, and would grant none otherwise, not even one that lets the etcd roll.
	if applied && (status.OperatorRevision == "" || class != (lodiav1alpha1.DatastoreClassStatus{}) && status.ClassRef.Name != class.Name) {
		status.ClassRef = class
	}
	return status
}

func snapshotsStatus(cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store) lodiav1alpha1.SnapshotLocation {
	// The deletion needs it once the Etcd is gone, and a restore records it before there is one.
	if etcd == nil {
		return cp.Status.Snapshots
	}
	if location, _ := snapshots(etcd); location != nil {
		return *location
	}
	return lodiav1alpha1.SnapshotLocation{}
}

func snapshots(etcd *etcddruid.Store) (*lodiav1alpha1.SnapshotLocation, string) {
	if etcd == nil {
		return nil, ""
	}
	location := etcd.Snapshots()
	if location == nil {
		return nil, ""
	}
	if why := unrecordable(*location); why != "" {
		return nil, fmt.Sprintf("Etcd %s names a backup store that status.snapshots cannot hold, and it is left out: %s", etcd.Name(), why)
	}
	return location, ""
}

// unappliable is what the class's rule refuses in a prefix, too.
// The API server refuses most of these characters in the body of an apply, so that a status with one could not be written at all.
var unappliable = regexp.MustCompile(`[\p{Cc}\x{FFFE}\x{FFFF}]`)

// unrecordable says why a status cannot hold location, as an edit of the Etcd by hand can bring it.
func unrecordable(location lodiav1alpha1.SnapshotLocation) string {
	var why []string
	if !slices.Contains([]lodiav1alpha1.StoreProvider{"S3", "GCS", "ABS", "Swift"}, location.Provider) {
		why = append(why, "its provider is none of S3, GCS, ABS and Swift")
	}
	if n := utf8.RuneCountInString(location.Bucket); n < 1 || n > 63 {
		why = append(why, "its bucket is not 1 to 63 characters long")
	}
	if n := utf8.RuneCountInString(location.Prefix); n < 1 || n > 512 {
		why = append(why, "its prefix is not 1 to 512 characters long")
	}
	if unappliable.MatchString(location.Prefix) {
		why = append(why, "its prefix holds a control character, U+FFFE or U+FFFF")
	}
	if utf8.RuneCountInString(location.Endpoint) > 512 {
		why = append(why, "its endpoint is longer than 512 characters")
	}
	return strings.Join(why, ", ")
}

// applyStatus writes both conditions and every field each time, since an apply that leaves one out removes it.
func (r *Reconciler) applyStatus(ctx context.Context, cp *lodiav1alpha1.ControlPlane, l *lock, datastore lodiav1alpha1.DatastoreStatus, snapshots lodiav1alpha1.SnapshotLocation, restore lodiav1alpha1.RestoreStatus, ready, backup metav1.Condition) error {
	for _, c := range []*metav1.Condition{&ready, &backup} {
		if c.ObservedGeneration == 0 {
			c.ObservedGeneration = cp.Generation
		}
	}
	changed := !equality.Semantic.DeepEqual(cp.Status.Datastore, datastore) || cp.Status.Snapshots != snapshots || !equality.Semantic.DeepEqual(cp.Status.Restore, restore) || !equality.Semantic.DeepEqual(cp.Status.MemberRestore, l.record)
	desired := lodiav1alpha1.ControlPlaneStatus{Conditions: []metav1.Condition{ready, backup}, Datastore: datastore, Snapshots: snapshots, Restore: restore, MemberRestore: l.record}
	version, err := statusapply.Writer{Client: r.Client, Manager: FieldManager, Events: r.Events, Writes: &r.written}.ApplyVersion(ctx, cp, desired, changed, l.version)
	if apierrors.IsConflict(err) {
		return conflicted{err}
	}
	if err != nil || version == "" {
		return err
	}
	l.version = version
	if l.writes != nil {
		r.Latches.drop(l.key, *l.writes)
		l.writes = nil
	}
	return nil
}

func notReady(reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}
