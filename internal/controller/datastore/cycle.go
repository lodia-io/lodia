// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/metrics"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/wake"
)

const (
	BackupRehearsalName         = "backup-rehearsal"
	BackupRehearsalFieldManager = "lodia/" + BackupRehearsalName
)

// What a rehearsal's Job was made for, beside the annotations of internal/rehearsal: together they are the memory of the cycle.
const (
	placeAnnotation = "lodia.io/rehearsal-place"
	// templateAnnotation is the hash of the pod's template as Lodia rendered it: the API server and webhooks change what is stored.
	templateAnnotation = "lodia.io/rehearsal-template"
	// markedAnnotation is when the mark was surely in the etcd.
	markedAnnotation = "lodia.io/rehearsal-marked"
	// revisionAnnotation is the etcd's revision that holds the mark.
	revisionAnnotation = "lodia.io/rehearsal-revision"
	// credentialsAnnotation is the resourceVersion of the store's Secret when the mark was put.
	credentialsAnnotation = "lodia.io/rehearsal-credentials"
)

const (
	rehearseEvery = 24 * time.Hour
	// rehearseAgain follows a rehearsal that failed or had no answer.
	rehearseAgain = time.Hour
	// unprovenFor is how long after the time of an answer a BackupReady without one turns False.
	unprovenFor = 48 * time.Hour
	// unsavedFor is how long a rehearsal waits for a snapshot of the mark's revision, past the time that has to bring one.
	unsavedFor = time.Hour
	lookAgain  = time.Minute
)

// BackupRehearsalReconciler restores the snapshots of each ControlPlane every day, and writes BackupReady (docs/decisions/rehearse-a-restore.md).
type BackupRehearsalReconciler struct {
	client.Client
	// Reader must not be a cache.
	Reader     client.Reader
	Record     *consistency.Record
	Events     events.EventRecorder
	Druid      *etcddruid.Engine
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock
	// Places are the backup reconciler's, too.
	Places        *rehearsal.Places
	OperatorImage string
	// Sample gives the size of the database that a rehearsal restores, if the etcd was sampled.
	Sample func(key types.NamespacedName, uid types.UID) (metrics.EtcdSample, bool)
}

func (r *BackupRehearsalReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + BackupRehearsalName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(BackupRehearsalName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(backupRehearsalWatch)).
		Owns(r.Druid.StoreObject(), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&batchv1.Job{}).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(controlPlaneOf), builder.WithPredicates(predicate.NewPredicateFuncs(isBackupSecret))).
		Complete(r)
}

var backupRehearsalWatch = wake.On(backupRehearsalReads, backupRehearsalWakes)

func backupRehearsalReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Status, lodiav1alpha1.ConditionBackupReady: wake.Whole})
	return c
}

func backupRehearsalWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Status, lodiav1alpha1.ConditionBackupReady: wake.Status | wake.Reason})
	return c
}

func isBackupSecret(secret client.Object) bool {
	cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	return ok && secret.GetName() == lodiav1alpha1.EtcdBackupSecret.Name(cp)
}

func controlPlaneOf(_ context.Context, secret client.Object) []reconcile.Request {
	name, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: secret.GetNamespace(), Name: name}}}
}

// cycle is a pass over the rehearsals of a ControlPlane's snapshots.
type cycle struct {
	cp   *lodiav1alpha1.ControlPlane
	etcd *etcddruid.Store
	// place is where the Etcd saves its snapshots now.
	place string
	now   time.Time
	saved etcddruid.Saved
	off   bool
	// jobs are the newest first.
	jobs []rehearsed
	// step is what the newest rehearsal does or waits for, and stuck says that a person should know of it beside an older answer.
	step  string
	stuck bool
	// resting says that the next rehearsal waits for nothing but the time since the newest one.
	resting bool
	wake    time.Duration
}

type rehearsed struct {
	*batchv1.Job
	// state is this pass's answer, or the one that the Job holds.
	state rehearsal.State
}

// again ends a pass that saw the Jobs as they no longer are.
type again struct{ after time.Duration }

func (again) Error() string { return "the Jobs have changed" }

func onJob(err error) error {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return again{time.Second}
	}
	return err
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *BackupRehearsalReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	ctx, begins, err := r.Record.Begin(ctx, req.NamespacedName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, stored); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := backupRehearsalReads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		return ctrl.Result{}, nil
	}
	etcd, err := r.Druid.Get(ctx, r.Client, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if etcd != nil && !etcd.ControlledBy(cp) {
		etcd = nil
	}
	if c := unstored(etcd); c != nil {
		return ctrl.Result{}, r.report(ctx, stored, *c)
	}
	location, _ := snapshots(etcd)
	c := &cycle{cp: cp, etcd: etcd, place: where(*location), now: r.Clock.Now(), off: r.Places.Max == 0}
	if err := r.read(ctx, c); err != nil {
		return ctrl.Result{}, err
	}
	err = r.rehearse(ctx, c)
	if changed := (again{}); errors.As(err, &changed) {
		return ctrl.Result{RequeueAfter: changed.after}, nil
	}
	if err != nil {
		// The error's own text can change from pass to pass, and each change would write the status.
		c.step, c.stuck = "the next step of the rehearsal failed, and Lodia's log says why", true
	}
	if err := errors.Join(err, r.report(ctx, stored, c.condition())); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: c.wake}, nil
}

func (r *BackupRehearsalReconciler) report(ctx context.Context, stored *lodiav1alpha1.ControlPlane, c metav1.Condition) error {
	c.ObservedGeneration = stored.Generation
	w := statuswrite.Writer{Client: r.Client, Manager: BackupRehearsalFieldManager, Events: r.Events}
	_, err := statuswrite.Write(ctx, w, stored, func(next *lodiav1alpha1.ControlPlane) {
		meta.SetStatusCondition(&next.Status.Conditions, c)
	})
	return err
}

func backupCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionBackupReady, Status: status, Reason: reason, Message: message}
}

// unstored is BackupReady of an etcd without snapshots that Lodia can speak of, and nil for another.
func unstored(etcd *etcddruid.Store) *metav1.Condition {
	if etcd == nil {
		return new(backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "this ControlPlane has no Etcd yet"))
	}
	location, why := snapshots(etcd)
	switch {
	case why != "":
		return new(backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonStoreUnsupported, why))
	case location == nil:
		return new(backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("Etcd %s has no backup store: its class has none", etcd.Name())))
	}
	return nil
}

func (r *BackupRehearsalReconciler) read(ctx context.Context, c *cycle) error {
	var err error
	if c.saved, err = r.Druid.Saved(ctx, r.Reader, c.etcd); err != nil {
		return err
	}
	// No Lease brings a pass.
	if c.unsaved() || c.late() {
		c.wakeIn(lookAgain)
	}
	if !c.saved.At.IsZero() {
		c.wakeAt(c.etcd.Expected(c.saved.At))
	}
	return r.readJobs(ctx, c)
}

func (r *BackupRehearsalReconciler) rehearse(ctx context.Context, c *cycle) error {
	if c.off {
		return r.deleteJobs(ctx, c.jobs)
	}
	if err := r.judge(ctx, c); err != nil {
		return err
	}
	if meta.IsStatusConditionTrue(c.cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady) {
		if err := r.takeStep(ctx, c); err != nil {
			return err
		}
	} else if c.step == "" {
		c.step = "the next step waits for DatastoreReady"
	}
	last := c.lastAnswer()
	return r.deleteJobs(ctx, slices.DeleteFunc(slices.Clone(c.jobs), func(j rehearsed) bool {
		return j.UID == c.jobs[0].UID || last != nil && j.UID == last.UID
	}))
}

// readJobs leaves out those of a Backup of this ControlPlane, which carry the same labels.
func (r *BackupRehearsalReconciler) readJobs(ctx context.Context, c *cycle) error {
	jobs := &batchv1.JobList{}
	if err := r.List(ctx, jobs, client.InNamespace(c.cp.Namespace), client.MatchingLabels(rehearsal.Labels(c.cp.Name))); err != nil {
		return err
	}
	for i := range jobs.Items {
		if job := &jobs.Items[i]; metav1.IsControlledBy(job, c.cp) && job.DeletionTimestamp.IsZero() {
			c.jobs = append(c.jobs, rehearsed{job, rehearsal.Of(job)})
		}
	}
	slices.SortFunc(c.jobs, func(a, b rehearsed) int {
		if n := b.CreationTimestamp.Compare(a.CreationTimestamp.Time); n != 0 {
			return n
		}
		return strings.Compare(b.Name, a.Name)
	})
	return nil
}

func (r *BackupRehearsalReconciler) deleteJobs(ctx context.Context, jobs []rehearsed) error {
	for _, job := range jobs {
		err := r.Delete(ctx, job.Job, client.Preconditions{UID: new(job.UID)}, client.PropagationPolicy(metav1.DeletePropagationBackground))
		if err := client.IgnoreNotFound(err); err != nil {
			return onJob(fmt.Errorf("delete Job %s: %w", job.Name, err))
		}
	}
	return nil
}

// judge answers the newest Job once it runs.
func (r *BackupRehearsalReconciler) judge(ctx context.Context, c *cycle) error {
	if len(c.jobs) == 0 {
		return nil
	}
	newest := &c.jobs[0]
	if newest.state.Answer == "" && !newest.suspended() {
		state, waiting, wake, err := rehearsal.Judge(ctx, r.Client, r.Reader, c.now, BackupRehearsalFieldManager, newest.Job)
		switch {
		case err != nil:
			return onJob(err)
		case state.Answer == "" && waiting == "":
			return again{time.Second}
		}
		newest.state = state
		if waiting != "" {
			c.step = fmt.Sprintf("Job %s restores them, and waits for %s", newest.Name, waiting)
			c.wakeIn(wake)
		}
	}
	if newest.state.Answer == rehearsal.None {
		c.step, c.stuck = fmt.Sprintf("Job %s ended without an answer: %s; the next one starts after %s", newest.Name, newest.state.Words, formatted(newest.state.At.Add(rehearseAgain))), true
	}
	return nil
}

func (r *BackupRehearsalReconciler) takeStep(ctx context.Context, c *cycle) error {
	due, err := r.due(ctx, c)
	if err != nil {
		return err
	}
	if due {
		created, err := r.create(ctx, c)
		if !created || err != nil {
			return err
		}
		// The Job controller writes the status of a new suspended Job at once
		// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/job/job_controller.go#L1186-L1192),
		// so a mark patched in this pass under the Job's resourceVersion would conflict.
		// The Job's own event brings the pass that marks it.
		c.step, c.stuck = fmt.Sprintf("Job %s is made, and gets its mark in the next pass", c.jobs[0].Name), false
		return nil
	}
	newest := &c.jobs[0]
	if newest.state.Answer != "" || !newest.suspended() {
		return nil
	}
	if newest.marked().IsZero() {
		if refused, err := r.mark(ctx, c, newest); refused || err != nil {
			return err
		}
	}
	expected := c.etcd.Expected(newest.marked())
	c.step, c.stuck = fmt.Sprintf("Job %s put its mark at %s, and restores them once a snapshot has to hold it, at %s", newest.Name, formatted(newest.marked()), formatted(expected)), false
	switch {
	case c.now.Before(expected):
		c.wakeAt(expected)
		return nil
	// What it would find is known already.
	case c.unsaved() || c.late():
		return nil
	// The delta Lease is renewed right after a full snapshot too, however long that took (etcd-backup-restore@v0.46.0 pkg/snapshot/snapshotter/snapshotter.go#L307-L400, #L689-L699).
	// What was written meanwhile comes with the next delta.
	case c.saved.Revision < newest.revision() && c.now.Before(expected.Add(unsavedFor)):
		c.step = fmt.Sprintf("Job %s put its mark at %s, and restores them once a snapshot of revision %d or a later one is saved, at %s at the latest", newest.Name, formatted(newest.marked()), newest.revision(), formatted(expected.Add(unsavedFor)))
		c.wakeIn(lookAgain)
		return nil
	}
	_, waiting, resumed, err := r.Places.Resume(ctx, r.Client, r.Reader, c.now, BackupRehearsalFieldManager, newest.Job)
	switch {
	case err != nil:
		return onJob(err)
	case !resumed:
		c.step = fmt.Sprintf("Job %s waits for a place: fleet.maxConcurrentRestoreRehearsals is %d", newest.Name, r.Places.Max)
		// A thousand that wait do not make a thousand passes a minute.
		c.wakeIn(max(lookAgain, time.Duration(waiting)*5*time.Second))
		return nil
	}
	return r.judge(ctx, c)
}

func (r *BackupRehearsalReconciler) due(ctx context.Context, c *cycle) (bool, error) {
	if len(c.jobs) == 0 {
		return true, nil
	}
	newest := c.jobs[0]
	switch {
	case newest.Annotations[placeAnnotation] != c.place:
		return true, nil
	case newest.state.Answer == "" && newest.suspended():
		next, err := r.render(ctx, c)
		return next != nil && next.Annotations[templateAnnotation] != newest.Annotations[templateAnnotation], err
	case newest.state.Answer == "":
		return false, nil
	}
	if credentials, err := credentialsVersion(ctx, r.Client, c.cp); err != nil || credentials != newest.Annotations[credentialsAnnotation] {
		return err == nil, err
	}
	at := newest.state.At.Add(rehearseAgain)
	if newest.state.Answer == rehearsal.Proven {
		at = newest.marked().Add(rehearseEvery)
	}
	c.wakeAt(at)
	c.resting = c.now.Before(at)
	return !c.resting, nil
}

// credentialsVersion is empty without the Secret.
func credentialsVersion(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (string, error) {
	secret := &metav1.PartialObjectMetadata{}
	secret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	name := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	if err := client.IgnoreNotFound(reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, secret)); err != nil {
		return "", fmt.Errorf("read Secret %s: %w", name, err)
	}
	return secret.ResourceVersion, nil
}

// render is the Job that this pass would create, and nil while there is no StatefulSet to make it from.
func (r *BackupRehearsalReconciler) render(ctx context.Context, c *cycle) (*batchv1.Job, error) {
	signsIn, err := c.etcd.Client()
	if err != nil {
		return nil, err
	}
	sidecar, err := r.Druid.Sidecar(ctx, r.Reader, c.cp)
	if err != nil || sidecar == nil {
		return nil, err
	}
	location, _ := snapshots(c.etcd)
	restoring := rehearsal.Restore{
		// Two passes over a cache that lacks the first one's Job give it one name, as a CronJob does.
		Name: fmt.Sprintf("%s-rehearsal-%d", c.cp.Name, c.minute()), Namespace: c.cp.Namespace, ControlPlane: c.cp.Name,
		Owner:         *metav1.NewControllerRef(c.cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane")),
		OperatorImage: r.OperatorImage,
		Sidecar:       sidecar,
		Place:         *location,
		MarkKey:       contract.RehearsalMarkKey,
		Live:          signsIn,
	}
	// Without the size of the database, which is another with each sample.
	template, err := json.Marshal(restoring.Job().Spec.Template)
	if err != nil {
		return nil, err
	}
	if sample, ok := r.Sample(client.ObjectKeyFromObject(c.cp), c.cp.UID); ok {
		restoring.Database = sample.DBSize
	}
	job := restoring.Job()
	job.Annotations = map[string]string{placeAnnotation: c.place, templateAnnotation: fmt.Sprintf("%x", sha256.Sum256(template))}
	return job, nil
}

// create says whether it created the next Job. The one that it replaces stays until then.
func (r *BackupRehearsalReconciler) create(ctx context.Context, c *cycle) (bool, error) {
	waits := func(step string, stuck bool) (bool, error) {
		c.step, c.stuck = step, stuck
		c.wakeIn(lookAgain)
		return false, nil
	}
	elsewhere, err := r.Druid.Elsewhere(ctx, r.Reader, c.etcd)
	if err != nil {
		return false, err
	}
	if elsewhere != "" {
		return waits("the next rehearsal waits until every member saves there: "+elsewhere, false)
	}
	job, err := r.render(ctx, c)
	if err != nil {
		return false, err
	}
	if job == nil {
		return waits(fmt.Sprintf("the next rehearsal waits for the StatefulSet of Etcd %s, whose sidecar it is made from", c.etcd.Name()), false)
	}
	err = r.Create(ctx, job, client.FieldOwner(BackupRehearsalFieldManager))
	switch {
	case apierrors.IsAlreadyExists(err):
		return false, again{time.Unix((c.minute()+1)*60, 0).Sub(c.now)}
	case apistatus.Refused(err):
		// Without the minute in the name the message stays the same from one try to the next.
		return waits("the API server refuses the Job of the next rehearsal: "+strings.ReplaceAll(err.Error(), job.Name, c.cp.Name+"-rehearsal"), true)
	case err != nil:
		return false, fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	c.jobs = append([]rehearsed{{Job: job}}, c.jobs...)
	return true, nil
}

// mark puts the Job's UID into the live etcd, and then writes on the Job when it was there.
// A crash between the two makes that time later, and never earlier.
func (r *BackupRehearsalReconciler) mark(ctx context.Context, c *cycle, job *rehearsed) (bool, error) {
	revision, err := r.putMark(ctx, c.etcd, job.UID)
	if errors.Is(err, rpctypes.ErrNoSpace) {
		c.step, c.stuck = fmt.Sprintf("the etcd refuses the mark of Job %s: %v; see https://docs.lodia.io/runbooks/etcd-full/", job.Name, err), true
		c.wakeIn(lookAgain)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	at := r.Clock.Now()
	credentials, err := credentialsVersion(ctx, r.Reader, c.cp)
	if err != nil {
		return false, err
	}
	patch := client.MergeFromWithOptions(job.DeepCopy(), client.MergeFromWithOptimisticLock{})
	metav1.SetMetaDataAnnotation(&job.ObjectMeta, markedAnnotation, at.UTC().Format(time.RFC3339Nano))
	metav1.SetMetaDataAnnotation(&job.ObjectMeta, revisionAnnotation, strconv.FormatInt(revision, 10))
	metav1.SetMetaDataAnnotation(&job.ObjectMeta, credentialsAnnotation, credentials)
	if err := r.Patch(ctx, job.Job, patch, client.FieldOwner(BackupRehearsalFieldManager)); err != nil {
		return false, onJob(fmt.Errorf("write the mark's time on Job %s: %w", job.Name, err))
	}
	return false, nil
}

// putMark returns the revision of the mark, which an earlier pass may have put.
func (r *BackupRehearsalReconciler) putMark(ctx context.Context, etcd *etcddruid.Store, job types.UID) (int64, error) {
	c, err := r.EtcdClient(ctx, etcd)
	if err != nil {
		return 0, fmt.Errorf("connect to the etcd of Etcd %s: %w", etcd.Name(), err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(ctx, etcdRequestTimeout)
	defer cancel()
	response, err := c.Txn(ctx).
		If(clientv3.Compare(clientv3.Value(contract.RehearsalMarkKey), "=", string(job))).
		Then(clientv3.OpGet(contract.RehearsalMarkKey)).
		Else(clientv3.OpPut(contract.RehearsalMarkKey, string(job))).
		Commit()
	if err != nil {
		return 0, fmt.Errorf("put the mark into the etcd of Etcd %s: %w", etcd.Name(), err)
	}
	if response.Succeeded {
		return response.Responses[0].GetResponseRange().GetKvs()[0].GetModRevision(), nil
	}
	return response.Header.GetRevision(), nil
}

func (j rehearsed) suspended() bool { return ptr.Deref(j.Spec.Suspend, false) }

// marked is zero before the mark was put.
func (j rehearsed) marked() time.Time {
	at, _ := time.Parse(time.RFC3339, j.Annotations[markedAnnotation])
	return at
}

func (j rehearsed) revision() int64 {
	revision, _ := strconv.ParseInt(j.Annotations[revisionAnnotation], 10, 64)
	return revision
}

// lastAnswer is the last yes or no of a restore from where the Etcd saves now.
func (c *cycle) lastAnswer() *rehearsed {
	i := slices.IndexFunc(c.jobs, func(j rehearsed) bool {
		return j.Annotations[placeAnnotation] == c.place && (j.state.Answer == rehearsal.Proven || j.state.Answer == rehearsal.Failed)
	})
	if i < 0 {
		return nil
	}
	return &c.jobs[i]
}

// unsaved also holds back a Job that was marked before the store came back: the snapshots from before it left do not have its mark.
func (c *cycle) unsaved() bool { return c.saved.At.IsZero() || c.saved.None }

// late is past the time at which a change made after the newest snapshot has to be saved, too.
func (c *cycle) late() bool {
	return !c.saved.At.IsZero() && !c.now.Before(c.etcd.Expected(c.saved.At))
}

func (c *cycle) minute() int64 { return c.now.Unix() / 60 }

func (c *cycle) wakeIn(d time.Duration) { c.wake = consistency.Soonest(c.wake, d) }

// wakeAt asks for nothing at a time that has passed.
func (c *cycle) wakeAt(at time.Time) { c.wakeIn(at.Sub(c.now)) }

func (c *cycle) condition() metav1.Condition {
	if c.late() {
		return backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed, fmt.Sprintf("nothing was saved at %s since %s, and the next snapshot was due by %s: %s says why",
			c.place, formatted(c.saved.At), formatted(c.etcd.Expected(c.saved.At)), c.etcd.SidecarLog()))
	}
	switch {
	case c.saved.At.IsZero():
		return backupCondition(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending, fmt.Sprintf("Etcd %s has no snapshot Lease yet, which says when something is saved at %s", c.etcd.Name(), c.place))
	case c.saved.None:
		return backupCondition(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending, fmt.Sprintf("nothing is saved at %s yet, and the first snapshot is due by %s", c.place, formatted(c.etcd.Expected(c.saved.At))))
	case c.off:
		return backupCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "snapshots are saved, and no restore of them is rehearsed: fleet.maxConcurrentRestoreRehearsals is 0")
	}
	if last := c.lastAnswer(); last != nil {
		return c.answered(last)
	}
	unanswered := fmt.Sprintf("no restore of the snapshots at %s has succeeded yet: %s", c.place, c.step)
	failed := backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, unanswered)
	live := meta.FindStatusCondition(c.cp.Status.Conditions, lodiav1alpha1.ConditionBackupReady)
	switch {
	case live == nil:
	case live.Status == metav1.ConditionFalse && live.Reason == lodiav1alpha1.ReasonRehearsalFailed:
		return failed
	case live.Status == metav1.ConditionUnknown && c.unproven(live.LastTransitionTime.Time):
		return failed
	}
	return backupCondition(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, unanswered)
}

func (c *cycle) answered(last *rehearsed) metav1.Condition {
	if last.state.Answer == rehearsal.Proven && c.unproven(last.marked()) {
		return backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, fmt.Sprintf("no restore of the snapshots at %s has succeeded since Job %s, whose mark is of %s: %s", c.place, last.Name, formatted(last.marked()), c.step))
	}
	said := fmt.Sprintf("the snapshots at %s: %s", c.place, last.state.Words)
	if c.stuck {
		said += "; " + c.step
	}
	if last.state.Answer == rehearsal.Failed {
		said += "; a new Backup takes a full snapshot"
		if c.resting {
			said += fmt.Sprintf(", and deleting Job %s then starts the next rehearsal at once", c.jobs[0].Name)
		}
		return backupCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, fmt.Sprintf("Job %s failed on %s", last.Name, said))
	}
	return backupCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, fmt.Sprintf("Job %s restored %s", last.Name, said))
}

// unproven says whether an answer that was awaited from a time on is two days late, and asks for a pass when it will be.
func (c *cycle) unproven(from time.Time) bool {
	until := c.etcd.Expected(c.etcd.Expected(from)).Add(unprovenFor)
	c.wakeAt(until)
	return !c.now.Before(until)
}

func formatted(at time.Time) string { return at.UTC().Format(time.RFC3339) }
