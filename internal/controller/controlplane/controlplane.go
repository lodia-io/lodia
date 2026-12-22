// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package controlplane is the builder, the controller that decides what a ControlPlane may run, runs its etcd and writes its Services, routes and Deployments
// (docs/decisions/one-controller-builds-a-control-plane.md).
package controlplane

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/objectwrite"
)

const (
	Name         = "controlplane"
	FieldManager = "lodia/" + Name

	// partTimeout is for each part and each decision, so that one that hangs leaves the others their time, and the status its write.
	partTimeout = 40 * time.Second

	// A failure brings the pass back after comesBack, doubling to comesBackAtMost.
	comesBack       = time.Second
	comesBackAtMost = time.Minute
)

type Reconciler struct {
	client.Client
	// Reader must not be a cache.
	Reader client.Reader
	Record *consistency.Record
	// Decider, Datastore and Parts get the fields above from SetupWithManager, and the field manager.
	Decider   *lifecycle.Decider
	Datastore *datastore.Part
	Parts     *workloads.Parts

	written objectwrite.Memory

	remembering sync.Mutex
	tenants     map[types.NamespacedName]*tenant
}

// tenant is what the passes over one ControlPlane leave the next.
type tenant struct {
	uid       types.UID
	datastore datastore.Memory
	workloads workloads.Memory
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=lodia.io,resources=backups,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups=lodia.io,resources=datastoreclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcdopstasks;etcdcopybackupstasks,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=list
// +kubebuilder:rbac:groups="",resources=services;configmaps,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;patch;delete
// No call needs the delete on secrets.
// Without it OwnerReferencesPermissionEnforcement refuses the ownerRef of an adoption.
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=list;patch;delete
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get
// +kubebuilder:rbac:groups="",resources=nodes,verbs=list
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=list
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=tlsroutes,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways,verbs=list;watch
// +kubebuilder:rbac:groups=gateway.envoyproxy.io,resources=backendtrafficpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// The chart writes the get on etcd-druid's Deployment as a Role in its namespace, which no marker can name.

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Decider.Client, r.Decider.Reader, r.Decider.Manager = r.Client, r.Reader, FieldManager
	r.Decider.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	r.Datastore.Client, r.Datastore.Reader, r.Datastore.Manager = r.Client, r.Reader, FieldManager
	r.Parts.Client, r.Parts.Reader, r.Parts.Manager = r.Client, r.Reader, FieldManager
	b := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: workers,
			RateLimiter:             workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](comesBack, comesBackAtMost),
		}).
		For(&lodiav1alpha1.ControlPlane{})
	r.Decider.Watch(b)
	if err := r.Datastore.Watch(b); err != nil {
		return err
	}
	if err := r.Parts.Watch(mgr, b); err != nil {
		return err
	}
	return b.Complete(r)
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	ctx, begins, err := r.Record.Begin(ctx, req.NamespacedName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	record := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, record); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.gone(ctx, req.NamespacedName)
	}
	return r.pass(ctx, record)
}

// pass decides, and where the decision moves nothing that the parts go by, has them act and decides again by what they found.
// It ends with one write of the status, unless a read of the cache fails, or the object is gone by then or let go.
func (r *Reconciler) pass(ctx context.Context, record *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
	t := r.tenant(record)
	paused, deleted := ptr.Deref(record.Spec.Paused, false), !record.DeletionTimestamp.IsZero()
	seen := &seen{}
	if !paused && !deleted {
		var err error
		if record, seen, err = r.look(ctx, record, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	d, unread := r.decide(ctx, record, seen.told, seen.rollouts)
	if d == nil {
		return ctrl.Result{}, unread
	}
	if paused || d.Moves(record) {
		return ctrl.Result{}, errors.Join(unread, r.Decider.Write(ctx, record, func(*lodiav1alpha1.ControlPlane) {}, d))
	}
	found := r.act(ctx, record, d, t, seen)
	if found.datastore.Released {
		return ctrl.Result{}, errors.Join(unread, found.err)
	}
	newest := &lodiav1alpha1.ControlPlane{}
	if err := client.IgnoreNotFound(r.Get(ctx, client.ObjectKeyFromObject(record), newest)); err != nil {
		return ctrl.Result{}, errors.Join(unread, found.err, err)
	}
	// What was found is of an object that is gone.
	if newest.UID != record.UID {
		return ctrl.Result{}, errors.Join(unread, found.err)
	}
	laid := newest.DeepCopy()
	found.lay(laid)
	d, again := r.decide(ctx, laid, laid.Status.MemberRestore, found.rollouts(seen.rollouts))
	if d == nil {
		return ctrl.Result{}, errors.Join(unread, found.err, again)
	}
	if err := errors.Join(unread, found.err, again, r.Decider.Write(ctx, newest, found.lay, d)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: consistency.Soonest(found.again, d.Again)}, nil
}

// seen is what a pass finds before its first decision, and nothing for a tenant that is paused or deleted.
type seen struct {
	told     lodiav1alpha1.MemberRestoreStatus
	etcd     *datastore.Look
	rollouts map[string]workloads.Rollout
}

// look returns the copy with the datastore's finalizer, which stands before anything is created.
func (r *Reconciler) look(ctx context.Context, record *lodiav1alpha1.ControlPlane, t *tenant) (*lodiav1alpha1.ControlPlane, *seen, error) {
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	record, err := r.Datastore.Hold(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	out := &seen{told: r.Datastore.Latches.Record(record)}
	if out.etcd, err = r.Datastore.Look(ctx, record, &t.datastore); err != nil {
		return nil, nil, err
	}
	rollouts, err := r.Parts.Rollouts(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	out.rollouts = withEtcd(rollouts, out.etcd.Rollout())
	return record, out, nil
}

func withEtcd(rollouts map[string]workloads.Rollout, etcd *datastore.Rollout) map[string]workloads.Rollout {
	out := maps.Clone(rollouts)
	delete(out, lifecycle.Etcd)
	if etcd != nil {
		out[lifecycle.Etcd] = workloads.Rollout{Revision: etcd.Revision, Count: etcd.Count}
	}
	return out
}

func (r *Reconciler) decide(ctx context.Context, cp *lodiav1alpha1.ControlPlane, told lodiav1alpha1.MemberRestoreStatus, rollouts map[string]workloads.Rollout) (*lifecycle.Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	return r.Decider.Decide(ctx, cp, told, rollouts)
}

// found is what the parts of a pass found, without exposed and deployed for a tenant that is being deleted.
type found struct {
	writes    *objectwrite.Pass
	exposed   *workloads.Exposed
	datastore *datastore.Built
	deployed  *workloads.Deployed
	err       error
	again     time.Duration
}

func (f *found) lay(next *lodiav1alpha1.ControlPlane) {
	if f.deployed != nil {
		f.exposed.Lay(next, f.writes)
		f.deployed.Lay(next, f.writes)
	}
	f.datastore.Lay(next, f.writes)
}

func (f *found) rollouts(before map[string]workloads.Rollout) map[string]workloads.Rollout {
	if f.deployed == nil {
		return before
	}
	return withEtcd(f.deployed.Rollouts(before), f.datastore.Rollout)
}

func (r *Reconciler) act(ctx context.Context, record *lodiav1alpha1.ControlPlane, d *lifecycle.Decision, t *tenant, seen *seen) *found {
	writer := objectwrite.Writer{Client: r.Client, Live: r.Reader, Manager: FieldManager, Memory: &r.written}
	out := &found{writes: writer.Pass(record, r.Parts.Held(record))}
	if !record.DeletionTimestamp.IsZero() {
		ending := &workloads.Ending{}
		if controllerutil.ContainsFinalizer(record, lodiav1alpha1.DatastoreFinalizer) {
			within(ctx, func(ctx context.Context) {
				ending = r.Parts.End(ctx, record)
			})
		}
		within(ctx, func(ctx context.Context) {
			out.datastore = r.Datastore.Finalize(ctx, record, out.writes, &t.datastore, ending.Ended, ending.Refused)
		})
		out.err, out.again = errors.Join(ending.Err, out.datastore.Err), out.datastore.Again
		return out
	}
	within(ctx, func(ctx context.Context) {
		out.exposed = r.Parts.Expose(ctx, record, out.writes, &t.workloads)
	})
	within(ctx, func(ctx context.Context) {
		out.datastore = r.Datastore.Build(ctx, record, out.writes, &t.datastore, seen.etcd)
	})
	within(ctx, func(ctx context.Context) {
		out.deployed = r.Parts.Deploy(ctx, record, out.writes, &t.workloads, out.exposed, out.datastore.Serves(record))
	})
	out.err = errors.Join(out.exposed.Err, out.datastore.Err, out.deployed.Err)
	// After the last write of every part, so that a webhook that hangs holds up none of them.
	within(ctx, func(ctx context.Context) {
		out.err = errors.Join(out.err, out.writes.Try(ctx, slices.Concat(out.exposed.Tries, out.datastore.Tries, out.deployed.Tries)...))
	})
	if d.CreateBackup != "" {
		within(ctx, func(ctx context.Context) {
			out.err = errors.Join(out.err, r.createBackup(ctx, record, d.CreateBackup))
		})
	}
	out.again = consistency.Soonest(out.exposed.Again, out.datastore.Again, out.deployed.Again)
	// No event tells of the end of a refusal.
	if out.writes.Refused() {
		out.again = consistency.Soonest(out.again, time.Minute)
	}
	return out
}

func within(ctx context.Context, run func(context.Context)) {
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	run(ctx)
}

func (r *Reconciler) createBackup(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string) error {
	err := r.Create(ctx, &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}},
	})
	if client.IgnoreAlreadyExists(err) != nil {
		return fmt.Errorf("create Backup %s: %w", name, err)
	}
	return nil
}

// tenant forgets all that is remembered of another object of the name.
func (r *Reconciler) tenant(cp *lodiav1alpha1.ControlPlane) *tenant {
	key := client.ObjectKeyFromObject(cp)
	r.remembering.Lock()
	defer r.remembering.Unlock()
	if r.tenants == nil {
		r.tenants = map[types.NamespacedName]*tenant{}
	}
	if t := r.tenants[key]; t == nil || t.uid != cp.UID {
		r.written.Forget(key)
		r.tenants[key] = &tenant{uid: cp.UID}
	}
	return r.tenants[key]
}

// gone takes what no owner reference takes with a ControlPlane.
func (r *Reconciler) gone(ctx context.Context, key types.NamespacedName) error {
	r.remembering.Lock()
	delete(r.tenants, key)
	r.remembering.Unlock()
	r.written.Forget(key)
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	copied, err := r.Datastore.KeptCopy(ctx, r.Client, key)
	docs, unlisted := r.Parts.Documents(ctx, key)
	unread := errors.Join(err, unlisted)
	if copied == nil && len(docs) == 0 {
		return unread
	}
	// Live: the cache can lack a ControlPlane that was made again, whose event brings another pass.
	if err := r.Reader.Get(ctx, key, &lodiav1alpha1.ControlPlane{}); !apierrors.IsNotFound(err) {
		return errors.Join(unread, err)
	}
	return errors.Join(unread, r.Datastore.ReleaseCopy(ctx, copied), r.Parts.Unpublish(ctx, docs))
}
