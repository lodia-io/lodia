// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package controlplane is the builder, the controller that decides what a ControlPlane may run, issues its certificates, runs its etcd and writes its Services, routes and Deployments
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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/wake"
)

const (
	Name = contract.Builder

	// partTimeout is for each part, so that one that hangs leaves the others their time, and the status its write.
	partTimeout = 40 * time.Second
	// pkiTimeout is for a run of PKI instead.
	// A generation of etcd's certificates counts only once all five of its Secrets are written, and a webhook that hangs takes ten seconds of each write by default.
	pkiTimeout = time.Minute
)

type Reconciler struct {
	client.Client
	// Reader must not be a cache.
	Reader client.Reader
	Record *consistency.Record
	// Decider, PKI, Datastore and Parts get the fields above from SetupWithManager.
	Decider   *lifecycle.Decider
	PKI       *pki.Part
	Datastore *datastore.Part
	Parts     *workloads.Parts

	written objectwrite.Memory

	remembering sync.Mutex
	tenants     map[types.NamespacedName]*tenant
}

// tenant is what the passes over one ControlPlane leave the next.
type tenant struct {
	uid       types.UID
	pki       pki.Memory
	datastore datastore.Memory
	workloads workloads.Memory
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=lodia.io,resources=backups,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups=lodia.io,resources=credentialrotations,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=credentialrotations/status,verbs=patch
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingadmissionpolicies;validatingadmissionpolicybindings,verbs=get,resourceNames=credentialrotations.lodia.io
// +kubebuilder:rbac:groups=lodia.io,resources=datastoreclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcdopstasks;etcdcopybackupstasks,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch
// No code deletes a Deployment: OwnerReferencesPermissionEnforcement asks for the right when an ownerless one is adopted
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/gc/gc_admission.go#L103-L118).
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=list
// +kubebuilder:rbac:groups="",resources=services;configmaps,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;patch;delete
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
	r.Decider.Client, r.Decider.Reader = r.Client, r.Reader
	r.Decider.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	r.PKI.Client, r.PKI.Reader, r.PKI.Events = r.Client, r.Reader, r.Decider.Events
	r.Datastore.Client, r.Datastore.Reader = r.Client, r.Reader
	r.Parts.Client, r.Parts.Reader = r.Client, r.Reader
	b := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(ownWatch)).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(wake.Labelled), builder.WithPredicates(readSecrets)).
		Watches(&lodiav1alpha1.CredentialRotation{}, handler.EnqueueRequestsFromMapFunc(rotated))
	r.Decider.Watch(b)
	r.Datastore.Watch(b)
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
// It ends with a write of the status.
// It writes none where a read of the cache fails, a pause or a deletion has come or gone, or the object is gone by then or let go.
func (r *Reconciler) pass(ctx context.Context, record *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
	t := r.tenant(record)
	record, seen, err := r.look(ctx, record, t)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	paused := ptr.Deref(record.Spec.Paused, false)
	var untold error
	if paused || !record.DeletionTimestamp.IsZero() {
		within(ctx, partTimeout, func(ctx context.Context) {
			untold = r.PKI.Wait(ctx, record)
		})
	}
	d, err := r.Decider.Decide(ctx, record, seen.rollouts, seen.lay)
	ends := d == nil
	if !ends && (paused || d.Moves(record)) {
		read := record
		record, d, err = r.Decider.Write(ctx, read, seen.rollouts, seen.lay, nil)
		// What moves by the look may have to wait after all, as for a slot that another tenant has taken since: that holds up no part.
		ends = d == nil || paused || d.Moves(read)
	}
	if ends {
		return ctrl.Result{}, errors.Join(untold, client.IgnoreNotFound(err))
	}
	found := r.act(ctx, record, d, t, seen)
	err = errors.Join(untold, err, found.err)
	if found.datastore.Released {
		return ctrl.Result{}, err
	}
	_, d, unwritten := r.Decider.Write(ctx, record, found.rollouts(seen.rollouts), found.lay, found.uncreated)
	if err = errors.Join(err, client.IgnoreNotFound(unwritten)); err != nil || d == nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: consistency.Soonest(found.again, d.Again)}, nil
}

// seen is what a pass finds before its first decision, and empty for a tenant that is paused or deleted, where nothing is looked at.
type seen struct {
	told     *lodiav1alpha1.MemberRestoreStatus
	etcd     *datastore.Look
	rollouts map[string]workloads.Rollout
	issuers  pki.Issuers
	secrets  []metav1.PartialObjectMetadata
}

func (s *seen) lay(next *lodiav1alpha1.ControlPlane) {
	if s.told != nil {
		next.Status.MemberRestore = *s.told
	}
}

// look returns the copy that the pass goes on with: the datastore's finalizer stands before anything is created.
func (r *Reconciler) look(ctx context.Context, record *lodiav1alpha1.ControlPlane, t *tenant) (*lodiav1alpha1.ControlPlane, *seen, error) {
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	record, err := r.Datastore.Hold(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	if ptr.Deref(record.Spec.Paused, false) || !record.DeletionTimestamp.IsZero() {
		return record, &seen{}, nil
	}
	out := &seen{told: new(r.Datastore.Latches.Record(record))}
	if out.etcd, err = r.Datastore.Look(ctx, record, &t.datastore); err != nil {
		return nil, nil, err
	}
	rollouts, err := r.Parts.Rollouts(ctx, record)
	if err != nil {
		return nil, nil, err
	}
	out.rollouts = withEtcd(rollouts, out.etcd.Rollout())
	if out.issuers, err = r.Parts.Issuers(ctx, record); err != nil {
		return nil, nil, err
	}
	secrets := &metav1.PartialObjectMetadataList{}
	secrets.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
	if err := r.List(ctx, secrets, client.InNamespace(record.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: record.Name}); err != nil {
		return nil, nil, err
	}
	out.secrets = secrets.Items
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

// found is what the parts of a pass found, and for a tenant that is being deleted the datastore's part alone.
type found struct {
	writes    *objectwrite.Pass
	exposed   *workloads.Exposed
	answered  *pki.Answered
	datastore *datastore.Built
	deployed  *workloads.Deployed
	// uncreated is why the Backup that the decision asks for could not be created.
	uncreated error
	err       error
	again     time.Duration
}

func (f *found) lay(next *lodiav1alpha1.ControlPlane) {
	if f.deployed != nil {
		f.exposed.Lay(next, f.writes)
		f.answered.Lay(next)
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
	writer := objectwrite.Writer{Client: r.Client, Live: r.Reader, Manager: contract.BuilderFieldManager, Memory: &r.written}
	out := &found{writes: writer.Pass(record, r.Parts.Held(record))}
	if !record.DeletionTimestamp.IsZero() {
		ending := &workloads.Ending{}
		if controllerutil.ContainsFinalizer(record, lodiav1alpha1.DatastoreFinalizer) {
			within(ctx, partTimeout, func(ctx context.Context) {
				ending = r.Parts.End(ctx, record)
			})
		}
		within(ctx, partTimeout, func(ctx context.Context) {
			out.datastore = r.Datastore.Finalize(ctx, record, out.writes, &t.datastore, ending.Ended, ending.Refused)
		})
		out.err, out.again = errors.Join(ending.Err, out.datastore.Err), out.datastore.Again
		return out
	}
	within(ctx, partTimeout, func(ctx context.Context) {
		out.exposed = r.Parts.Expose(ctx, record, out.writes, &t.workloads)
	})
	before := pki.Seen{Secrets: seen.secrets, NoEtcdYet: !seen.etcd.HadEtcd(record), Etcd: r.Datastore.Members(record, seen.etcd), Issuers: seen.issuers, RolledOut: seen.rollouts[lodiav1alpha1.ControllerManagerComponent].ProgressTime}
	for _, rollout := range seen.rollouts {
		if rollout.RestartTime.After(before.TemplateTime) {
			before.TemplateTime = rollout.RestartTime
		}
	}
	within(ctx, pkiTimeout, func(ctx context.Context) {
		out.answered = r.PKI.Answer(ctx, record, out.exposed.Endpoint(), before, &t.pki)
	})
	within(ctx, partTimeout, func(ctx context.Context) {
		out.datastore = r.Datastore.Build(ctx, record, out.writes, &t.datastore, seen.etcd, seen.secrets, out.answered)
	})
	within(ctx, partTimeout, func(ctx context.Context) {
		out.deployed = r.Parts.Deploy(ctx, record, out.writes, &t.workloads, out.exposed, out.answered, out.datastore.Open)
	})
	out.err = errors.Join(out.exposed.Err, out.answered.Err, out.datastore.Err, out.deployed.Err)
	// After the last write of every part, so that a webhook that hangs holds up none of them.
	within(ctx, partTimeout, func(ctx context.Context) {
		out.err = errors.Join(out.err, out.writes.Try(ctx, slices.Concat(out.exposed.Tries, out.datastore.Tries, out.deployed.Tries)...))
	})
	if d.CreateBackup != "" {
		within(ctx, partTimeout, func(ctx context.Context) {
			out.uncreated = r.createBackup(ctx, record, d.CreateBackup)
		})
		if out.uncreated != nil {
			out.err = errors.Join(out.err, fmt.Errorf("create Backup %s: %w", d.CreateBackup, out.uncreated))
		}
	}
	out.again = consistency.Soonest(out.exposed.Again, out.answered.Again, out.datastore.Again, out.deployed.Again)
	// No event tells of the end of a refusal.
	if out.writes.Refused() {
		out.again = consistency.Soonest(out.again, time.Minute)
	}
	return out
}

func within(ctx context.Context, timeout time.Duration, run func(context.Context)) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	run(ctx)
}

func (r *Reconciler) createBackup(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string) error {
	return client.IgnoreAlreadyExists(r.Create(ctx, &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}},
	}, client.FieldOwner(contract.BuilderFieldManager)))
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

// gone takes what no owner reference takes with a ControlPlane, and tells its rotations.
func (r *Reconciler) gone(ctx context.Context, key types.NamespacedName) error {
	r.remembering.Lock()
	delete(r.tenants, key)
	r.remembering.Unlock()
	r.written.Forget(key)
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	copied, err := r.Datastore.KeptCopy(ctx, r.Client, key)
	docs, unlisted := r.Parts.Documents(ctx, key)
	untold, unheard := r.PKI.Untold(ctx, key)
	unread := errors.Join(err, unlisted, unheard)
	if copied == nil && len(docs) == 0 && len(untold) == 0 {
		return unread
	}
	// Live: the cache can lack a ControlPlane that was made again, whose event brings another pass.
	if err := r.Reader.Get(ctx, key, &lodiav1alpha1.ControlPlane{}); !apierrors.IsNotFound(err) {
		return errors.Join(unread, err)
	}
	return errors.Join(unread, r.Datastore.ReleaseCopy(ctx, copied), r.Parts.Unpublish(ctx, docs), r.PKI.Tell(ctx, key, untold))
}
