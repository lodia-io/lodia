// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package members tells the members of a tenant's etcd what to do, and keeps the record of their cluster on the StatefulSet.
// It lets an empty cluster begin once in a tenant's life, and changes etcd's member list, the StatefulSet's replicas and the members' claims.
package members

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/wake"
)

const (
	Name         = "datastore-members"
	FieldManager = "lodia/" + Name

	passTime = time.Minute
)

// Reconciler reads from the cache of its Client, so that a tenant at rest costs the API server nothing.
type Reconciler struct {
	client.Client
	// Reader is live, and is asked right before what cannot be taken back, such as the removal of a voter.
	// It gives the Nodes and the volumes that members may have lost, too.
	Reader client.Reader
	Record *consistency.Record
	Etcd   *etcd.Client
	Clock  clock.PassiveClock

	mu         sync.Mutex
	remembered map[types.NamespacedName]memory
	// listed are the cluster's Nodes as they were at listedAt, for every tenant.
	listed   []node
	listedAt time.Time
	logs     faillog.Logs
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	ofEtcd := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetLabels()[lodiav1alpha1.ComponentLabel] == lodiav1alpha1.EtcdComponent
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: passTime, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(wake.On(reads, wakes))).
		Watches(&appsv1.StatefulSet{}, handler.EnqueueRequestsFromMapFunc(wake.Labelled)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(wake.Labelled), builder.WithPredicates(ofEtcd)).
		Complete(r)
}

func reads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Reason})
	return c
}

func wakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	// Of the spec a pass reads the pause alone, and the rest comes to it as the StatefulSet.
	c.Generation, c.Spec = 0, lodiav1alpha1.ControlPlaneSpec{Paused: c.Spec.Paused}
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	key := req.NamespacedName
	ctx, begins, err := r.Record.Begin(ctx, key)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, key, stored); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(key)
			r.logs.Forget(key)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := reads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		// What held before a pause may not have held in it.
		r.forget(key)
		return ctrl.Result{}, nil
	}
	read, err := r.read(ctx, cp)
	if err != nil || read == nil {
		return ctrl.Result{}, err
	}
	now := r.Clock.Now()
	for i := range read.members {
		r.survey(ctx, read, i)
	}
	m := r.remember(key, read, now)
	r.seek(ctx, read, m, now, false)
	r.weigh(ctx, read, m, now)
	changed, err := r.change(ctx, read, m, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	if stray := read.stray(); stray != "" {
		return ctrl.Result{}, errors.New(stray)
	}
	return ctrl.Result{RequeueAfter: again(read, changed, m, now)}, nil
}

// read is nil where there is no StatefulSet that cp controls.
// What the API server holds is read before what etcd says, so that no record is newer than the list that it is held against.
func (r *Reconciler) read(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*reading, error) {
	read := &reading{cp: cp, set: &appsv1.StatefulSet{}, fresh: string(uuid.NewUUID())}
	if found, err := r.find(ctx, cp, contract.EtcdName(cp.Name), read.set); !found || !metav1.IsControlledBy(read.set, cp) {
		return nil, err
	}
	var err error
	if read.birth, err = etcd.BirthOf(read.set); err != nil {
		return nil, err
	}
	wanted, err := etcd.WantedMembers(read.set)
	if err != nil {
		return nil, err
	}
	read.wanted = int(wanted)
	if read.records, err = etcd.RecordsOf(read.set); err != nil {
		return nil, err
	}
	for i := range read.members {
		if err := r.readObjects(ctx, read, i); err != nil {
			return nil, err
		}
	}
	return read, r.ask(ctx, read)
}

func (r *Reconciler) readObjects(ctx context.Context, read *reading, i int) error {
	m, pod, claim := &read.members[i], &corev1.Pod{}, &corev1.PersistentVolumeClaim{}
	if found, err := r.find(ctx, read.cp, read.claimName(i), claim); err != nil {
		return err
	} else if found {
		m.claim = claim
	}
	// Another's pod may have the name, and is none of the member's to delete.
	if found, err := r.find(ctx, read.cp, read.podName(i), pod); !found || !metav1.IsControlledBy(pod, read.set) {
		return err
	}
	m.pod = pod
	var err error
	if m.word, err = etcdpage.ReadWord([]byte(pod.Annotations[lodiav1alpha1.EtcdStartAnnotation])); err != nil {
		return fmt.Errorf("read the annotation %s of Pod %s: %w", lodiav1alpha1.EtcdStartAnnotation, pod.Name, err)
	}
	return nil
}

// ask asks every pod for its page and its etcd, and after them a learner for what it holds.
func (r *Reconciler) ask(ctx context.Context, read *reading) error {
	cp := read.cp
	log, now := r.logs.Of(client.ObjectKeyFromObject(cp)), r.Clock.Now()
	// Side by side, since each can take its whole time.
	var wg sync.WaitGroup
	var panicked [2 * etcd.MostMembers]error
	for i := range read.members {
		m := &read.members[i]
		if m.pod == nil {
			continue
		}
		wg.Go(func() {
			defer recovered(ctx, &panicked[2*i])
			m.page, m.unpaged = r.Etcd.Page(ctx, m.pod)
		})
		wg.Go(func() {
			defer recovered(ctx, &panicked[2*i+1])
			m.answer, m.unasked = r.Etcd.Ask(ctx, cp.Name, read.set, m.pod)
		})
	}
	wg.Wait()
	if err := errors.Join(panicked[:]...); err != nil {
		return err
	}
	for _, m := range read.members {
		if m.pod == nil {
			continue
		}
		log.Info(ctx, now, "read the page of the etcd member", m.unpaged, "pod", m.pod.Name)
		log.Info(ctx, now, "ask the etcd member", m.unasked, "pod", m.pod.Name)
		if m.answer != nil {
			log.Info(ctx, now, "read the metrics of the etcd member", m.answer.Unmeasured, "pod", m.pod.Name)
		}
	}
	read.look()
	if read.stray() != "" {
		return nil
	}
	learners := read.which(read.learns)
	// A learner that got the whole database of an idle cluster does not say that it runs until another entry comes into the log.
	// The last voter but one learns of a removal by the entry after it, too
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/v3_server.go#L805-L811).
	if len(learners) > 0 || read.answered() && !read.every(read.onRecord, func(i int) bool { return read.joins(i) != nil || read.votes(i) }) {
		at := read.members[read.which(read.serves)[0]].pod
		log.Info(ctx, now, "list the alarms of the etcd cluster", r.Etcd.ListAlarms(ctx, cp.Name, read.set, at), "pod", at.Name)
	}
	for _, i := range learners {
		m := &read.members[i]
		if !read.answers(i) {
			continue
		}
		var err error
		m.held, err = r.Etcd.Held(ctx, cp.Name, read.set, m.pod, m.answer)
		log.Info(ctx, now, "read what the etcd learner holds", err, "pod", m.pod.Name)
	}
	return nil
}

// recovered makes a panic of a goroutine the pass's error, as controller-runtime does on the pass's own goroutine alone: any other panic ends the operator
// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/internal/controller/controller.go#L196-L213).
func recovered(ctx context.Context, err *error) {
	if panicked := recover(); panicked != nil {
		for _, handle := range utilruntime.PanicHandlers {
			handle(ctx, panicked)
		}
		*err = fmt.Errorf("panic: %v [recovered]", panicked)
	}
}

func (r *Reconciler) find(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string, obj client.Object) (bool, error) {
	err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, obj)
	if err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return true, nil
}

func (r *Reconciler) remember(key types.NamespacedName, read *reading, now time.Time) memory {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.remembered == nil {
		r.remembered = map[types.NamespacedName]memory{}
	}
	m := r.remembered[key].after(read, now)
	r.remembered[key] = m
	return m
}

func (r *Reconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.remembered, key)
}
