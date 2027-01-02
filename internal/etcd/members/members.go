// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package members tells the members of a tenant's etcd what to do, and keeps the record of their cluster on the StatefulSet.
// It lets an empty cluster begin once in a tenant's life, and replaces a pod of an older template.
package members

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	logf "sigs.k8s.io/controller-runtime/pkg/log"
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
	// Reader is live, and is asked right before a pod is deleted or told to go and nowhere else.
	Reader client.Reader
	Record *consistency.Record
	Etcd   *etcd.Client
	Clock  clock.PassiveClock

	mu         sync.Mutex
	remembered map[types.NamespacedName]memory
	logs       faillog.Logs
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	ofEtcd := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetLabels()[lodiav1alpha1.ComponentLabel] == lodiav1alpha1.EtcdComponent
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: passTime, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(wake.On(wake.Copy, wakes))).
		Watches(&appsv1.StatefulSet{}, handler.EnqueueRequestsFromMapFunc(wake.Labelled)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(wake.Labelled), builder.WithPredicates(ofEtcd)).
		Complete(r)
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
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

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
	cp := wake.Copy(stored)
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
	m := r.remember(key, read, now)
	c := choose(read, m, now)
	if err := r.make(ctx, read, c); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: again(read, c, m, now)}, nil
}

// read is nil where there is no StatefulSet that cp controls.
func (r *Reconciler) read(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*reading, error) {
	read := &reading{cp: cp, set: &appsv1.StatefulSet{}, fresh: string(uuid.NewUUID())}
	if found, err := r.find(ctx, cp, contract.EtcdName(cp.Name), read.set); !found || !metav1.IsControlledBy(read.set, cp) {
		return nil, err
	}
	var err error
	if read.birth, err = etcd.BirthOf(read.set); err != nil {
		return nil, err
	}
	if read.wanted, err = etcd.WantedMembers(read.set); err != nil {
		return nil, err
	}
	if read.records, err = etcd.RecordsOf(read.set); err != nil {
		return nil, err
	}
	pod, claim := &corev1.Pod{}, &corev1.PersistentVolumeClaim{}
	if found, err := r.find(ctx, cp, read.claimName(), claim); err != nil {
		return nil, err
	} else if found {
		read.claim = claim
	}
	// Another's pod may have the name, and is none of the member's to delete.
	if found, err := r.find(ctx, cp, read.podName(), pod); !found || !metav1.IsControlledBy(pod, read.set) {
		return read, err
	}
	read.pod = pod
	if read.word, err = etcdpage.ReadWord([]byte(pod.Annotations[lodiav1alpha1.EtcdStartAnnotation])); err != nil {
		return nil, fmt.Errorf("read the annotation %s of Pod %s: %w", lodiav1alpha1.EtcdStartAnnotation, pod.Name, err)
	}
	// Side by side, since each can take its whole time.
	var wg sync.WaitGroup
	var panicked [2]error
	wg.Go(func() {
		defer recovered(ctx, &panicked[0])
		read.page, read.unpaged = r.Etcd.Page(ctx, pod)
	})
	wg.Go(func() {
		defer recovered(ctx, &panicked[1])
		read.answer, read.unasked = r.Etcd.Ask(ctx, cp.Name, read.set, pod)
	})
	wg.Wait()
	if err := errors.Join(panicked[:]...); err != nil {
		return nil, err
	}
	log, now := r.logs.Of(client.ObjectKeyFromObject(cp)), r.Clock.Now()
	log.Info(ctx, now, "read the page of the etcd member", read.unpaged, "pod", pod.Name)
	log.Info(ctx, now, "ask the etcd member", read.unasked, "pod", pod.Name)
	return read, nil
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

// make sends one request at most.
func (r *Reconciler) make(ctx context.Context, read *reading, c change) error {
	log := logf.FromContext(ctx).WithValues("pod", read.podName())
	switch c.do {
	case nothing:
		return r.record(ctx, read, read.records)
	case writeRecords:
		log.Info("the record of the etcd cluster changes", "formed", c.records.Formed, "seeding", c.records.Seeding)
		return r.record(ctx, read, c.records)
	case writeWord:
		if c.word.Go {
			if stands, err := r.stillStarts(ctx, read); err != nil || !stands {
				return err
			}
		}
		log.Info("the etcd member gets a word", "word", c.word)
		text, err := etcdpage.WriteWord(c.word)
		if err != nil {
			return fmt.Errorf("write the word for Pod %s: %w", read.podName(), err)
		}
		return r.annotate(ctx, read.pod, lodiav1alpha1.EtcdStartAnnotation, string(text))
	case takeWordOff:
		log.Info("the word goes off the etcd member", "word", read.word.ID)
		return r.annotate(ctx, read.pod, lodiav1alpha1.EtcdStartAnnotation, "")
	case deletePod:
		if stands, err := r.stillReplaceable(ctx, read); err != nil || !stands {
			return err
		}
		log.Info("the etcd member's pod of an older template is deleted", "uid", read.pod.UID)
		return gone(r.Delete(ctx, read.pod, client.Preconditions{UID: &read.pod.UID}))
	}
	return nil
}

// stillReplaceable asks the API server, since the cache may not know yet that the claim is marked for deletion, and then the data goes with the pod.
func (r *Reconciler) stillReplaceable(ctx context.Context, read *reading) (bool, error) {
	live := *read
	live.set, live.claim = &appsv1.StatefulSet{}, &corev1.PersistentVolumeClaim{}
	for _, each := range []struct{ cached, live client.Object }{{read.set, live.set}, {read.claim, live.claim}} {
		if stands, err := r.stands(ctx, each.cached, each.live); err != nil || !stands {
			return false, err
		}
	}
	return live.replaceable(), nil
}

// stillStarts asks the API server, since by an older copy of the start the pod would begin the cluster of a word that is no longer the newest.
func (r *Reconciler) stillStarts(ctx context.Context, read *reading) (bool, error) {
	live := &appsv1.StatefulSet{}
	if stands, err := r.stands(ctx, read.set, live); err != nil || !stands {
		return false, err
	}
	return live.Annotations[lodiav1alpha1.EtcdSeedingAnnotation] == read.set.Annotations[lodiav1alpha1.EtcdSeedingAnnotation], nil
}

// stands reads live the object that the cache has, and says whether it is the same one.
func (r *Reconciler) stands(ctx context.Context, cached, live client.Object) (bool, error) {
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(cached), live); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return live.GetUID() == cached.GetUID(), nil
}

// record writes the records and what the members say in one patch, which names the version that was read.
func (r *Reconciler) record(ctx context.Context, read *reading, records etcd.Records) error {
	records.Says = say(read, records)
	written := read.set.DeepCopy()
	if err := records.Write(written); err != nil {
		return err
	}
	if maps.Equal(read.set.Annotations, written.Annotations) {
		return nil
	}
	return gone(r.Patch(ctx, written, client.MergeFromWithOptions(read.set, client.MergeFromWithOptimisticLock{}), client.FieldOwner(FieldManager)))
}

// annotate takes the key off where the value is empty.
// Its patch names that key alone: computed from the cache's copy of a pod, which has no other annotation, it would take all of them off.
func (r *Reconciler) annotate(ctx context.Context, obj client.Object, key, value string) error {
	annotation := map[string]any{key: value}
	if value == "" {
		annotation[key] = nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": obj.GetUID(), "resourceVersion": obj.GetResourceVersion(), "annotations": annotation}})
	if err != nil {
		return err
	}
	answer := obj.DeepCopyObject().(client.Object)
	return gone(r.Patch(ctx, answer, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)))
}

// gone takes an object that is not there any more, or has changed since, for what the next pass finds.
func gone(err error) error {
	return consistency.Locked(client.IgnoreNotFound(err))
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
