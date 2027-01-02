// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/metrics"
)

const (
	SampleName = "datastore-sample"

	sampleEvery = time.Minute

	// sampleTimeout bounds a pass.
	// A sample is served from this long after its pass began, so that each stands for sampleEvery whatever its pass took.
	// An alert that holds for a minute then never fires on a single sample.
	sampleTimeout = 5 * time.Second

	// etcdCallsTime is what the calls to the etcd need.
	// A client that leaves less keeps no sample, so that a slow management API never makes a healthy etcd leaderless.
	etcdCallsTime = time.Second
)

// SampleReconciler samples each etcd for Lodia's metrics, and writes nothing.
type SampleReconciler struct {
	Record     *consistency.Record
	Cache      client.Reader
	EtcdClient func(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod) (*clientv3.Client, error)
	Clock      clock.PassiveClock

	mu   sync.Mutex
	kept map[types.NamespacedName]*kept
	logs faillog.Logs
}

// kept has the sample before, too. It is served until the time of the newest one comes.
type kept struct {
	uid              types.UID
	latest, previous *timed
}

type timed struct {
	from   time.Time
	sample metrics.EtcdSample
}

// SetupWithManager lets no update through, so that a write of a status adds no call to the etcd.
func (r *SampleReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(SampleName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: sampleTimeout, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(predicate.Funcs{UpdateFunc: func(event.UpdateEvent) bool { return false }})).
		Complete(r)
}

// Reconcile returns no error on any path: beside one, controller-runtime drops RequeueAfter, and the pass comes back by the back-off
// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/internal/controller/controller.go#L486-L497).
func (r *SampleReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	start := r.Clock.Now()
	// Begin can outlast sampleEvery, and for a RequeueAfter that is not positive controller-runtime would not come back
	// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/internal/controller/controller.go#L498-L515).
	again := func() (ctrl.Result, error) {
		return ctrl.Result{RequeueAfter: max(sampleEvery-r.Clock.Since(start), time.Second)}, nil
	}
	log := r.logs.Of(req.NamespacedName)
	ctx, begins, err := r.Record.Begin(ctx, req.NamespacedName)
	log.Info(ctx, start, "begin the pass", err)
	if err != nil {
		return again()
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	cp := &lodiav1alpha1.ControlPlane{}
	err = r.Cache.Get(ctx, req.NamespacedName, cp)
	log.Info(ctx, start, "read the ControlPlane", client.IgnoreNotFound(err))
	if err != nil {
		r.forget(req.NamespacedName)
		if apierrors.IsNotFound(err) {
			r.logs.Forget(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return again()
	}
	if !cp.DeletionTimestamp.IsZero() {
		r.forget(req.NamespacedName)
		r.logs.Forget(req.NamespacedName)
		return again()
	}
	r.pass(ctx, cp, start, log)
	return again()
}

func (r *SampleReconciler) pass(ctx context.Context, cp *lodiav1alpha1.ControlPlane, start time.Time, log *faillog.Log) {
	key := client.ObjectKeyFromObject(cp)
	set, err := r.sampled(ctx, cp)
	log.Info(ctx, start, "read the StatefulSet of etcd", err)
	if set == nil {
		r.forget(key)
		return
	}
	sample, ok := r.sample(ctx, cp, set, start, log)
	if !ok {
		r.forget(key)
		return
	}
	r.keep(key, cp.UID, start, sample)
}

func (r *SampleReconciler) sampled(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*etcdSet, error) {
	if ptr.Deref(cp.Spec.Paused, false) {
		return nil, nil
	}
	own, err := ownEtcd(ctx, r.Cache, cp)
	if err != nil || own == nil {
		return nil, err
	}
	set, err := etcdSetOf(own)
	// An etcd without a cluster on record is still on its way, and has no leader to page about.
	if err != nil || set.records.Formed == nil {
		return nil, err
	}
	return set, nil
}

// sample is false without a client in time, since a slow read of its certificate says nothing about the etcd.
func (r *SampleReconciler) sample(ctx context.Context, cp *lodiav1alpha1.ControlPlane, set *etcdSet, start time.Time, log *faillog.Log) (metrics.EtcdSample, bool) {
	pod, err := memberToAsk(ctx, r.Cache, cp, set)
	if err == nil && pod == nil {
		log.Info(ctx, start, "connect to the etcd", errors.New("no pod of it has an address"), "etcd", set.Name)
		return metrics.EtcdSample{}, true
	}
	var c *clientv3.Client
	if err == nil {
		c, err = r.EtcdClient(ctx, cp.Name, set.StatefulSet, pod)
	}
	if err == nil {
		defer func() { _ = c.Close() }()
		if deadline, _ := ctx.Deadline(); time.Until(deadline) < etcdCallsTime {
			err = errors.New("less than " + etcdCallsTime.String() + " was left for its calls")
		}
	}
	log.Info(ctx, start, "connect to the etcd", err, "etcd", set.Name)
	if err != nil {
		return metrics.EtcdSample{}, false
	}
	// A member answers this from its own state
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/member.go#L92-L100),
	// so an etcd without a leader gives its size, too.
	list, err := c.MemberList(ctx, clientv3.WithSerializable())
	log.Info(ctx, start, "list the etcd's members", err, "etcd", set.Name)
	if err != nil {
		return metrics.EtcdSample{}, true
	}
	statuses := make([]*clientv3.StatusResponse, len(list.Members))
	errs := make([]error, len(list.Members))
	var wg sync.WaitGroup
	for i, member := range list.Members {
		// A member that was added and has not started yet has no client URL.
		if len(member.GetClientURLs()) == 0 {
			continue
		}
		wg.Go(func() {
			if statuses[i], errs[i] = c.Status(ctx, member.GetClientURLs()[0]); errs[i] != nil {
				errs[i] = fmt.Errorf("member %s at %s: %w", member.GetName(), member.GetClientURLs()[0], errs[i])
			}
		})
	}
	wg.Wait()
	log.Info(ctx, start, "read the members' Status", errors.Join(errs...), "etcd", set.Name)
	return tally(list.Members, statuses), true
}

func tally(members []*etcdserverpb.Member, answers []*clientv3.StatusResponse) metrics.EtcdSample {
	var sample metrics.EtcdSample
	voting := 0
	for _, member := range members {
		if !member.GetIsLearner() {
			voting++
		}
	}
	named := map[uint64]int{}
	for _, answer := range answers {
		if answer == nil {
			continue
		}
		if sample.DBSize == nil || answer.DbSize > *sample.DBSize {
			sample.DBSize = &answer.DbSize
		}
		sample.DBSizeInUse = max(sample.DBSizeInUse, answer.DbSizeInUse)
		if answer.Leader != 0 && !answer.IsLearner {
			named[answer.Leader]++
		}
	}
	for _, n := range named {
		sample.HasLeader = sample.HasLeader || n > voting/2
	}
	return sample
}

func (r *SampleReconciler) keep(key types.NamespacedName, uid types.UID, start time.Time, sample metrics.EtcdSample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.kept == nil {
		r.kept = map[types.NamespacedName]*kept{}
	}
	k := r.kept[key]
	if k == nil || k.uid != uid {
		k = &kept{uid: uid}
		r.kept[key] = k
	}
	k.previous, k.latest = k.latest, &timed{from: start.Add(sampleTimeout), sample: sample}
}

func (r *SampleReconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.kept, key)
}

func (r *SampleReconciler) Sample(key types.NamespacedName, uid types.UID) (metrics.EtcdSample, bool) {
	now := r.Clock.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	k := r.kept[key]
	if k == nil || k.uid != uid {
		return metrics.EtcdSample{}, false
	}
	for _, s := range []*timed{k.latest, k.previous} {
		if s != nil && !now.Before(s.from) {
			return s.sample, true
		}
	}
	return metrics.EtcdSample{}, false
}
