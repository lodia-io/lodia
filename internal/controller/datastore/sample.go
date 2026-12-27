// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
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

// SampleReconciler samples each etcd for Lodia's metrics, and tells the builder of a member that came back with other data.
// It writes nothing.
type SampleReconciler struct {
	Record     *consistency.Record
	Cache      client.Reader
	Druid      *etcddruid.Engine
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock
	Latches    *Latches

	mu    sync.Mutex
	kept  map[types.NamespacedName]*kept
	lives map[types.NamespacedName]*lives
	logs  faillog.Logs
}

// lives has each member's last answer, by its name.
// It outlives the samples: a pass that reads no answer says nothing of the members' data.
type lives struct {
	uid     types.UID
	answers map[string]answer
}

type answer struct {
	cluster, term uint64
	revision      int64
	// lower and upper are bounds of the revision less the raft index.
	lower, upper int64
	full         bool
}

// newLife finds a restore from snapshots or an empty start by what holds within one life of the data.
// The cluster ID stays, since each restart reads it from the log
// (etcd@v3.5.27 server/etcdserver/server.go#L413-L474, server/etcdserver/raft.go#L535-L549).
// The term of the last applied entry never falls (server/etcdserver/server.go#L2251-L2252).
// The revision never reads lower, since a member replays its log before it serves
// (server/embed/serve.go#L117-L122, server/etcdserver/server.go#L2139-L2159).
// An entry raises the revision by one at most (server/mvcc/kvstore_txn.go#L113-L120), so the revision less the raft index never rises.
func newLife(kept, got answer) bool {
	return got.cluster != kept.cluster || got.term < kept.term || got.revision < kept.revision || got.lower > kept.upper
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
			r.end(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return again()
	}
	if !cp.DeletionTimestamp.IsZero() {
		r.forget(req.NamespacedName)
		r.end(req.NamespacedName)
		return again()
	}
	r.pass(ctx, cp, start, log)
	// Each pass sends again, since a send that nobody takes ends with its pass.
	if _, told := r.Latches.newest(req.NamespacedName, cp.UID); told || r.Latches.Full(cp) != recordedFull(cp) {
		r.Latches.send(ctx, cp)
	}
	return again()
}

func (r *SampleReconciler) pass(ctx context.Context, cp *lodiav1alpha1.ControlPlane, start time.Time, log *faillog.Log) {
	key := client.ObjectKeyFromObject(cp)
	etcd, err := r.sampled(ctx, cp)
	log.Info(ctx, start, "read the Etcd", err)
	if etcd == nil {
		r.forget(key)
		return
	}
	sample, listed, answers, ok := r.sample(ctx, etcd, start, log)
	if !ok {
		r.forget(key)
		return
	}
	r.keep(key, cp.UID, start, sample)
	if listed != nil {
		r.tell(ctx, cp, start, listed, answers)
	}
	// After tell, which forgets what was told of another object of the name.
	if len(answers) > 0 {
		r.Latches.tellFull(cp, slices.ContainsFunc(slices.Collect(maps.Values(answers)), func(a answer) bool { return a.full }))
	}
}

func (r *SampleReconciler) sampled(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*etcddruid.Store, error) {
	if ptr.Deref(cp.Spec.Paused, false) {
		return nil, nil
	}
	etcd, err := r.Druid.Get(ctx, r.Cache, cp)
	if err != nil || etcd == nil {
		return nil, err
	}
	// An etcd that never had a ready member is still on its way, and has no leader to page about.
	if !etcd.ControlledBy(cp) || !etcd.Formed() {
		return nil, nil
	}
	return etcd, nil
}

// sample is false without a client in time, since a slow read of its certificate says nothing about the etcd.
// It also returns the names of the members, nil when the list failed, and the answers by name.
func (r *SampleReconciler) sample(ctx context.Context, etcd *etcddruid.Store, start time.Time, log *faillog.Log) (metrics.EtcdSample, []string, map[string]answer, bool) {
	c, err := r.EtcdClient(ctx, etcd)
	if err == nil {
		defer func() { _ = c.Close() }()
		if deadline, _ := ctx.Deadline(); time.Until(deadline) < etcdCallsTime {
			err = errors.New("less than " + etcdCallsTime.String() + " was left for its calls")
		}
	}
	log.Info(ctx, start, "connect to the etcd", err, "etcd", etcd.Name())
	if err != nil {
		return metrics.EtcdSample{}, nil, nil, false
	}
	// A member answers this from its own state
	// (etcd@v3.5.27 server/etcdserver/api/v3rpc/member.go#L90-L98),
	// so an etcd without a leader gives its size and alarms, too.
	// Its members leave the client Service after a while (etcddruid.Store.Endpoint).
	list, err := c.MemberList(ctx, clientv3.WithSerializable())
	log.Info(ctx, start, "list the etcd's members", err, "etcd", etcd.Name())
	if err != nil {
		return metrics.EtcdSample{}, nil, nil, true
	}
	listed := make([]string, len(list.Members))
	statuses := make([]*clientv3.StatusResponse, len(list.Members))
	read := make([]answer, len(list.Members))
	errs := make([]error, len(list.Members))
	var wg sync.WaitGroup
	for i, member := range list.Members {
		listed[i] = member.GetName()
		// A member that was added and has not started yet has no client URL.
		if len(member.GetClientURLs()) == 0 {
			continue
		}
		wg.Go(func() {
			if statuses[i], read[i], errs[i] = status(ctx, c, member.GetClientURLs()[0]); errs[i] != nil {
				errs[i] = fmt.Errorf("member %s at %s: %w", member.GetName(), member.GetClientURLs()[0], errs[i])
			}
		})
	}
	wg.Wait()
	log.Info(ctx, start, "read the members' Status", errors.Join(errs...), "etcd", etcd.Name())
	answers := map[string]answer{}
	for i, s := range statuses {
		if s != nil {
			answers[listed[i]] = read[i]
		}
	}
	return tally(list.Members, statuses), listed, answers, true
}

// status calls Status twice on one connection, where Client.Status would dial one for each call
// (etcd@v3.7.5 client/v3/maintenance.go#L114-L132, #L204-L215).
// The client's own wrappers keep its call options and retries.
func status(ctx context.Context, c *clientv3.Client, url string) (*clientv3.StatusResponse, answer, error) {
	conn, err := c.Dial(url)
	if err != nil {
		return nil, answer{}, err
	}
	defer func() { _ = conn.Close() }()
	m := clientv3.NewMaintenanceFromMaintenanceClient(clientv3.RetryMaintenanceClient(c, conn), c)
	a, err := m.Status(ctx, url)
	if err != nil {
		return nil, answer{}, err
	}
	b, err := m.Status(ctx, url)
	if err != nil {
		return nil, answer{}, err
	}
	// A Status reads the revision first, and the indexes after it
	// (etcd@v3.5.27 server/etcdserver/api/v3rpc/maintenance.go#L225-L238, header.go#L39-L49).
	// The lower bound takes the committed index, since the applied one can still lack the entry that raised the revision.
	// The upper bound takes an index from before that revision, the applied one of the first call.
	revision := b.Header.GetRevision()
	return b, answer{
		cluster: b.Header.GetClusterId(), term: b.RaftTerm, revision: revision,
		lower: revision - int64(b.RaftIndex), upper: revision - int64(a.RaftAppliedIndex), full: full(b),
	}, nil
}

// full says that a member has armed the alarm of its quota, with which every member refuses writes.
// Each lists the alarms of all among its errors, as memberID:<ID> alarm:<type>
// (etcd@v3.5.27 server/etcdserver/api/v3rpc/maintenance.go#L239-L244).
// AlarmList would go through raft (etcd@v3.5.27 server/etcdserver/v3_server.go#L491-L497).
func full(status *clientv3.StatusResponse) bool {
	return slices.ContainsFunc(status.Errors, func(e string) bool { return strings.Contains(e, "alarm:"+etcdserverpb.AlarmType_NOSPACE.String()) })
}

// tell latches the first member, by name, whose data began a new life.
func (r *SampleReconciler) tell(ctx context.Context, cp *lodiav1alpha1.ControlPlane, start time.Time, listed []string, answers map[string]answer) {
	key := client.ObjectKeyFromObject(cp)
	kept := r.answers(key, cp.UID)
	maps.DeleteFunc(kept, func(name string, _ answer) bool { return !slices.Contains(listed, name) })
	var fired []string
	got := map[string]answer{}
	for name, a := range answers {
		previous, ok := kept[name]
		switch {
		case ok:
			if newLife(previous, a) {
				fired = append(fired, name)
			}
		// Without an answer from before, a restore is known by its cluster ID alone.
		// It is a new one unless the newest life on record is a restore, too: then this is its member or its learner.
		case etcddruid.RestoredFromSnapshots(a.cluster) && r.newest(ctx, cp) != lodiav1alpha1.MemberRestoreFromSnapshots:
			fired = append(fired, name)
		}
		got[name] = a
	}
	if len(fired) == 0 {
		maps.Copy(kept, got)
		r.store(key, cp.UID, kept)
		return
	}
	// No answer from before stays: every member of an etcd that began a new life joins it from the one that did.
	r.store(key, cp.UID, got)
	member := slices.Min(fired)
	from := lodiav1alpha1.MemberRestoreFromEmpty
	if etcddruid.RestoredFromSnapshots(answers[member].cluster) {
		from = lodiav1alpha1.MemberRestoreFromSnapshots
	}
	logf.FromContext(ctx).Info("a member of etcd lost its data", "etcd", contract.EtcdName(cp.Name), "member", member, "from", from)
	r.Latches.tell(key, cp.UID, lodiav1alpha1.MemberRestoreStatus{Member: member, DetectionTime: metav1.NewTime(start).Rfc3339Copy(), From: from})
}

// newest looks at the latch first and at the cached ControlPlane after it: a latch that is gone went because that cache shows its record.
func (r *SampleReconciler) newest(ctx context.Context, cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.MemberRestoreFrom {
	key := client.ObjectKeyFromObject(cp)
	if from, told := r.Latches.newest(key, cp.UID); told {
		return from
	}
	current := &lodiav1alpha1.ControlPlane{}
	if err := r.Cache.Get(ctx, key, current); err != nil || current.UID != cp.UID {
		current = cp
	}
	if record := current.Status.MemberRestore; record != (lodiav1alpha1.MemberRestoreStatus{}) {
		return record.From
	}
	// The first life of a restored ControlPlane's etcd is a restore.
	if cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) {
		return lodiav1alpha1.MemberRestoreFromSnapshots
	}
	return ""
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
	var fields []string
	for _, answer := range answers {
		if answer == nil {
			continue
		}
		if sample.DBSize == nil || answer.DbSize > *sample.DBSize {
			sample.DBSize = &answer.DbSize
		}
		if answer.Leader != 0 && !answer.IsLearner {
			named[answer.Leader]++
		}
		// Each member lists every alarm of the etcd among its errors, as memberID:<ID> alarm:<type>
		// (etcd@v3.5.27 server/etcdserver/api/v3rpc/maintenance.go#L239-L244).
		// AlarmList would go through raft (etcd@v3.5.27 server/etcdserver/v3_server.go#L491-L497).
		for _, e := range answer.Errors {
			fields = append(fields, strings.Fields(e)...)
		}
	}
	for _, n := range named {
		sample.HasLeader = sample.HasLeader || n > voting/2
	}
	for _, alarm := range []string{lodiav1alpha1.MetricAlarmCorrupt, lodiav1alpha1.MetricAlarmNoSpace} {
		if slices.Contains(fields, "alarm:"+alarm) {
			sample.Alarms = append(sample.Alarms, alarm)
		}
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

func (r *SampleReconciler) answers(key types.NamespacedName, uid types.UID) map[string]answer {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.lives[key]
	if l == nil || l.uid != uid {
		if l != nil {
			r.Latches.forget(key)
		}
		return map[string]answer{}
	}
	return maps.Clone(l.answers)
}

func (r *SampleReconciler) store(key types.NamespacedName, uid types.UID, answers map[string]answer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lives == nil {
		r.lives = map[types.NamespacedName]*lives{}
	}
	r.lives[key] = &lives{uid: uid, answers: answers}
}

func (r *SampleReconciler) end(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.lives, key)
	r.logs.Forget(key)
	r.Latches.forget(key)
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
