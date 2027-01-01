// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/testetcd"
)

const spaceQuota = 32 << 20

func fillUp(t *testing.T, c *clientv3.Client, prefix string) {
	t.Helper()
	value := strings.Repeat("v", 64<<10)
	for i := range 1000 {
		_, err := c.Put(t.Context(), fmt.Sprintf("%s%d", prefix, i), value)
		if errors.Is(err, rpctypes.ErrNoSpace) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("the quota took a thousand writes")
}

func TestAFullEtcdIsNamedAndTheSpecStillRollsOut(t *testing.T) {
	t.Parallel()
	cp := ran(t)
	r := operatorAt(k8s, revision)
	reported := func(status metav1.ConditionStatus, reason, message string) {
		t.Helper()
		mustPass(t, r, cp.Namespace, cp.Name)
		conditions := getControlPlane(t, cp.Namespace, cp.Name).Status.Conditions
		c := meta.FindStatusCondition(conditions, lodiav1alpha1.ConditionDatastoreReady)
		if c.Status != status || c.Reason != reason || !strings.Contains(c.Message, message) {
			t.Fatalf("DatastoreReady is %+v, want %s %s with %q", c, status, reason, message)
		}
		if ready := meta.FindStatusCondition(conditions, lodiav1alpha1.ConditionReady); status != metav1.ConditionTrue && (ready.Status == metav1.ConditionTrue || !strings.Contains(ready.Message, message)) {
			t.Fatalf("Ready is %+v, want it False with %q", ready, message)
		}
	}
	const named = "Etcd dev-etcd is at its quota of 4Gi and takes only reads and deletes: Lodia frees what is no longer in use; " +
		"if this stays, make room or raise the quota: https://docs.lodia.io/runbooks/etcd-full/"
	datastore.TellFull(r.Datastore.Latches, cp, true)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)

	generation := func() int64 {
		d := &appsv1.Deployment{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + lodiav1alpha1.APIServerComponent}, d); err != nil {
			t.Fatal(err)
		}
		return d.Generation
	}
	before, live := generation(), getControlPlane(t, cp.Namespace, cp.Name)
	live.Spec.APIServer = &lodiav1alpha1.APIServer{Resources: &lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("7Gi")}}}
	if err := k8s.Update(t.Context(), live); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		mustPass(t, r, cp.Namespace, cp.Name)
	}
	if generation() == before {
		t.Error("an edit of the API server did not reach its Deployment while the etcd was full")
	}

	buildertest.SetQuorum(t, k8s, cp, false)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "0 of 1 members ready")
	buildertest.SetQuorum(t, k8s, cp, true)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)

	r = operatorAt(k8s, revision)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)
	datastore.TellFull(r.Datastore.Latches, cp, false)
	reported(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
}

func TestARestoredEtcdThatIsFullIsNamedAndTheRestoreGoesOnOnceItIsFreed(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{quota: 1 << 20, preload: func(t *testing.T, e *restoredEtcd) {
		e.put(t, cleanedKeys...)
		fillUp(t, e.Client, "/filler/")
	}})
	r.copied(t)
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoring, "waiting for the etcd of b to answer: "+rpctypes.ErrNoSpace.Error())
	tellManager := func(full bool) {
		t.Helper()
		cp := r.controlPlane(t)
		datastore.TellFull(managerLatches, cp, full)
		datastore.Send(t.Context(), managerLatches, cp)
	}
	tellManager(true)
	const named = "Etcd b-etcd is at its quota of 2Gi"
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)
	buildertest.SetQuorum(t, k8s, r.controlPlane(t), false)
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoring, "0 of 1 members ready")
	buildertest.SetQuorum(t, k8s, r.controlPlane(t), true)
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)
	deleted, err := r.etcd.Delete(t.Context(), "/filler/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	_, compacted := r.etcd.Compact(t.Context(), deleted.Header.GetRevision(), clientv3.WithCompactPhysical())
	_, defragmented := r.etcd.Defragment(t.Context(), r.etcd.Endpoints()[0])
	_, disarmed := r.etcd.AlarmDisarm(t.Context(), &clientv3.AlarmMember{})
	if err := errors.Join(compacted, defragmented, disarmed); err != nil {
		t.Fatal(err)
	}
	tellManager(false)
	r.cleanedUp(t)
}

func TestARestoreThatFailedSaysSoOverAFullEtcd(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{before: func(r *restore) {
		if _, err := r.etcd.Delete(t.Context(), contract.BackupSealKey(r.backup.UID)); err != nil {
			t.Fatal(err)
		}
	}})
	r.copied(t)
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoreFailed, "the restored etcd lacks")
	o := operatorAt(k8s, revision)
	datastore.TellFull(o.Datastore.Latches, r.controlPlane(t), true)
	if _, err := decide(t, o, r.ns, restoredCP); err != nil {
		t.Fatal(err)
	}
	if c := meta.FindStatusCondition(r.controlPlane(t).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Reason != lodiav1alpha1.ReasonRestoreFailed {
		t.Errorf("over a full etcd DatastoreReady of a restore that failed is %+v, want %s", c, lodiav1alpha1.ReasonRestoreFailed)
	}
}

func TestTheSamplerTellsOfAFullEtcdUntilAnAnswerSaysOtherwise(t *testing.T) {
	t.Parallel()
	member := testetcd.Start(t, testetcd.Config{QuotaBackendBytes: 1 << 20})
	c := etcdClient(t, member.ClientURL)
	fillUp(t, c, "/full/")
	cp, etcd := sampledControlPlane("told", "uid-told")
	r, _ := sampler(cp, etcd)
	cutOff := &etcdserverpb.Member{Name: "cut-off", ClientURLs: []string{(&fakeMember{alarmed: true}).serve(t)}}
	pass := func(endpoint, recorded string, full, sends bool, listed ...*etcdserverpb.Member) {
		t.Helper()
		cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionDatastoreReady, Reason: recorded}}
		r.Cache, r.EtcdClient = fakeCache(cp, etcd), dialURL(endpoint)
		if len(listed) > 0 {
			r.EtcdClient = dialListed(endpoint, listed...)
		}
		sent, over := make(chan bool), make(chan struct{})
		go func() {
			select {
			case <-datastore.Told(r.Latches):
				sent <- true
			case <-over:
				sent <- false
			}
		}()
		samplePass(t, r, client.ObjectKeyFromObject(cp))
		close(over)
		if got, woke := r.Latches.Full(cp), <-sent; got != full || woke != sends {
			t.Errorf("under the condition %s a pass at %s told full: %t, and the builder: %t, want %t and %t", recorded, endpoint, got, woke, full, sends)
		}
	}
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, true, true)
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, true, true)
	pass(member.ClientURL, lodiav1alpha1.ReasonSpaceExceeded, true, false)
	pass(member.ClientURL, lodiav1alpha1.ReasonSpaceExceeded, true, false, cutOff)
	if _, err := c.AlarmDisarm(t.Context(), &clientv3.AlarmMember{}); err != nil {
		t.Fatal(err)
	}
	pass(member.ClientURL, lodiav1alpha1.ReasonSpaceExceeded, false, true)
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, false, false)
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, false, false, cutOff)
}

type fullEtcd struct {
	client *clientv3.Client
	cache  client.WithWatch
	r      *datastore.SpaceReconciler
	clock  *clocktesting.FakeClock
	key    types.NamespacedName
}

func fullAt(t *testing.T, endpoint, name string) *fullEtcd {
	t.Helper()
	cp, etcd := sampledControlPlane(name, uuid.NewUUID())
	etcd.Spec.Etcd.Quota = resource.NewQuantity(spaceQuota, resource.BinarySI)
	etcd.Spec.Backup.Store = &druidv1alpha1.StoreSpec{Provider: new(druidv1alpha1.StorageProvider("S3")), Container: new("lodia-backups"), Prefix: "prod/full", SecretRef: &corev1.SecretReference{Name: name + "-etcd-backup"}}
	etcd.Status.Conditions = []druidv1alpha1.Condition{druidtest.Ready(true, sampledAt, sampledAt)}
	cache := fake.NewClientBuilder().WithScheme(k8s.Scheme()).WithObjects(cp, etcd).WithStatusSubresource(&druidv1alpha1.EtcdOpsTask{}).Build()
	f := &fullEtcd{client: etcdClient(t, endpoint), cache: cache, clock: clocktesting.NewFakeClock(sampledAt), key: client.ObjectKeyFromObject(cp)}
	f.starts(dialURL(endpoint))
	f.reports(t, lodiav1alpha1.ReasonSpaceExceeded)
	return f
}

func (f *fullEtcd) starts(dial func(context.Context, *etcddruid.Store) (*clientv3.Client, error)) {
	management := interceptor.NewClient(f.cache, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			return errors.Join(within(ctx, 0, time.Minute), c.Create(ctx, obj, opts...))
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			return errors.Join(within(ctx, 0, time.Minute), c.Delete(ctx, obj, opts...))
		},
	})
	live := interceptor.NewClient(f.cache, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return errors.Join(within(ctx, 0, time.Minute), c.List(ctx, list, opts...))
		},
	})
	f.r = &datastore.SpaceReconciler{Client: management, Reader: live, Druid: newDruid(), EtcdClient: dial, Clock: f.clock}
}

func (f *fullEtcd) edit(t *testing.T, change func(*lodiav1alpha1.ControlPlane)) {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := f.cache.Get(t.Context(), f.key, cp); err != nil {
		t.Fatal(err)
	}
	change(cp)
	if err := f.cache.Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
}

func (f *fullEtcd) reports(t *testing.T, reason string) {
	t.Helper()
	f.edit(t, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: reason, LastTransitionTime: metav1.NewTime(sampledAt)}}
	})
}

func (f *fullEtcd) pass(t *testing.T) ctrl.Result {
	t.Helper()
	result, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: f.key})
	if err != nil {
		t.Fatalf("the pass returned %v", err)
	}
	return result
}

func (f *fullEtcd) alarmed(t *testing.T) bool {
	t.Helper()
	list, err := f.client.AlarmList(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return len(list.Alarms) > 0
}

func (f *fullEtcd) deleteAll(t *testing.T) {
	t.Helper()
	if _, err := f.client.Delete(t.Context(), "/registry/", clientv3.WithPrefix()); err != nil {
		t.Fatal(err)
	}
}

func (f *fullEtcd) freed(t *testing.T, when string, members ...*testetcd.Member) {
	t.Helper()
	var why error
	for range 20 {
		if result := f.pass(t); result.RequeueAfter == 0 {
			t.Fatalf("%s a pass does not come back while the condition stands", when)
		}
		_, why = f.client.Put(t.Context(), "/after", "x")
		for _, m := range members {
			if size := dbSize(t, f.client, m.ClientURL); size >= spaceQuota/4 {
				why = errors.Join(why, fmt.Errorf("the file of %s has %d bytes", m.Name, size))
			}
		}
		if why == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s twenty passes did not free the etcd: %v", when, why)
}

func filledCluster(t *testing.T, name string) (*testetcd.Cluster, *fullEtcd) {
	t.Helper()
	cluster := testetcd.StartCluster(t, 3, func(_ int, cfg *testetcd.Config) { cfg.QuotaBackendBytes = spaceQuota })
	f := fullAt(t, cluster.Members[0].ClientURL, name)
	fillUp(t, f.client, "/registry/events/")
	return cluster, f
}

func TestAnEtcdFullOfLiveObjectsKeepsItsAlarmAndIsLookedAtAgainWithoutASnapshot(t *testing.T) {
	t.Parallel()
	cluster, f := filledCluster(t, "live")
	for _, member := range cluster.Members {
		if _, err := f.client.Defragment(t.Context(), member.ClientURL); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.client.AlarmDisarm(t.Context(), &clientv3.AlarmMember{}); err != nil {
		t.Fatal(err)
	}
	fillUp(t, f.client, "/registry/pods/")
	for range 3 {
		if result := f.pass(t); result.RequeueAfter == 0 {
			t.Fatal("a pass over live objects does not come back")
		}
	}
	if got := f.tasks(t); !f.alarmed(t) || len(got) != 0 {
		t.Errorf("after the passes the alarm stands: %t, and the EtcdOpsTasks are %v, want the alarm and none under it", f.alarmed(t), got)
	}
}

func TestAFullEtcdIsFreedWithoutAMemberThatIsDownAndAgainOnceItIsBack(t *testing.T) {
	t.Parallel()
	cluster, f := filledCluster(t, "short")
	f.deleteAll(t)
	down := cluster.Members[2]
	down.Stop()
	f.freed(t, "without "+down.Name, cluster.Members[:2]...)
	for i := range 4 {
		if _, err := f.client.Put(t.Context(), fmt.Sprintf("/registry/pods/%d", i), strings.Repeat("v", 256<<10)); err != nil {
			t.Fatal(err)
		}
	}
	f.deleteAll(t)
	down.Restart(testetcd.Config{QuotaBackendBytes: spaceQuota})
	alarm(t, etcdClient(t, down.ClientURL))
	var small int64
	testenv.Eventually(t, func() error {
		if small = dbSize(t, f.client, cluster.Members[0].ClientURL); small < 4*256<<10 {
			return fmt.Errorf("the file has %d bytes, fewer than were written", small)
		}
		return nil
	})
	f.freed(t, "with "+down.Name, down)
	if size := dbSize(t, f.client, cluster.Members[0].ClientURL); size < small {
		t.Errorf("a member far from its quota went from %d to %d bytes, want no second defragmentation", small, size)
	}
}

type listed struct {
	clientv3.Cluster
	members []*etcdserverpb.Member
}

func (l listed) MemberList(ctx context.Context, _ ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	return &clientv3.MemberListResponse{Members: l.members}, within(ctx, 0, 10*time.Second)
}

func within(ctx context.Context, least, most time.Duration) error {
	deadline, limited := ctx.Deadline()
	if left := time.Until(deadline); !limited || left < least || left > most {
		return fmt.Errorf("the caller waits until %s, want a limit between %s and %s", deadline, least, most)
	}
	return nil
}

func lasting(ctx context.Context) error { return within(ctx, 9*time.Minute, 10*time.Minute) }

func dialListed(endpoint string, members ...*etcdserverpb.Member) func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
	return func(ctx context.Context, store *etcddruid.Store) (*clientv3.Client, error) {
		c, err := dialURL(endpoint)(ctx, store)
		if err == nil {
			c.Cluster = listed{members: members}
		}
		return c, err
	}
}

type fakeMember struct {
	etcdserverpb.UnimplementedMaintenanceServer
	etcdserverpb.UnimplementedKVServer
	leader                      uint64
	revision, writes, compactTo int64
	size, used, objects         int64
	status                      error
	applies, snapshot           func(context.Context) error
	compact, defragment         func(context.Context) error
	server                      *grpc.Server
	listener                    *breakable

	mu                                  sync.Mutex
	compactions, defrags, reads, listed int
	alarmed, defragmented               bool
}

func (m *fakeMember) serve(t *testing.T) string {
	t.Helper()
	m.server = grpc.NewServer()
	etcdserverpb.RegisterMaintenanceServer(m.server, m)
	etcdserverpb.RegisterKVServer(m.server, m)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m.listener = &breakable{Listener: listener}
	go func() { _ = m.server.Serve(m.listener) }()
	t.Cleanup(m.server.Stop)
	return "http://" + listener.Addr().String()
}

type breakable struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (l *breakable) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conns = append(l.conns, conn)
	return conn, err
}

func (m *fakeMember) breakConnections() error {
	m.listener.mu.Lock()
	defer m.listener.mu.Unlock()
	for _, conn := range m.listener.conns {
		_ = conn.Close()
	}
	m.listener.conns = nil
	return nil
}

func (m *fakeMember) Status(ctx context.Context, _ *etcdserverpb.StatusRequest) (*etcdserverpb.StatusResponse, error) {
	if err := within(ctx, 0, 10*time.Second); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.revision += m.writes
	status := &etcdserverpb.StatusResponse{Header: &etcdserverpb.ResponseHeader{Revision: m.revision}, Leader: m.leader, DbSize: m.size, DbSizeInUse: m.used}
	if m.alarmed {
		status.Errors = []string{(&etcdserverpb.AlarmMember{MemberID: 1, Alarm: etcdserverpb.AlarmType_NOSPACE}).String()}
	}
	return status, m.status
}

func (m *fakeMember) Compact(ctx context.Context, request *etcdserverpb.CompactionRequest) (*etcdserverpb.CompactionResponse, error) {
	if err := m.works(ctx, m.compact); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.compactions++
	m.compactTo = request.GetRevision()
	return &etcdserverpb.CompactionResponse{}, nil
}

func (m *fakeMember) Defragment(ctx context.Context, _ *etcdserverpb.DefragmentRequest) (*etcdserverpb.DefragmentResponse, error) {
	if err := m.works(ctx, m.defragment); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.defragmented = true
	return &etcdserverpb.DefragmentResponse{}, nil
}

func (m *fakeMember) Snapshot(_ *etcdserverpb.SnapshotRequest, stream etcdserverpb.Maintenance_SnapshotServer) error {
	if err := m.works(stream.Context(), m.snapshot); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	m.revision += 5
	return stream.Send(&etcdserverpb.SnapshotResponse{Blob: []byte("a page")})
}

func (m *fakeMember) Range(ctx context.Context, request *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	if !request.GetCountOnly() || !request.GetSerializable() {
		return nil, errors.New("the member is asked for more than the count of its own objects")
	}
	return &etcdserverpb.RangeResponse{Count: m.objects}, within(ctx, 0, 10*time.Second)
}

func (m *fakeMember) works(ctx context.Context, step func(context.Context) error) error {
	if err := lasting(ctx); err != nil || step == nil {
		return err
	}
	return step(ctx)
}

func (m *fakeMember) Alarm(ctx context.Context, request *etcdserverpb.AlarmRequest) (*etcdserverpb.AlarmResponse, error) {
	most := 10 * time.Minute
	if request.GetAction() == etcdserverpb.AlarmRequest_DEACTIVATE {
		most = 10 * time.Second
	}
	if err := within(ctx, 0, most); err != nil {
		return nil, err
	}
	if m.applies != nil {
		if err := m.applies(ctx); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if request.GetAction() == etcdserverpb.AlarmRequest_DEACTIVATE {
		m.alarmed = false
	} else {
		m.listed++
	}
	if !m.alarmed {
		return &etcdserverpb.AlarmResponse{}, nil
	}
	return &etcdserverpb.AlarmResponse{Alarms: []*etcdserverpb.AlarmMember{{MemberID: 1, Alarm: etcdserverpb.AlarmType_NOSPACE}}}, nil
}

func (m *fakeMember) compacted() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.compactions
}

func (m *fakeMember) did() (defragmented, disarmed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.defragmented, !m.alarmed
}

func (m *fakeMember) locked(change func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	change()
}

func voter(url string) *etcdserverpb.Member {
	return &etcdserverpb.Member{ClientURLs: []string{url}}
}

func fakes(t *testing.T, name string, members ...*fakeMember) *fullEtcd {
	t.Helper()
	var voters []*etcdserverpb.Member
	for _, m := range members {
		voters = append(voters, voter(m.serve(t)))
	}
	endpoint := voters[0].GetClientURLs()[0]
	f := fullAt(t, endpoint, name)
	f.r.EtcdClient = dialListed(endpoint, voters...)
	return f
}

func TestNeitherALearnerThatIsDownNorAMemberThatLagsHoldsTheRecoveryBack(t *testing.T) {
	t.Parallel()
	for name, member := range map[string]*etcdserverpb.Member{
		"learner": {IsLearner: true, ClientURLs: []string{unreachable.String()}},
		"lagging": voter((&fakeMember{leader: 1, revision: 1}).serve(t)),
	} {
		t.Run(name, func(t *testing.T) {
			etcd := testetcd.Start(t, testetcd.Config{QuotaBackendBytes: spaceQuota})
			f := fullAt(t, etcd.ClientURL, "beside-"+name)
			f.r.EtcdClient = dialListed(etcd.ClientURL, voter(etcd.ClientURL), member)
			fillUp(t, f.client, "/registry/events/")
			f.deleteAll(t)
			f.freed(t, "beside a member "+name)
		})
	}
}

func TestAQuorumIsFreedWithoutAMemberThatIsCutOffAndSavedAfterIt(t *testing.T) {
	t.Parallel()
	refuses := func(context.Context) error { return rpctypes.ErrGRPCTimeout }
	for name, cutOff := range map[string]*fakeMember{
		"names-no-leader": {alarmed: true},
		"applies-nothing": {leader: 1, applies: refuses, compact: refuses},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cluster := testetcd.StartCluster(t, 2, func(_ int, cfg *testetcd.Config) { cfg.QuotaBackendBytes = spaceQuota })
			f := fullAt(t, cluster.Members[0].ClientURL, name)
			fillUp(t, f.client, "/registry/events/")
			f.deleteAll(t)
			away := cutOff.serve(t)
			f.r.EtcdClient = dialListed(away, voter(away), voter(cluster.Members[0].ClientURL), voter(cluster.Members[1].ClientURL))
			f.freed(t, "beside a member that "+name, cluster.Members...)
			f.pass(t)
			if got := f.tasks(t); len(got) != 1 {
				t.Errorf("once the quorum takes writes the EtcdOpsTasks are %v, want one", got)
			}
		})
	}
}

func TestAMemberThatIsCutOffWhenItIsToCompactIsNotWaitedFor(t *testing.T) {
	t.Parallel()
	cluster, f := filledCluster(t, "cut-off")
	first := cluster.Members[0].ClientURL
	alone := sync.OnceFunc(func() {
		for _, m := range cluster.Members[1:] {
			m.Stop()
		}
		testenv.Eventually(t, func() error {
			status, err := f.client.Status(t.Context(), first)
			if err == nil && status.Leader != 0 {
				err = fmt.Errorf("the member that is left still follows %x", status.Leader)
			}
			return err
		})
	})
	dial := func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{Endpoints: []string{first}, DialTimeout: 5 * time.Second, DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(
			func(ctx context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if strings.HasSuffix(method, "/Compact") {
					alone()
				}
				return invoke(ctx, method, request, reply, conn, opts...)
			},
		)}})
	}
	f.starts(dial)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if result, err := f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key}); err != nil || result.RequeueAfter == 0 || ctx.Err() != nil {
		t.Errorf("a pass that has a member without a leader compact returned %+v, %v, and was cut off: %v, want it to end by itself and come back", result, err, ctx.Err())
	}
}

func TestAPassWithoutAQuorumThatGoesOnEndsThere(t *testing.T) {
	t.Parallel()
	refuses := func(context.Context) error { return rpctypes.ErrGRPCTimeout }
	full := func(m *fakeMember) *fakeMember {
		m.leader, m.size, m.alarmed = 1, spaceQuota, true
		return m
	}
	for name, others := range map[string][]*fakeMember{
		"answers":  {full(&fakeMember{status: rpctypes.ErrGRPCCorrupt})},
		"compacts": {full(&fakeMember{compact: refuses})},
		"is-left":  {full(&fakeMember{status: rpctypes.ErrGRPCCorrupt}), full(&fakeMember{compact: refuses})},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			last := full(&fakeMember{})
			f := fakes(t, "one-"+name, append(others, last)...)
			if result := f.pass(t); result.RequeueAfter == 0 {
				t.Error("a pass that waits for a quorum does not come back")
			}
			for _, m := range others {
				if m.status != nil && m.compacted() != 0 {
					t.Error("a member that gave no status was asked to compact")
				}
			}
			if defragmented, disarmed := last.did(); defragmented || disarmed || len(f.tasks(t)) != 0 {
				t.Errorf("the only member that %s was defragmented: %t, the alarm lifted: %t, and the EtcdOpsTasks are %v, want none of them", name, defragmented, disarmed, f.tasks(t))
			}
		})
	}
}

func atQuota(change func(*fakeMember)) []*fakeMember {
	members := make([]*fakeMember, 3)
	for i := range members {
		members[i] = &fakeMember{leader: 1, revision: 100, size: spaceQuota, alarmed: true}
		change(members[i])
	}
	return members
}

func TestACompactionOfMinutesIsAskedForOnceWhileTheRevisionMoves(t *testing.T) {
	t.Parallel()
	members := atQuota(func(m *fakeMember) { m.writes = 7 })
	f := fakes(t, "long-compaction", members...)
	f.pass(t)
	for i, m := range members {
		if defragmented, disarmed := m.did(); m.compacted() != 1 || !defragmented || disarmed != (i == 0) {
			t.Errorf("a pass asked member %d for %d compactions, defragmented it: %t, and lifted its alarm: %t, want one, and true, and that at the first alone",
				i, m.compacted(), defragmented, disarmed)
		}
	}
}

func TestAMemberIsDefragmentedOnceTheOneBeforeItIsDone(t *testing.T) {
	t.Parallel()
	var busy atomic.Int32
	members := atQuota(func(m *fakeMember) {
		m.defragment = func(context.Context) error {
			defer busy.Add(-1)
			if busy.Add(1) > 1 {
				return errors.New("another member is being defragmented")
			}
			time.Sleep(200 * time.Millisecond)
			return nil
		}
	})
	fakes(t, "one-by-one", members...).pass(t)
	for i, m := range members {
		if defragmented, _ := m.did(); !defragmented {
			t.Errorf("member %d was not defragmented while no other was", i)
		}
	}
}

func TestAMemberThatCannotBeDefragmentedKeepsTheAlarmAndIsNotWaitedFor(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct {
		breaks func(first, last *fakeMember)
		freed  bool
	}{
		"fails": {breaks: func(_, last *fakeMember) {
			last.defragment = func(context.Context) error { return errors.New("no space left on device") }
		}},
		"is-gone": {freed: true, breaks: func(first, last *fakeMember) {
			first.defragment = func(context.Context) error { last.server.Stop(); return nil }
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			members := atQuota(func(*fakeMember) {})
			row.breaks(members[0], members[2])
			f := fakes(t, "last-"+name, members...)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer time.AfterFunc(10*time.Second, cancel).Stop()
			if result, err := f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key}); err != nil || result.RequeueAfter == 0 || ctx.Err() != nil {
				t.Errorf("a pass whose last member %s returned %+v, %v, and was cut off: %v, want it to end by itself and come back", name, result, err, ctx.Err())
			}
			if defragmented, disarmed := members[0].did(); !defragmented || disarmed {
				t.Errorf("the first member was defragmented: %t, and the alarm lifted: %t, want the first alone while the last member %s", defragmented, disarmed, name)
			}
			f.pass(t)
			if _, disarmed := members[0].did(); disarmed != row.freed {
				t.Errorf("at the look after the one whose last member %s the alarm was lifted: %t, want %t", name, disarmed, row.freed)
			}
		})
	}
}

func TestAStopOfTheOperatorEndsAPassInTheMiddleOfAStep(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"compact", "defragment"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithCancel(t.Context())
			working := func(ctx context.Context) error {
				stop()
				<-ctx.Done()
				return ctx.Err()
			}
			m := &fakeMember{leader: 1, size: spaceQuota, alarmed: true}
			if step == "compact" {
				m.compact = working
			} else {
				m.defragment = working
			}
			f := fakes(t, "stopped-to-"+step, m)
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				_, _ = f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key})
			}()
			select {
			case <-ended:
			case <-time.After(10 * time.Second):
				t.Errorf("ten seconds after the operator was told to stop its pass still waits for a member to %s", step)
			}
		})
	}
}

func TestAMemberIsDefragmentedForTheSizeOfItsFileOrForWhatIsFreeInIt(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		size, used             int64
		defragmented, disarmed bool
	}{
		{89, 88, false, true},
		{91, 89, true, true},
		{100, 91, false, false},
		{50, 41, false, true},
		{50, 39, true, true},
	} {
		t.Run(fmt.Sprintf("%d-%d", row.size, row.used), func(t *testing.T) {
			t.Parallel()
			m := &fakeMember{leader: 1, size: spaceQuota / 100 * row.size, used: spaceQuota / 100 * row.used, alarmed: true}
			fakes(t, fmt.Sprintf("sized-%d-%d", row.size, row.used), m).pass(t)
			if defragmented, disarmed := m.did(); defragmented != row.defragmented || disarmed != row.disarmed {
				t.Errorf("a member whose file has %d%% of the quota with %d%% in use was defragmented: %t, and the alarm lifted: %t, want %t and %t",
					row.size, row.used, defragmented, disarmed, row.defragmented, row.disarmed)
			}
		})
	}
}

func TestTheFilesAreReadIntoMemoryOnceAndAgainWhereACompactionWasHeldUp(t *testing.T) {
	t.Parallel()
	held := false
	var refused atomic.Bool
	members := atQuota(func(m *fakeMember) {
		m.used = spaceQuota
		m.applies = func(context.Context) error {
			if refused.Load() {
				return rpctypes.ErrGRPCTimeout
			}
			return nil
		}
		m.compact = func(context.Context) error {
			m.locked(func() {
				if m.reads == 0 {
					t.Error("a member compacts a file that it has not read into memory")
				}
			})
			return nil
		}
	})
	last := members[2]
	for _, m := range members {
		m.snapshot = func(context.Context) error {
			members[0].locked(func() {
				if m.reads >= members[0].listed/15000 {
					t.Error("a member reads its file into memory before the old requests have left it")
				}
			})
			if m != last {
				time.Sleep(time.Second)
			}
			return nil
		}
	}
	last.status = rpctypes.ErrGRPCCorrupt
	reads := last.compact
	last.compact = func(ctx context.Context) error {
		if held {
			return rpctypes.ErrGRPCTimeout
		}
		return reads(ctx)
	}
	f := fakes(t, "read", members...)
	all := func(change func(*fakeMember)) func() {
		return func() {
			for _, m := range members {
				m.locked(func() { change(m) })
			}
		}
	}
	for _, step := range []struct {
		when   string
		before func()
		shed   int
		reads  [3]int
	}{
		{"when it is found full while the last is away", func() {}, 1, [3]int{1, 1, 0}},
		{"at the next look", func() {}, 1, [3]int{1, 1, 0}},
		{"once the last is back", func() { last.locked(func() { last.status = nil }) }, 2, [3]int{1, 1, 1}},
		{"while the last's compaction is held up", func() { held = true }, 2, [3]int{1, 1, 1}},
		{"while no member takes the requests after that", func() { held = false; refused.Store(true) }, 2, [3]int{1, 1, 1}},
		{"once they do", func() { refused.Store(false) }, 3, [3]int{1, 1, 2}},
		{"when it is freed", all(func(m *fakeMember) { m.used = 0 }), 3, [3]int{1, 1, 2}},
		{"when it is full again", all(func(m *fakeMember) { m.used, m.alarmed = spaceQuota, true }), 4, [3]int{2, 2, 3}},
	} {
		step.before()
		f.pass(t)
		var got [3]int
		var newest, compacted int64
		listed := 0
		for i, m := range members {
			m.locked(func() {
				got[i] = m.reads
				listed += m.listed
				newest, compacted = max(newest, m.revision), max(compacted, m.compactTo)
			})
		}
		if got != step.reads {
			t.Errorf("%s the members have read their files %v times, want %v", step.when, got, step.reads)
		}
		if listed/15000 != step.shed {
			t.Errorf("%s the members have taken %d requests that change nothing, want 15000 before each of %d readings", step.when, listed, step.shed)
		}
		if compacted != newest {
			t.Errorf("%s the members have compacted to revision %d, want %d, the newest after the reading", step.when, compacted, newest)
		}
	}
}

func TestTheRequestsThatChangeNothingGoOutSideBySide(t *testing.T) {
	t.Parallel()
	var asked atomic.Int32
	many := make(chan struct{})
	m := &fakeMember{leader: 1, size: spaceQuota, alarmed: true, applies: func(ctx context.Context) error {
		if asked.Add(1) == 50 {
			close(many)
		}
		select {
		case <-many:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	f := fakes(t, "side-by-side", m)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	defer time.AfterFunc(30*time.Second, cancel).Stop()
	if _, err := f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key}); err != nil || ctx.Err() != nil {
		t.Errorf("a pass whose requests wait until fifty are there returned %v, and was cut off: %v, want them side by side, since etcd syncs its log once for all that wait", err, ctx.Err())
	}
}

func takes(least time.Duration) func(context.Context) error {
	return func(context.Context) error {
		time.Sleep(least)
		return nil
	}
}

func TestAMemberThatComesBackAfterAReadingWithoutAQuorumGetsTimeToReadItsFile(t *testing.T) {
	t.Parallel()
	members := atQuota(func(m *fakeMember) { m.used, m.snapshot = spaceQuota, takes(time.Second) })
	members[1].snapshot = func(context.Context) error { return errors.New("input/output error") }
	late := members[2]
	late.status = rpctypes.ErrGRPCCorrupt
	f := fakes(t, "late", members...)
	f.pass(t)
	late.locked(func() { late.status = nil })
	f.pass(t)
	late.locked(func() {
		if late.reads != 1 {
			t.Errorf("the member that came back has read its file %d times, want once: it needs as long as the first, whose reading alone ended well", late.reads)
		}
	})
}

func TestAQuorumThatHasReadItsFilesWaitsForAThirdMemberAsLongAgain(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct {
		reads func(context.Context) error
		want  int
	}{
		"is-a-little-slower": {takes(1100 * time.Millisecond), 1},
		"fails":              {func(context.Context) error { return errors.New("input/output error") }, 0},
		"hangs": {func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			members := atQuota(func(m *fakeMember) { m.used, m.snapshot = spaceQuota, takes(time.Second) })
			third := members[2]
			third.snapshot = row.reads
			if name == "hangs" {
				third.compact = func(context.Context) error { return rpctypes.ErrGRPCTimeout }
			}
			f := fakes(t, "third-"+name, members...)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer time.AfterFunc(30*time.Second, cancel).Stop()
			for _, used := range []int64{spaceQuota, 0} {
				for _, m := range members {
					m.locked(func() { m.used = used })
				}
				if _, err := f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key}); err != nil || ctx.Err() != nil {
					t.Fatalf("a pass whose third member's reading %s returned %v, and was cut off: %v, want it to end by itself", name, err, ctx.Err())
				}
			}
			if _, disarmed := members[0].did(); !disarmed || third.reads != row.want {
				t.Errorf("beside a third member whose reading %s the alarm was lifted: %t, and that one has read its file %d times, want true and %d", name, disarmed, third.reads, row.want)
			}
		})
	}
}

func TestAMemberIsDefragmentedOnceItHasTheMemoryAndTheDeletionIsSlower(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	for name, row := range map[string]struct {
		memory  string
		objects int64
		used    []int64
		copied  []bool
	}{
		"small-objects":         {"2Gi", 100_000, []int64{900 * mib, 900 * mib}, []bool{true}},
		"large-objects":         {"2Gi", 1_000, []int64{900 * mib, 700 * mib, 600 * mib}, []bool{false, true}},
		"large-with-more":       {"4Gi", 1_000, []int64{900 * mib, 900 * mib}, []bool{true}},
		"without-a-limit":       {"0", 1_000, []int64{900 * mib, 900 * mib}, []bool{true}},
		"a-quick-deletion":      {"4Gi", 1_000, []int64{900 * mib, 600 * mib, 300 * mib, 280 * mib}, []bool{false, false, true}},
		"a-quick-one-that-ends": {"4Gi", 1_000, []int64{900 * mib, 200 * mib}, []bool{true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := &fakeMember{leader: 1, revision: 1, size: 1024 * mib, used: row.used[0], objects: row.objects, alarmed: true}
			look := 0
			m.compact = func(context.Context) error {
				look++
				m.locked(func() { m.used = row.used[look] })
				return nil
			}
			f := fakes(t, name, m)
			f.sized(t, "1Gi", row.memory)
			for i, want := range row.copied {
				f.pass(t)
				if copied, disarmed := m.did(); copied != want || disarmed != want {
					t.Errorf("at look %d, with %d of 1024 MiB in use, the member was defragmented: %t, and the alarm lifted: %t, want both %t",
						i+1, row.used[look]/mib, copied, disarmed, want)
				}
			}
		})
	}
}

func TestUnderARaisedQuotaTheAlarmIsLiftedWithoutTheMemoryForACopy(t *testing.T) {
	t.Parallel()
	m := &fakeMember{leader: 1, revision: 1, size: 1 << 30, used: 700 << 20, objects: 1000, alarmed: true}
	f := fakes(t, "raised", m)
	f.sized(t, "2Gi", "2Gi")
	for _, look := range []struct {
		when  string
		full  bool
		reads int
	}{
		{"when it is full", true, 1},
		{"armed again under its older quota", true, 1},
		{"when it takes writes", false, 1},
		{"when it is full again", true, 2},
	} {
		m.locked(func() { m.alarmed = look.full })
		f.pass(t)
		if copied, disarmed := m.did(); copied || !disarmed {
			t.Errorf("%s a member with 1 of 2 GiB was defragmented: %t, and the alarm lifted: %t, want the alarm alone", look.when, copied, disarmed)
		}
		if m.reads != look.reads {
			t.Errorf("%s the member has read its file %d times, want %d", look.when, m.reads, look.reads)
		}
	}
}

func TestADefragmentationThatFailedRestsUnlessLessIsInUse(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct {
		later time.Duration
		used  int64
		want  int
	}{
		"with-half-a-tenth-less": {10 * time.Second, 75, 1},
		"after-nine-minutes":     {9 * time.Minute, 80, 1},
		"after-ten-minutes":      {10 * time.Minute, 80, 2},
		"with-a-tenth-less":      {10 * time.Second, 69, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := &fakeMember{leader: 1, revision: 1, size: spaceQuota, used: spaceQuota / 100 * 80, alarmed: true}
			m.defragment = func(context.Context) error {
				m.locked(func() { m.defrags++ })
				return errors.New("no space left on device")
			}
			f := fakes(t, "rests-"+name, m)
			f.pass(t)
			f.clock.Step(row.later)
			m.locked(func() { m.used = spaceQuota / 100 * row.used })
			f.pass(t)
			if m.defrags != row.want {
				t.Errorf("%s after one that failed the member has been told to defragment %d times, want %d", name, m.defrags, row.want)
			}
		})
	}
}

func (f *fullEtcd) saysThatMemoryKilledIt(t *testing.T, at time.Time) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := f.cache.Get(t.Context(), types.NamespacedName{Namespace: f.key.Namespace, Name: f.key.Name + "-etcd-0"}, pod); err != nil {
		t.Fatal(err)
	}
	end := &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137, FinishedAt: metav1.NewTime(at)}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "etcd", LastTerminationState: corev1.ContainerState{Terminated: end}}}
	if err := f.cache.Status().Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
}

func TestAfterMemoryKilledAMemberAllThatIsInUseHasToFit(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	for name, row := range map[string]struct {
		memory string
		killed bool
		again  int
	}{
		"memory-killed-it":       {"2Gi", true, 1},
		"its-connection-broke":   {"2Gi", false, 2},
		"killed-without-a-limit": {"0", true, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := &fakeMember{leader: 1, revision: 1, size: 1024 * mib, objects: 23_000, alarmed: true}
			breaks := true
			m.defragment = func(context.Context) error {
				m.locked(func() { m.defrags++ })
				if breaks {
					return m.breakConnections()
				}
				return nil
			}
			f := fakes(t, name, m)
			f.sized(t, "1Gi", row.memory)
			for _, look := range []struct {
				when   string
				later  time.Duration
				before func()
				used   int64
				want   int
			}{
				{"at the first look", 0, func() {}, 890, 1},
				{"before its pod says how it ended", 10 * time.Second, func() {}, 890, 1},
				{"after the rest", 10 * time.Minute, func() {
					if row.killed {
						f.saysThatMemoryKilledIt(t, sampledAt)
					}
				}, 700, row.again},
				{"after another, once all of it fits", 10 * time.Minute, func() { breaks = false }, 610, row.again + 1},
				{"when it is closed once more", time.Second, func() {
					f.edit(t, func(cp *lodiav1alpha1.ControlPlane) {
						cp.Status.Conditions[0].LastTransitionTime = metav1.NewTime(f.clock.Now())
					})
				}, 890, row.again + 2},
			} {
				f.clock.Step(look.later)
				look.before()
				m.locked(func() { m.used, m.alarmed = look.used*mib, true })
				f.pass(t)
				m.locked(func() {
					if m.defrags != look.want {
						t.Errorf("%s, with %d MiB in use, the member has been told to defragment %d times, want %d", look.when, look.used, m.defrags, look.want)
					}
				})
			}
		})
	}
}

func TestTheRestAndTheRecordOfAKillHoldForARestoredEtcdOnceItsMemberIsBack(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct {
		memory string
		again  int
	}{
		"with-a-limit":    {"2Gi", 1},
		"without-a-limit": {"0", 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := &fakeMember{leader: 1, revision: 1, size: 1024 << 20, used: 700 << 20, objects: 23_000, alarmed: true}
			m.defragment = func(context.Context) error {
				m.locked(func() { m.defrags++ })
				return m.breakConnections()
			}
			f := fakes(t, "restored-"+name, m)
			f.sized(t, "1Gi", row.memory)
			f.edit(t, func(cp *lodiav1alpha1.ControlPlane) {
				cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "nightly"}}
			})
			f.pass(t)
			f.saysThatMemoryKilledIt(t, sampledAt)
			f.reports(t, lodiav1alpha1.ReasonRestoring)
			f.pass(t)
			f.reports(t, lodiav1alpha1.ReasonSpaceExceeded)
			for _, look := range []struct {
				later time.Duration
				want  int
			}{{time.Minute, 1}, {9 * time.Minute, row.again}} {
				f.clock.Step(look.later)
				f.pass(t)
				m.locked(func() {
					if m.defrags != look.want {
						t.Errorf("%s after a copy for which memory killed the only member, with 700 of 1024 MiB in use and a memory limit of %s, it has been told to defragment %d times, want %d",
							f.clock.Since(sampledAt), row.memory, m.defrags, look.want)
					}
				})
			}
		})
	}
}

func threeOfAGiB(change func(i int, m *fakeMember)) []*fakeMember {
	members := make([]*fakeMember, 3)
	for i := range members {
		members[i] = &fakeMember{leader: 1, revision: 1, size: 1024 << 20, used: 700 << 20, objects: 100_000, alarmed: true}
		change(i, members[i])
	}
	return members
}

func TestAConnectionThatBreaksWhileTheCopyGoesThroughKeepsNoOtherMemberFromOne(t *testing.T) {
	t.Parallel()
	members := threeOfAGiB(func(i int, m *fakeMember) {
		if i == 0 {
			m.defragment = func(context.Context) error {
				m.locked(func() { m.size = m.used })
				return m.breakConnections()
			}
		}
	})
	f := fakes(t, "broke", members...)
	f.sized(t, "1Gi", "2Gi")
	f.pass(t)
	f.clock.Step(10 * time.Minute)
	f.pass(t)
	second, _ := members[1].did()
	third, _ := members[2].did()
	if _, disarmed := members[0].did(); !second || !third || !disarmed {
		t.Errorf("ten minutes after a copy whose connection broke, with 700 of 1024 MiB in use by 100,000 objects and a limit of 2 GiB, the others were defragmented: %t and %t, and the alarm lifted: %t, want all three", second, third, disarmed)
	}
}

func TestAMemberWhoseCopyGoesOnBehindABrokenConnectionIsNotJoinedByASecond(t *testing.T) {
	t.Parallel()
	for _, silent := range []string{"its-status", "its-compaction"} {
		t.Run(silent, func(t *testing.T) {
			t.Parallel()
			done := make(chan struct{})
			var copying, both atomic.Int32
			members := threeOfAGiB(func(i int, m *fakeMember) {
				m.defragment = func(context.Context) error {
					if copying.Add(1) > 1 {
						both.Add(1)
					}
					defer copying.Add(-1)
					if i == 0 {
						if silent == "its-status" {
							m.locked(func() { m.status = rpctypes.ErrGRPCTimeout })
						}
						_ = m.breakConnections()
						<-done
					}
					return nil
				}
				if i == 0 && silent == "its-compaction" {
					m.compact = func(context.Context) error {
						if copying.Load() > 0 {
							return rpctypes.ErrGRPCTimeout
						}
						return nil
					}
				}
			})
			f := fakes(t, "two-at-once-"+silent, members...)
			defer close(done)
			f.sized(t, "1Gi", "4Gi")
			f.pass(t)
			for _, m := range members {
				m.locked(func() { m.used = 590 << 20 })
			}
			f.clock.Step(20 * time.Second)
			f.pass(t)
			if both.Load() > 0 {
				t.Errorf("twenty seconds after the connection of the first member's copy broke, with a tenth of the quota less in use, a second member was defragmented while the first still copied and kept %s back", silent)
			}
		})
	}
}

func TestARaisedMemoryLimitCountsOnceAMemberHasIt(t *testing.T) {
	t.Parallel()
	m := &fakeMember{leader: 1, revision: 1, size: 1024 << 20, used: 700 << 20, objects: 1000, alarmed: true}
	f := fakes(t, "limit", m)
	f.sized(t, "1Gi", "2Gi")
	f.druid(t, func(etcd *druidv1alpha1.Etcd) {
		etcd.Spec.Etcd.Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
	})
	for _, has := range []bool{false, true} {
		if has {
			f.rolls(t)
		}
		f.pass(t)
		if copied, _ := m.did(); copied != has {
			t.Errorf("with 700 MiB of large objects in use, and a limit raised from 2 to 4 GiB that the member has: %t, it was defragmented: %t", has, copied)
		}
	}
}

func TestAPassThatCannotReadTheMembersPodsEndsBeforeACopy(t *testing.T) {
	t.Parallel()
	m := &fakeMember{leader: 1, size: spaceQuota, alarmed: true}
	f := fakes(t, "unread", m)
	f.r.Reader = interceptor.NewClient(f.cache, interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return errors.New("injected: the API server does not answer")
	}})
	if result := f.pass(t); result.RequeueAfter == 0 {
		t.Error("a pass that could not read the members' pods does not come back")
	}
	if copied, disarmed := m.did(); copied || disarmed {
		t.Errorf("without the members' pods the member was defragmented: %t, and the alarm lifted: %t, want neither", copied, disarmed)
	}
}

func TestTheMemoryForACopyGoesByTheNumberOfObjectsThatTheMemberHolds(t *testing.T) {
	t.Parallel()
	member := testetcd.Start(t, testetcd.Config{QuotaBackendBytes: spaceQuota})
	f := fullAt(t, member.ClientURL, "counted")
	value := strings.Repeat("v", 400)
	for i := range 300 {
		ops := make([]clientv3.Op, 100)
		for j := range ops {
			ops[j] = clientv3.OpPut(fmt.Sprintf("/registry/%d/%d", i%3, i*100+j), value)
		}
		if _, err := f.client.Txn(t.Context()).Then(ops...).Commit(); err != nil {
			t.Fatal(err)
		}
	}
	deleted, err := f.client.Delete(t.Context(), "/registry/0/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.Compact(t.Context(), deleted.Header.GetRevision(), clientv3.WithCompactPhysical()); err != nil {
		t.Fatal(err)
	}
	alarm(t, f.client)
	status, err := f.client.Status(t.Context(), member.ClientURL)
	if err != nil {
		t.Fatal(err)
	}
	if free := status.DbSize - status.DbSizeInUse; free < spaceQuota/10 {
		t.Fatalf("the file has %d of %d bytes free, fewer than a tenth of the quota: the test has nothing to copy", free, status.DbSize)
	}
	f.sized(t, "32Mi", strconv.FormatInt(status.DbSizeInUse/2*5, 10))
	f.pass(t)
	if size := dbSize(t, f.client, member.ClientURL); size >= status.DbSize {
		t.Errorf("with 20,000 objects in %d bytes and a memory limit of two and a half times as much the file stays at %d of %d bytes, want a copy: 10,000 of them take half of that", status.DbSizeInUse, size, status.DbSize)
	}
}

func TestAMemberThatIsKilledAfterTheRequestsStartsAgain(t *testing.T) {
	t.Parallel()
	cfg := testetcd.Config{QuotaBackendBytes: spaceQuota, SnapshotCount: 10000}
	member := testetcd.Start(t, cfg)
	f := fullAt(t, member.ClientURL, "killed")
	fillUp(t, f.client, "/registry/events/")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.r.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{Endpoints: []string{member.ClientURL}, DialTimeout: 5 * time.Second, DialOptions: []grpc.DialOption{grpc.WithChainStreamInterceptor(
			func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
				member.Kill()
				cancel()
				return nil, ctx.Err()
			},
		)}})
	}
	if _, err := f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key}); err != nil || ctx.Err() == nil {
		t.Fatalf("a pass whose member is killed returned %v, and got to the reading: %t", err, ctx.Err() != nil)
	}
	member.Restart(cfg)
	f.client = etcdClient(t, member.ClientURL)
	if !f.alarmed(t) {
		t.Error("the member came back without its alarm")
	}
}

func dialCutAfter(endpoint, step string, cut func()) func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
	return func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second, DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(
			func(ctx context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				err := invoke(ctx, method, request, reply, conn, opts...)
				if strings.HasSuffix(method, "/"+step) {
					cut()
					return ctx.Err()
				}
				return err
			},
		)}})
	}
}

func TestWhatAnOperatorThatStoppedLeftIsFinishedByTheNext(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"Compact", "Defragment"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			cluster, f := filledCluster(t, "stopped-after-"+strings.ToLower(step))
			f.deleteAll(t)
			ctx, cancel := context.WithCancel(t.Context())
			f.r.EtcdClient = dialCutAfter(cluster.Members[0].ClientURL, step, cancel)
			if result, err := f.r.Reconcile(ctx, ctrl.Request{NamespacedName: f.key}); err != nil || result.RequeueAfter == 0 || ctx.Err() == nil {
				t.Fatalf("a pass stopped at its %s (%v) returned %+v, %v, want the next", step, ctx.Err(), result, err)
			}
			if !f.alarmed(t) {
				t.Fatalf("a pass stopped at its %s lifted the alarm", step)
			}
			f.starts(dialURL(cluster.Members[0].ClientURL))
			f.freed(t, "after an operator that stopped at its "+step, cluster.Members...)
		})
	}
}

func alarm(t *testing.T, c *clientv3.Client) {
	t.Helper()
	status, err := c.Status(t.Context(), c.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	request := &etcdserverpb.AlarmRequest{Action: etcdserverpb.AlarmRequest_ACTIVATE, MemberID: status.Header.GetMemberId(), Alarm: etcdserverpb.AlarmType_NOSPACE}
	if _, err := etcdserverpb.NewMaintenanceClient(c.ActiveConnection()).Alarm(t.Context(), request); err != nil {
		t.Fatal(err)
	}
}

func alarmedAlone(t *testing.T, name string) *fullEtcd {
	t.Helper()
	f := fullAt(t, testetcd.Start(t, testetcd.Config{}).ClientURL, name)
	alarm(t, f.client)
	return f
}

func TestOnlyAFullEtcdThatIsNamedAndNeitherPausedNorDeletedIsFreed(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct {
		change func(*testing.T, *fullEtcd)
		again  bool
	}{
		"not-named": {change: func(t *testing.T, f *fullEtcd) { f.reports(t, lodiav1alpha1.ReasonReady) }},
		"paused": {change: func(t *testing.T, f *fullEtcd) {
			f.edit(t, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) })
		}},
		"deleted": {change: func(t *testing.T, f *fullEtcd) {
			f.edit(t, func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer} })
			if err := f.cache.Delete(t.Context(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: f.key.Name, Namespace: f.key.Namespace}}); err != nil {
				t.Fatal(err)
			}
		}},
		"without-an-etcd": {again: true, change: func(t *testing.T, f *fullEtcd) {
			if err := f.cache.DeleteAllOf(t.Context(), &druidv1alpha1.Etcd{}, client.InNamespace(f.key.Namespace)); err != nil {
				t.Fatal(err)
			}
		}},
		"beside-the-etcd-of-a-predecessor": {again: true, change: func(t *testing.T, f *fullEtcd) {
			f.druid(t, func(etcd *druidv1alpha1.Etcd) { etcd.OwnerReferences[0].UID = "a-predecessor" })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := alarmedAlone(t, name)
			row.change(t, f)
			if result := f.pass(t); result.RequeueAfter != 0 != row.again || !f.alarmed(t) {
				t.Errorf("a pass over a ControlPlane that is %s returned %+v and left the alarm: %t, want the alarm, and another pass: %t", name, result, f.alarmed(t), row.again)
			}
		})
	}
}

func (f *fullEtcd) druid(t *testing.T, change func(*druidv1alpha1.Etcd)) {
	t.Helper()
	etcd := &druidv1alpha1.Etcd{}
	if err := f.cache.Get(t.Context(), types.NamespacedName{Namespace: f.key.Namespace, Name: f.key.Name + "-etcd"}, etcd); err != nil {
		t.Fatal(err)
	}
	change(etcd)
	if err := f.cache.Update(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
}

func (f *fullEtcd) sized(t *testing.T, quota, memory string) {
	t.Helper()
	f.druid(t, func(etcd *druidv1alpha1.Etcd) {
		etcd.Spec.Etcd.Quota = new(resource.MustParse(quota))
		etcd.Spec.Etcd.Resources = &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}}
	})
	f.rolls(t)
}

func (f *fullEtcd) rolls(t *testing.T) {
	t.Helper()
	f.druid(t, func(etcd *druidv1alpha1.Etcd) {
		if err := druidtest.RunMembers(t.Context(), f.cache, etcd, true); err != nil {
			t.Fatal(err)
		}
	})
}

func (f *fullEtcd) reportsReady(t *testing.T, quorate bool) {
	t.Helper()
	f.druid(t, func(etcd *druidv1alpha1.Etcd) {
		etcd.Status.Conditions = []druidv1alpha1.Condition{druidtest.Ready(quorate, sampledAt, sampledAt)}
	})
}

func (f *fullEtcd) tasks(t *testing.T) []string {
	t.Helper()
	list := &druidv1alpha1.EtcdOpsTaskList{}
	if err := f.cache.List(t.Context(), list); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, task := range list.Items {
		if task.Spec.Config.OnDemandSnapshot == nil || task.Spec.Config.OnDemandSnapshot.Type != druidv1alpha1.OnDemandSnapshotTypeFull {
			t.Errorf("EtcdOpsTask %s asks for %+v, want a full snapshot", task.Name, task.Spec.Config)
		}
		names = append(names, task.Name)
	}
	return names
}

func TestEachRecoveryIsFollowedByOneFullSnapshot(t *testing.T) {
	t.Parallel()
	f := alarmedAlone(t, "saved")
	asked := func(want int, when string) string {
		t.Helper()
		if result := f.pass(t); result.RequeueAfter == 0 {
			t.Fatalf("%s the pass does not come back", when)
		}
		got := f.tasks(t)
		if len(got) != want {
			t.Fatalf("%s the EtcdOpsTasks are %v, want %d", when, got, want)
		}
		return strings.Join(got, "")
	}
	finish := func(name string, state druidv1alpha1.TaskState) {
		t.Helper()
		f.clock.Step(10 * time.Second)
		if err := druidtest.FinishSnapshot(t.Context(), f.cache, f.key.Namespace, name, state, f.clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	asked(0, "with the alarm just lifted")
	alarm(t, f.client)
	dial := f.r.EtcdClient
	f.r.EtcdClient = func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error) {
		f.clock.Step(9 * time.Minute)
		return dial(ctx, etcd)
	}
	asked(0, "found full once more, and freed for nine minutes")
	f.r.EtcdClient = dial
	f.reportsReady(t, false)
	asked(0, "while etcd-druid takes no task")
	if f.alarmed(t) {
		t.Fatal("the recovery waits for etcd-druid")
	}
	f.reports(t, lodiav1alpha1.ReasonQuorumLost)
	asked(0, "while the condition says another reason and etcd-druid takes no task")
	f.reportsReady(t, true)
	first := asked(1, "once etcd-druid takes a task")
	asked(1, "while that task goes on")
	finish(first, druidv1alpha1.TaskStateFailed)
	f.clock.Step(9 * time.Second)
	asked(1, "sooner after the failure than the asking took")
	f.clock.Step(time.Second)
	asked(0, "as long after the failure as the asking took")
	if again := asked(1, "after a task that failed"); again != first {
		t.Errorf("the next task is %s, want %s again", again, first)
	}
	f.reports(t, lodiav1alpha1.ReasonSpaceExceeded)
	finish(first, druidv1alpha1.TaskStateSucceeded)
	asked(1, "after a snapshot")
	if err := f.cache.DeleteAllOf(t.Context(), &druidv1alpha1.EtcdOpsTask{}, client.InNamespace(f.key.Namespace)); err != nil {
		t.Fatal(err)
	}
	asked(0, "after a snapshot whose task is gone")

	alarm(t, f.client)
	asked(0, "full again before the condition moved")
	if second := asked(1, "after the second recovery"); second == first {
		t.Errorf("the second recovery takes the task %s of the first for its own", second)
	} else {
		finish(second, druidv1alpha1.TaskStateSucceeded)
	}
	asked(1, "after the second snapshot")
	f.reports(t, lodiav1alpha1.ReasonReady)
	if result := f.pass(t); result.RequeueAfter != 0 {
		t.Errorf("a pass with nothing left to do comes back after %s", result.RequeueAfter)
	}
}

func TestANewProcessAsksForTheSnapshotThatThePredecessorMayNotHave(t *testing.T) {
	t.Parallel()
	f := alarmedAlone(t, "taken-over")
	if _, err := f.client.AlarmDisarm(t.Context(), &clientv3.AlarmMember{}); err != nil {
		t.Fatal(err)
	}
	answers := f.r.EtcdClient
	f.r.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) { return nil, errors.New("no answer") }
	f.pass(t)
	if got := f.tasks(t); len(got) != 0 {
		t.Errorf("a pass that got no answer asked for %v, want that left to one that finds the etcd open", got)
	}
	f.reports(t, lodiav1alpha1.ReasonQuorumLost)
	f.r.EtcdClient = answers
	f.pass(t)
	if got := f.tasks(t); len(got) != 1 {
		t.Errorf("after a first pass that got no answer under a condition that said full the EtcdOpsTasks are %v, want one", got)
	}
}

func TestARecoveryWithoutUseForASnapshotAsksForNoneAndEnds(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*testing.T, *fullEtcd){
		"without-its-store": func(t *testing.T, f *fullEtcd) {
			f.pass(t)
			f.druid(t, func(etcd *druidv1alpha1.Etcd) { etcd.Spec.Backup.Store = nil })
		},
		"restoring": func(t *testing.T, f *fullEtcd) {
			f.edit(t, func(cp *lodiav1alpha1.ControlPlane) {
				cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "a-1"}}
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := alarmedAlone(t, name)
			change(t, f)
			f.pass(t)
			f.edit(t, func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Restore.CompletionTime = metav1.NewTime(sampledAt) })
			f.pass(t)
			f.reports(t, lodiav1alpha1.ReasonReady)
			result := f.pass(t)
			if got := f.tasks(t); len(got) != 0 || f.alarmed(t) || result.RequeueAfter != 0 {
				t.Errorf("the EtcdOpsTasks are %v, the alarm stands: %t, and the last pass returned %+v, want none of them", got, f.alarmed(t), result)
			}
		})
	}
}
