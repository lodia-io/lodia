// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	ctrlsource "sigs.k8s.io/controller-runtime/pkg/source"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/testetcd"
)

type watchedKV struct {
	clientv3.KV
	each func(clientv3.Op, *clientv3.GetResponse)
}

func (w watchedKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	response, err := w.KV.Get(ctx, key, opts...)
	if err == nil {
		w.each(clientv3.OpGet(key, opts...), response)
	}
	return response, err
}

type askedMaintenance struct {
	clientv3.Maintenance
	asks func() error
}

func (a askedMaintenance) Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error) {
	if err := a.asks(); err != nil {
		return nil, err
	}
	return a.Maintenance.Status(ctx, endpoint)
}

func (e *encryptedTenant) committed(t *testing.T) *clientv3.StatusResponse {
	t.Helper()
	if _, err := e.etcd.Compact(t.Context(), 1, clientv3.WithCompactPhysical()); err != nil {
		t.Fatal(err)
	}
	status, err := e.etcd.Status(t.Context(), e.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

func (e *encryptedTenant) dials(change func(*clientv3.Client)) {
	dial := e.r.EtcdClient
	e.r.EtcdClient = func(ctx context.Context, store *etcddruid.Store) (*clientv3.Client, error) {
		c, err := dial(ctx, store)
		if err == nil {
			change(c)
		}
		return c, err
	}
}

func TestASecretThatAWebhookDeniesWith404IsNamed(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "denied", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a")
	e.refuses["web/a"] = tenantAnswer(http.StatusNotFound, `admission webhook "keep.example.com" denied the request: configmaps "rules" not found`)
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	e.looks = 0
	want := lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: `Secret web/a, which is refused by the tenant's API server: admission webhook "keep.example.com" denied the request`}
	if status := e.passes(t, 10*time.Minute); status != want || e.looks > 11 {
		t.Errorf("ten minutes over a Secret that a webhook denies with 404 end with %+v after %d dials of etcd, want %+v and one a minute", status, e.looks, want)
	}
}

func TestATenantThatWritesSlowlyHoldsAWorkerForAMinuteAndRestsLonger(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "slow", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.meets = func(r *http.Request) bool {
		if r.Method == http.MethodPatch {
			e.clock.Step(15 * time.Second)
		}
		return false
	}
	e.put(t, "key-1", numbered("web", 20)...)
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	began := e.clock.Now()
	status, after := e.pass(t)
	if took := e.clock.Since(began); took != time.Minute || after < 3*took {
		t.Errorf("over a tenant that takes 15s for each write a pass takes %s and the next comes in %s, want 1m0s and one that leaves the worker to others", took, after)
	}
	if want := (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "the tenant's API server, which took a minute over 4 Secrets and has at least 16 left"}); status != want {
		t.Errorf("after that pass the status is %+v, want %+v", status, want)
	}
}

func TestAPodThatNeverAnswersHoldsAPassForOneTimeout(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "mute", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.meets = func(r *http.Request) bool {
		select {
		case <-r.Context().Done():
		case <-time.After(20 * time.Second):
		}
		return true
	}
	e.r.Timeout = 300 * time.Millisecond
	began := time.Now()
	if e.pass(t); time.Since(began) > 5*time.Second {
		t.Errorf("a pass over a pod that never answers takes %s, want one Timeout of %s", time.Since(began), e.r.Timeout)
	}
}

func TestAFileIsLoadedAlsoWhereAWorkerHasSoManyTenantsThatItAsksEachOnceInMinutes(t *testing.T) {
	t.Parallel()
	const tenants, answer = 20, 2 * time.Second
	first := encrypted(t, "busy-0", testetcd.Config{}, encryptionFile(t, "key-1"))
	first.meets = func(*http.Request) bool {
		first.clock.Step(answer)
		return false
	}
	kubeconfig := &corev1.Secret{}
	if err := first.stored.Get(t.Context(), client.ObjectKey{Namespace: first.key.Namespace, Name: first.key.Name + "-lodia-kubeconfig"}, kubeconfig); err != nil {
		t.Fatal(err)
	}
	fleet := []*encryptedTenant{first}
	for i := range tenants - 1 {
		e := &encryptedTenant{}
		e.begins(t, fmt.Sprintf("busy-%d", i+1), first.endpoint, 0, first.file, kubeconfig.Data[lodiav1alpha1.KubeconfigKey], "")
		e.r.Clock, e.r.Dial = first.clock, first.r.Dial
		fleet = append(fleet, e)
	}
	for range 6 {
		for _, e := range fleet {
			e.pass(t)
		}
	}
	loaded := 0
	for _, e := range fleet {
		if e.controlPlane(t).Status.Encryption == e.at(e.secret(t).ResourceVersion) {
			loaded++
		}
	}
	if loaded != tenants {
		t.Errorf("of %d tenants whose two pods each take %s to answer, one after another, %d have their file loaded after %s, want all", tenants, answer, loaded, first.clock.Since(sampledAt))
	}
}

type queueWithoutRests struct {
	priorityqueue.PriorityQueue[ctrl.Request]
}

func (q queueWithoutRests) AddWithOpts(o priorityqueue.AddOpts, items ...ctrl.Request) {
	q.PriorityQueue.AddWithOpts(priorityqueue.AddOpts{Priority: o.Priority}, items...)
}

func TestATenantThatComesBackGoesBehindOneThatHadNoEvent(t *testing.T) {
	t.Parallel()
	unwritten := interceptor.Funcs{SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
		return errors.New("the management API does not answer")
	}}
	for name, management := range map[string]interceptor.Funcs{"ends-with-a-time": {}, "ends-with-an-error": unwritten} {
		e := encrypted(t, name, testetcd.Config{}, encryptionFile(t, "key-1"))
		e.r.Client = interceptor.NewClient(e.stored, management)
		ctx, stop := context.WithCancel(t.Context())
		var turns []string
		c, err := controller.NewUnmanaged("turns", controller.Options{
			SkipNameValidation: new(true),
			NewQueue: func(name string, _ workqueue.TypedRateLimiter[ctrl.Request]) workqueue.TypedRateLimitingInterface[ctrl.Request] {
				return queueWithoutRests{priorityqueue.New[ctrl.Request](name)}
			},
			Reconciler: reconcile.Func(func(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
				if turns = append(turns, req.Name); len(turns) == 2 {
					stop()
				}
				return e.r.Reconcile(ctx, req)
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Watch(ctrlsource.Func(func(_ context.Context, queue workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
			queue.Add(ctrl.Request{NamespacedName: e.key})
			queue.(queueWithoutRests).AddWithOpts(priorityqueue.AddOpts{Priority: new(handler.LowPriority)}, ctrl.Request{NamespacedName: client.ObjectKey{Name: "quiet"}})
			return nil
		})); err != nil {
			t.Fatal(err)
		}
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if turns[1] != "quiet" {
			t.Errorf("after a pass over a tenant that had an event the worker takes %q, want the one without an event second", turns)
		}
	}
}

func TestPodsThatCannotBeListedHaveNotShownTheFile(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "unlisted", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.r.Reader = interceptor.NewClient(e.stored, interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return errors.New("the management API does not answer")
	}})
	if status := e.passes(t, 6*time.Minute); status.Loaded != "" {
		t.Errorf("after six minutes in which the pods of the API server could not be listed the status is %+v, want no file loaded", status)
	}
}

func TestAnotherReplicaLooksOnceBeforeItsFiveMinutesAreOver(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "taken-over", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a")
	e.loads(t, encryptionFile(t, "key-2", "key-1"))
	e.looks = 0
	e.r = &datastore.EncryptionReconciler{Client: e.r.Client, Reader: e.r.Reader, Secrets: e.r.Secrets, Druid: e.r.Druid, EtcdClient: e.r.EtcdClient, Clock: e.clock, Timeout: e.r.Timeout, Dial: e.r.Dial}
	if e.passes(t, 4*time.Minute); e.looks != 1 {
		t.Errorf("within four minutes another replica looks at etcd %d times, want once", e.looks)
	}
}

func TestALookThatBeganBeforeTheFiveMinutesWereOverDoesNotCount(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "long", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.dials(func(c *clientv3.Client) {
		c.KV = watchedKV{c.KV, func(clientv3.Op, *clientv3.GetResponse) { e.clock.Step(6 * time.Minute) }}
	})
	if status, _ := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{Complete: e.secret(t).ResourceVersion}) {
		t.Errorf("after a look that began with the five minutes and took six the status is %+v, want none loaded", status)
	}
}

func TestALookOfTheDayThatFailsIsMadeAgainAfterARestThatLeavesTheWorkerToOthers(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "daily", testetcd.Config{}, encryptionFile(t, "key-1"))
	settled := e.passes(t, 6*time.Minute)
	const hangs = 10 * time.Second
	e.r.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		e.clock.Step(hangs)
		return nil, errors.New("no etcd")
	}
	e.clock.Step(24 * time.Hour)
	if status, after := e.pass(t); status != settled || after < 3*hangs || after > time.Minute {
		t.Errorf("after a look of the day that failed in %s the status is %+v and the next pass in %s, want %+v and one within a minute that leaves the worker to others", hangs, status, after, settled)
	}
}

func TestARefusedSecretIsAskedOnceARoundAlsoAfterDays(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "stuck", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a", "web/b")
	e.refuses["web/a"], e.refuses["web/b"] = tenantAnswer(http.StatusForbidden, "no"), tenantAnswer(http.StatusForbidden, "no")
	e.loads(t, encryptionFile(t, "key-2", "key-1"))
	for range 3 {
		e.pass(t)
		e.pass(t)
		e.clock.Step(24 * time.Hour)
	}
	_ = e.sent()
	e.pass(t)
	if sent := e.sent(); len(sent) != 2 {
		t.Errorf("three days later a round over two refused Secrets sends %v, want one request each", sent)
	}
}

func TestTheLookOfTheDayFindsARefusedSecretThatItsOwnerHasWritten(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "owned", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a")
	e.refuses["web/a"] = tenantAnswer(http.StatusForbidden, "no")
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	e.pass(t)
	e.put(t, "key-2", "web/a")
	e.clock.Step(24 * time.Hour)
	if status, _ := e.pass(t); status != e.at(version) {
		t.Errorf("a day after the owner of a Secret that is refused to Lodia has written it the status is %+v, want %+v", status, e.at(version))
	}
}

func TestTheAnswerToTheWriteOfASecretBringsNoneOfItsValues(t *testing.T) {
	t.Parallel()
	const password = "aHVudGVyMg=="
	kept := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace(t), Name: "applied", Annotations: map[string]string{corev1.LastAppliedConfigAnnotation: `{"data":{"password":"` + password + `"}}`}}, Data: map[string][]byte{"password": []byte("hunter2")}}
	create(t, kept)
	admin := rest.CopyConfig(asOperator)
	admin.Impersonate = rest.ImpersonationConfig{}
	address, _, err := rest.DefaultServerUrlFor(admin)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := rest.HTTPClientFor(admin)
	if err != nil {
		t.Fatal(err)
	}
	e := encrypted(t, "sealed", testetcd.Config{}, encryptionFile(t, "key-1"))
	var code int
	var answer []byte
	e.meets = func(r *http.Request) bool {
		if r.Method != http.MethodPatch {
			return false
		}
		sent := r.Clone(r.Context())
		sent.RequestURI, sent.URL.Scheme, sent.URL.Host = "", address.Scheme, address.Host
		sent.Header.Del("Authorization")
		response, err := tenant.Do(sent)
		if err != nil {
			t.Error(err)
			return false
		}
		defer func() { _ = response.Body.Close() }()
		code = response.StatusCode
		if answer, err = io.ReadAll(response.Body); err != nil {
			t.Error(err)
		}
		return false
	}
	e.put(t, "key-1", kept.Namespace+"/"+kept.Name)
	e.loads(t, encryptionFile(t, "key-2", "key-1"))
	if e.pass(t); code != http.StatusOK || bytes.Contains(answer, []byte(password)) {
		t.Errorf("an API server answers the write of a Secret with %d and %s, want 200 and no value of the Secret", code, answer)
	}
}

func TestALookHoldsOnePageAndAsksNoMemberThatLagsBehind(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "paged", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", numbered("web", 40)...)
	most, lagging, dialled := 0, false, []*clientv3.Client{}
	e.dials(func(c *clientv3.Client) {
		dialled = append(dialled, c)
		c.KV = watchedKV{c.KV, func(op clientv3.Op, response *clientv3.GetResponse) {
			most, lagging = max(most, len(response.Kvs)), lagging || op.IsSerializable()
		}}
	})
	if e.pass(t); most == 0 || most > 5 {
		t.Errorf("a look over 40 Secrets holds %d at once, want 5 at most", most)
	}
	if lagging {
		t.Error("a look takes the answer of a member that may lag behind")
	}
	for _, c := range dialled {
		if c.Ctx().Err() == nil {
			t.Error("after the look its client of etcd is still open")
		}
	}
}

func TestOnlyTheAPIServersOfTheTenantAreAskedAndListedLive(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "namesake", testetcd.Config{}, encryptionFile(t, "key-1"))
	elsewhere, manager := e.pod("elsewhere", "10.0.0.7"), e.pod("manager", "10.0.0.8")
	elsewhere.Namespace, manager.Labels[lodiav1alpha1.ComponentLabel] = "another-team", lodiav1alpha1.ControllerManagerComponent
	for _, pod := range []*corev1.Pod{elsewhere, manager} {
		if err := e.stored.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		e.shows[pod.Status.PodIP] = encryptionFile(t, "key-7")
	}
	if status := e.passes(t, 6*time.Minute); status != e.at(e.secret(t).ResourceVersion) {
		t.Errorf("beside a pod of another component and a tenant of the same name elsewhere the status is %+v, want the file loaded", status)
	}
	if e.lists == 0 {
		t.Error("the pods are listed by the client that reads the cache")
	}
}

func TestACauseThatComesBackAfterAGoodPassIsLoggedAgain(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "logged", testetcd.Config{}, encryptionFile(t, "key-1"))
	var lines []string
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
	answers := e.r.EtcdClient
	fails := func(context.Context, *etcddruid.Store) (*clientv3.Client, error) { return nil, errors.New("no etcd") }
	for _, step := range []struct {
		dial  func(context.Context, *etcddruid.Store) (*clientv3.Client, error)
		whole time.Duration
	}{{fails, 20 * time.Second}, {answers, 4 * time.Minute}, {fails, 3 * time.Minute}} {
		e.r.EtcdClient = step.dial
		for until := e.clock.Now().Add(step.whole); e.clock.Now().Before(until); e.clock.Step(10 * time.Second) {
			if _, err := e.r.Reconcile(ctx, ctrl.Request{NamespacedName: e.key}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(lines) != 2 {
		t.Errorf("a cause that went and came back within eight minutes is logged as %q, want two lines", lines)
	}
}

func TestAPassKeepsEtcdsFileBelowTheQuota(t *testing.T) {
	t.Parallel()
	const quota = 16 << 20
	for name, row := range map[string]struct {
		secrets int
		beside  func(*encryptedTenant, *http.Request) error
	}{
		"another-writer": {120, func(e *encryptedTenant, r *http.Request) error {
			if !strings.HasSuffix(r.URL.Path, "/00000") {
				return nil
			}
			for i := range 95 {
				if _, err := e.etcd.Put(r.Context(), fmt.Sprintf("/registry/configmaps/web/%d", i), strings.Repeat("v", 100<<10)); err != nil {
					return err
				}
			}
			return nil
		}},
		"no-answers": {250, func(e *encryptedTenant, r *http.Request) error {
			if _, err := e.etcd.Put(r.Context(), secretsInEtcd+"web"+r.URL.Path[strings.LastIndex(r.URL.Path, "/"):], e.value("key-2")); err != nil {
				return err
			}
			panic(http.ErrAbortHandler)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := encrypted(t, name, testetcd.Config{QuotaBackendBytes: quota}, encryptionFile(t, "key-1"))
			e.size = 32 << 10
			for some := range slices.Chunk(numbered("web", row.secrets), 25) {
				e.put(t, "key-1", some...)
			}
			version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
			e.meets = func(r *http.Request) bool {
				if r.Method == http.MethodPatch {
					if err := row.beside(e, r); err != nil {
						t.Error(err)
					}
				}
				return false
			}
			status, _ := e.pass(t)
			after, on := e.committed(t), e.on(t)
			if after.DbSize >= quota || on["key-2"] == 0 || status != (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "room in etcd, which is at nine tenths of its quota"}) {
				t.Errorf("a pass leaves a file of %d bytes of %d, the values on %v and the status %+v, want a file below the quota, some on key-2, and the wait for room", after.DbSize, quota, on, status)
			}
		})
	}
}

func TestSecretsGoIntoTheFreePagesOfALongFileAndALargeOneWaits(t *testing.T) {
	t.Parallel()
	const quota = 16 << 20
	members := testetcd.StartCluster(t, 3, func(_ int, cfg *testetcd.Config) { cfg.QuotaBackendBytes = quota }).Members
	e := encryptedIn(t, "long", members[0].ClientURL, quota, encryptionFile(t, "key-1"))
	put := func(key string, size int) {
		t.Helper()
		if _, err := e.etcd.Put(t.Context(), key, strings.Repeat("v", size)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 235 {
		put(fmt.Sprintf("/bulk/%d", i), 60<<10)
	}
	deleted, err := e.etcd.Delete(t.Context(), "/bulk/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.etcd.Compact(t.Context(), deleted.Header.GetRevision()); err != nil {
		t.Fatal(err)
	}
	for _, m := range members {
		for used := int64(quota); used > quota/10; time.Sleep(20 * time.Millisecond) {
			put("/commits", 1)
			status, err := e.etcd.Status(t.Context(), m.ClientURL)
			if err != nil {
				t.Fatal(err)
			}
			used = status.DbSizeInUse
		}
	}
	for _, m := range members[:2] {
		if _, err := e.etcd.Defragment(t.Context(), m.ClientURL); err != nil {
			t.Fatal(err)
		}
	}
	e.size = 400 << 10
	e.put(t, "key-1", "db/large")
	e.size = 4 << 10
	small := numbered("app", 300)
	e.put(t, "key-1", append(small, "web/behind")...)
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	status, _ := e.pass(t)
	if on := e.on(t); on["key-2"] != len(small) || status != (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "room in etcd, which is at nine tenths of its quota"}) {
		t.Errorf("with one member's file near the quota and free inside the values are on %v and the status is %+v, want the %d small ones before the large one on key-2, and the wait for room", on, status, len(small))
	}
	if _, err := e.etcd.Defragment(t.Context(), members[2].ClientURL); err != nil {
		t.Fatal(err)
	}
	if status := e.passes(t, 2*time.Minute); status != e.at(version) {
		t.Errorf("once that file is short the status is %+v, want %s rewritten", status, version)
	}
}

func TestAQuestionToEtcdThatFailsEndsAPassAndTheNextWritesTheRest(t *testing.T) {
	t.Parallel()
	const quota = 16 << 20
	e := encrypted(t, "cut", testetcd.Config{QuotaBackendBytes: quota}, encryptionFile(t, "key-1"))
	e.size = 4 << 10
	names := numbered("web", 300)
	e.put(t, "key-1", names...)
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	asked := 0
	e.dials(func(c *clientv3.Client) {
		c.Maintenance = askedMaintenance{c.Maintenance, func() error {
			if asked++; asked == 2 {
				return errors.New("etcd does not answer")
			}
			return nil
		}}
	})
	status, after := e.pass(t)
	first := len(e.sent())
	if status != (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version}) || first == 0 || after > time.Minute {
		t.Errorf("a pass whose second question fails has sent %d writes, reports %+v and comes back in %s, want some, nothing to wait for, and within a minute", first, status, after)
	}
	status, _ = e.pass(t)
	if second := len(e.sent()); status != e.at(version) || first+second != len(names) {
		t.Errorf("the next pass sends %d writes after %d and reports %+v, want each of %d Secrets written once", second, first, status, len(names))
	}
}
