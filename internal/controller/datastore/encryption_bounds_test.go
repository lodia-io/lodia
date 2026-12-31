// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/go-logr/logr/funcr"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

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

func TestAnotherReplicaLooksOnceBeforeItsFiveMinutesAreOver(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "taken-over", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a")
	e.loads(t, encryptionFile(t, "key-2", "key-1"))
	e.looks = 0
	e.r = &datastore.EncryptionReconciler{Client: e.r.Client, Reader: e.r.Reader, Secrets: e.r.Secrets, Druid: e.r.Druid, EtcdClient: e.r.EtcdClient, Clock: e.clock, Timeout: e.r.Timeout, Dial: e.r.Dial, Rewrites: e.r.Rewrites}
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

func TestATenantIsAskedForNoContentOfASecret(t *testing.T) {
	t.Parallel()
	var accepts []string
	e := encrypted(t, "sealed", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.meets = func(r *http.Request) bool {
		if r.Method == http.MethodPatch {
			accepts = append(accepts, r.Header.Get("Accept"))
		}
		return false
	}
	e.put(t, "key-1", "web/a")
	e.loads(t, encryptionFile(t, "key-2", "key-1"))
	if e.pass(t); len(accepts) != 1 || !strings.Contains(accepts[0], "as=PartialObjectMetadata") {
		t.Errorf("a Secret is written again by requests that accept %q, want one that takes its metadata alone", accepts)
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

func (e *encryptedTenant) objects(t *testing.T) []client.Object {
	t.Helper()
	var all []client.Object
	for _, list := range []client.ObjectList{&lodiav1alpha1.ControlPlaneList{}, &druidv1alpha1.EtcdList{}, &corev1.SecretList{}, &corev1.PodList{}} {
		if err := e.stored.List(t.Context(), list); err != nil {
			t.Fatal(err)
		}
		if err := meta.EachListItem(list, func(item runtime.Object) error {
			obj := item.(client.Object)
			obj.SetResourceVersion("")
			all = append(all, obj)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return all
}

func TestTenantsWhoseWebhookHangsLeaveWorkersForTheOthers(t *testing.T) {
	t.Parallel()
	const tenants = 10
	var hanging atomic.Int32
	release := make(chan struct{})
	file := encryptionFile(t, "key-2", "key-1")
	first := encrypted(t, "hangs-0", testetcd.Config{}, file)
	first.meets = func(r *http.Request) bool {
		if r.Method == http.MethodPatch {
			hanging.Add(1)
			<-release
		}
		return false
	}
	first.put(t, "key-1", "web/a")
	objects, keys := first.objects(t), []types.NamespacedName{first.key}
	kubeconfig := &corev1.Secret{}
	if err := first.stored.Get(t.Context(), client.ObjectKey{Namespace: first.key.Namespace, Name: first.key.Name + "-lodia-kubeconfig"}, kubeconfig); err != nil {
		t.Fatal(err)
	}
	for i := range tenants - 1 {
		e := &encryptedTenant{}
		e.begins(t, fmt.Sprintf("hangs-%d", i+1), first.endpoint, 0, file, kubeconfig.Data[lodiav1alpha1.KubeconfigKey], "")
		objects, keys = append(objects, e.objects(t)...), append(keys, e.key)
	}
	stored := fake.NewClientBuilder().WithScheme(k8s.Scheme()).WithStatusSubresource(&lodiav1alpha1.ControlPlane{}).WithObjects(objects...).Build()
	r := &datastore.EncryptionReconciler{Client: stored, Reader: stored, Secrets: stored, Druid: first.r.Druid, EtcdClient: dialURL(first.endpoint), Clock: first.clock, Timeout: first.r.Timeout, Dial: first.r.Dial, Rewrites: first.r.Rewrites}
	pass := func(key types.NamespacedName) {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Errorf("a pass over %s returned %v", key, err)
		}
	}
	for range 31 {
		for _, key := range keys {
			pass(key)
		}
		first.clock.Step(10 * time.Second)
	}
	var passes sync.WaitGroup
	var over atomic.Int32
	for _, key := range keys {
		passes.Go(func() {
			pass(key)
			over.Add(1)
		})
	}
	for until := time.Now().Add(5 * time.Second); hanging.Load()+over.Load() < tenants && time.Now().Before(until); {
		time.Sleep(10 * time.Millisecond)
	}
	if hanging.Load() == 0 || over.Load() == 0 {
		t.Errorf("of %d passes over tenants whose webhook hangs %d hang and %d are over, want some of both", tenants, hanging.Load(), over.Load())
	}
	all := &lodiav1alpha1.ControlPlaneList{}
	if err := stored.List(t.Context(), all); err != nil {
		t.Fatal(err)
	}
	told := int32(0)
	for _, cp := range all.Items {
		if cp.Status.Encryption.WaitsFor == "its turn, since Lodia writes the Secrets of 5 ControlPlanes again at once" {
			told++
		}
	}
	if told != over.Load() {
		t.Errorf("%d of the %d tenants that found no place say that they wait for their turn", told, over.Load())
	}
	close(release)
	passes.Wait()
}
