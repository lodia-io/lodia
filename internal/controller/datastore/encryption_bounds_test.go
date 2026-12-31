// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
	want := lodiav1alpha1.EncryptionStatus{Loaded: version, WaitsFor: `Secret web/a, which is refused by the tenant's API server: admission webhook "keep.example.com" denied the request`}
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
	if want := (lodiav1alpha1.EncryptionStatus{Loaded: version, WaitsFor: "the tenant's API server, which took a minute over 4 Secrets and has at least 16 left"}); status != want {
		t.Errorf("after that pass the status is %+v, want %+v", status, want)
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
	close(release)
	passes.Wait()
}
