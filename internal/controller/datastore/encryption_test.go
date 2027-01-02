// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	clientv3 "go.etcd.io/etcd/client/v3"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/encryptionkeys"
	engine "go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/testetcd"
)

const secretsInEtcd = "/registry/secrets/"

func encryptionFile(t *testing.T, names ...string) []byte {
	t.Helper()
	var providers []apiserverv1.ProviderConfiguration
	for _, name := range names {
		keys := []apiserverv1.Key{{Name: name, Secret: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte(name[len(name)-1:]), 32))}}
		switch {
		case name == string(encryptionkeys.Identity):
			providers = append(providers, apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}})
		case strings.HasPrefix(name, "key-aes"):
			providers = append(providers, apiserverv1.ProviderConfiguration{AESCBC: &apiserverv1.AESConfiguration{Keys: keys}})
		default:
			providers = append(providers, apiserverv1.ProviderConfiguration{Secretbox: &apiserverv1.SecretboxConfiguration{Keys: keys}})
		}
	}
	file, err := encryptionkeys.Write(providers)
	if err != nil {
		t.Fatal(err)
	}
	return file
}

type encryptedTenant struct {
	etcd     *clientv3.Client
	endpoint string
	stored   client.WithWatch
	r        *datastore.EncryptionReconciler
	clock    *clocktesting.FakeClock
	key      types.NamespacedName
	looks    int
	lists    int

	meets func(*http.Request) (answered bool)

	mu       sync.Mutex
	file     []byte
	shows    map[string][]byte
	silent   map[string]bool
	refuses  map[string]metav1.Status
	requests []string
	size     int
}

func encrypted(t *testing.T, name string, cfg testetcd.Config, file []byte) *encryptedTenant {
	t.Helper()
	e := &encryptedTenant{shows: map[string][]byte{}, silent: map[string]bool{}, refuses: map[string]metav1.Status{}, size: 100}
	server := httptest.NewTLSServer(http.HandlerFunc(e.serve))
	t.Cleanup(server.Close)
	kubeconfig, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"c": {Server: "https://example.com:6443", CertificateAuthorityData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"u": {Token: "lodia"}},
		Contexts:       map[string]*clientcmdapi.Context{"x": {Cluster: "c", AuthInfo: "u"}},
		CurrentContext: "x",
	})
	if err != nil {
		t.Fatal(err)
	}
	e.begins(t, name, testetcd.Start(t, cfg).ClientURL, cfg.QuotaBackendBytes, file, kubeconfig, server.Listener.Addr().String())
	return e
}

func etcdClass(quota int64, limits corev1.ResourceList) *lodiav1alpha1.DatastoreClass {
	return &lodiav1alpha1.DatastoreClass{Spec: lodiav1alpha1.DatastoreClassSpec{
		Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")},
		Etcd:    &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: resource.NewQuantity(quota, resource.BinarySI), Resources: &lodiav1alpha1.Resources{Limits: limits}},
	}}
}

func runsEtcd(t *testing.T, c client.Client, cp *lodiav1alpha1.ControlPlane, quota int64, options ...etcdtest.Option) {
	t.Helper()
	if _, err := etcdtest.Apply(t.Context(), c, engine.Inputs{ControlPlane: cp, Class: etcdClass(quota, nil)}); err != nil {
		t.Fatal(err)
	}
	if err := etcdtest.Serve(t.Context(), c, cp.Namespace, cp.Name, options...); err != nil {
		t.Fatal(err)
	}
}

func (e *encryptedTenant) begins(t *testing.T, name, endpoint string, quota int64, file, kubeconfig []byte, address string) {
	t.Helper()
	cp := controlPlane("tenants", name, "")
	cp.UID = uuid.NewUUID()
	for _, ready := range []string{lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionAccessReady} {
		cp.Status.Conditions = append(cp.Status.Conditions, metav1.Condition{Type: ready, Status: metav1.ConditionTrue, Reason: "Example", LastTransitionTime: metav1.NewTime(sampledAt)})
	}
	owned := func(suffix, dataKey string, data []byte) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Namespace: cp.Namespace, Name: cp.Name + "-" + suffix, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
		}, Data: map[string][]byte{dataKey: data}}
	}
	e.etcd, e.endpoint, e.clock, e.key, e.file = etcdClient(t, endpoint), endpoint, clocktesting.NewFakeClock(sampledAt), client.ObjectKeyFromObject(cp), file
	e.stored = fake.NewClientBuilder().WithScheme(k8s.Scheme()).WithStatusSubresource(cp).WithObjects(cp,
		owned("encryption-config", lodiav1alpha1.EncryptionConfigKey, file), owned("lodia-kubeconfig", lodiav1alpha1.KubeconfigKey, kubeconfig),
		e.pod("a", "10.0.0.1"), e.pod("b", "10.0.0.2")).Build()
	runsEtcd(t, e.stored, cp, cmp.Or(quota, spaceQuota))
	live := interceptor.NewClient(e.stored, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		e.lists++
		return c.List(ctx, list, opts...)
	}})
	e.r = &datastore.EncryptionReconciler{
		Client: e.stored, Reader: live, Secrets: e.stored, Clock: e.clock, Timeout: 5 * time.Second,
		EtcdClient: func(ctx context.Context, _ string, _ *appsv1.StatefulSet, _ *corev1.Pod) (*clientv3.Client, error) {
			e.looks++
			return engine.Connect(ctx, e.endpoint, nil)
		},
		Dial: func(ctx context.Context, network, asked string) (net.Conn, error) {
			ip, _, _ := net.SplitHostPort(asked)
			if e.silent[ip] {
				return nil, fmt.Errorf("dial %s: no route to host", asked)
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		},
	}
}

func (e *encryptedTenant) pod(name, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.key.Namespace, Name: e.key.Name + "-apiserver-" + name, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: e.key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent}},
		Spec:       corev1.PodSpec{NodeName: "node-" + name},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
	}
}

func (e *encryptedTenant) serve(w http.ResponseWriter, r *http.Request) {
	if e.meets != nil && e.meets(r) {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	ip, _, _ := net.SplitHostPort(r.Host)
	e.requests = append(e.requests, r.Method+" "+ip+r.URL.Path)
	if r.URL.Path == "/metrics" {
		file, other := e.shows[ip]
		if !other {
			file = e.file
		}
		_, _ = fmt.Fprintf(w, "# HELP a_metric that comes before\na_metric_of_kms_encryption_last_config_info{hash=\"sha256:%x\"} 1\n", sha256.Sum256(e.file))
		_, _ = fmt.Fprintf(w, "apiserver_encryption_config_controller_last_config_info{apiserver_id_hash=\"sha256:00\",hash=\"sha256:%x\"} 1\n", sha256.Sum256(file))
		return
	}
	name := strings.TrimPrefix(strings.Replace(r.URL.Path, "/secrets/", "/", 1), "/api/v1/namespaces/")
	w.Header().Set("Content-Type", "application/json")
	if refusal, refused := e.refuses[name]; refused {
		w.WriteHeader(int(refusal.Code))
		_ = json.NewEncoder(w).Encode(refusal)
		return
	}
	providers, _ := encryptionkeys.Read(e.file)
	_, first := encryptionkeys.Name(providers[0])
	if _, err := e.etcd.Put(r.Context(), secretsInEtcd+name, e.value(first)); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
	}
	_, _ = w.Write([]byte(`{"kind":"Table","apiVersion":"meta.k8s.io/v1"}`))
}

func (e *encryptedTenant) value(on string) string {
	if on == string(encryptionkeys.Identity) {
		return "k8s\x00" + strings.Repeat("v", e.size)
	}
	return "k8s:enc:secretbox:v1:" + on + ":" + strings.Repeat("v", e.size)
}

func (e *encryptedTenant) put(t *testing.T, on string, names ...string) {
	t.Helper()
	for batch := range slices.Chunk(names, 100) {
		var puts []clientv3.Op
		for _, name := range batch {
			puts = append(puts, clientv3.OpPut(secretsInEtcd+name, e.value(on)))
		}
		if _, err := e.etcd.Txn(t.Context()).Then(puts...).Commit(); err != nil {
			t.Fatal(err)
		}
	}
}

func (e *encryptedTenant) on(t *testing.T) map[string]int {
	t.Helper()
	response, err := e.etcd.Get(t.Context(), secretsInEtcd, clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]int{}
	for _, kv := range response.Kvs {
		keys[encryptionkeys.Of(kv.GetValue())]++
	}
	return keys
}

func (e *encryptedTenant) sent() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	sent := e.requests
	e.requests = nil
	return sent
}

func (e *encryptedTenant) edit(t *testing.T, obj client.Object, change func()) {
	t.Helper()
	if err := e.stored.Get(t.Context(), client.ObjectKeyFromObject(obj), obj); err != nil {
		t.Fatal(err)
	}
	change()
	updated := obj.DeepCopyObject().(client.Object)
	if err := e.stored.Update(t.Context(), updated); err != nil {
		t.Fatal(err)
	}
	obj.SetResourceVersion(updated.GetResourceVersion())
	if err := client.IgnoreNotFound(e.stored.Status().Update(t.Context(), obj)); err != nil {
		t.Fatal(err)
	}
}

func (e *encryptedTenant) secret(t *testing.T) *corev1.Secret {
	t.Helper()
	secret := &corev1.Secret{}
	if err := e.stored.Get(t.Context(), client.ObjectKey{Namespace: e.key.Namespace, Name: e.key.Name + "-encryption-config"}, secret); err != nil {
		t.Fatal(err)
	}
	return secret
}

func (e *encryptedTenant) stores(t *testing.T, file []byte) {
	t.Helper()
	secret := e.secret(t)
	e.edit(t, secret, func() { secret.Data[lodiav1alpha1.EncryptionConfigKey] = file })
	e.mu.Lock()
	defer e.mu.Unlock()
	e.file = file
}

func (e *encryptedTenant) controlPlane(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := e.stored.Get(t.Context(), e.key, cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func (e *encryptedTenant) pass(t *testing.T) (lodiav1alpha1.EncryptionStatus, time.Duration) {
	t.Helper()
	result, err := e.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: e.key})
	if err != nil {
		t.Fatalf("the pass returned %v", err)
	}
	return e.controlPlane(t).Status.Encryption, result.RequeueAfter
}

func (e *encryptedTenant) passes(t *testing.T, whole time.Duration) lodiav1alpha1.EncryptionStatus {
	t.Helper()
	until := e.clock.Now().Add(whole)
	for {
		status, after := e.pass(t)
		if after <= 0 {
			t.Fatalf("the pass at %s does not come back", e.clock.Since(sampledAt))
		}
		if e.clock.Now().Add(after).After(until) {
			e.clock.SetTime(until)
			return status
		}
		e.clock.Step(after)
	}
}

func (e *encryptedTenant) at(version string) lodiav1alpha1.EncryptionStatus {
	return lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, Rewritten: version}
}

func TestAFileIsLoadedOnceEveryPodHasShownItAtEachQuestionForFiveMinutes(t *testing.T) {
	t.Parallel()
	const behind = "pod loading-apiserver-b on node node-b, which has not loaded the file yet"
	e := encrypted(t, "loading", testetcd.Config{}, encryptionFile(t, "key-1", "key-2"))
	says := func(waitsFor, when string) {
		t.Helper()
		if status, after := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{Complete: e.secret(t).ResourceVersion, WaitsFor: waitsFor}) || after != 10*time.Second {
			t.Fatalf("%s the status is %+v, and the next pass in %s, want its file complete and not loaded, waiting for %q, and 10s", when, status, after, waitsFor)
		}
	}
	version := e.secret(t).ResourceVersion
	anew := func(when string) {
		t.Helper()
		if status := e.passes(t, 5*time.Minute-time.Second); status != (lodiav1alpha1.EncryptionStatus{Complete: version}) {
			t.Fatalf("%s the status within five minutes is %+v, want %s complete and none loaded", when, status, version)
		}
	}
	e.shows["10.0.0.2"] = encryptionFile(t, "key-1")
	says(behind, "with a pod that shows another file")
	delete(e.shows, "10.0.0.2")
	anew("from then on")
	e.silent["10.0.0.2"] = true
	says("pod loading-apiserver-b on node node-b, which does not say what file it has: dial 10.0.0.2:6443: no route to host", "with a pod that does not answer")
	delete(e.silent, "10.0.0.2")
	anew("after a pod without an answer")

	b, old := e.pod("b", ""), e.pod("old", "10.0.0.9")
	b.Finalizers = []string{"test/held"}
	e.edit(t, b, func() { b.Status.PodIP, b.Finalizers = "", []string{"test/held"} })
	says("pod loading-apiserver-b on node node-b, which does not say what file it has: it has no address yet", "with a pod that is new")
	e.edit(t, b, func() { b.Status.PodIP = "10.0.0.2" })
	if err := e.stored.Delete(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	e.shows["10.0.0.2"] = encryptionFile(t, "key-1")
	says(behind, "with a pod that is being deleted")
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		e.edit(t, b, func() { b.Status.Phase = phase })
		says("", "with a pod that has "+string(phase))
	}
	old.Spec.NodeName = ""
	if err := e.stored.Create(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	e.silent["10.0.0.9"] = true
	anew("beside a pod without a node")

	a := e.pod("a", "")
	e.edit(t, a, func() { a.Status.Phase = corev1.PodFailed })
	says("a pod of the API server", "without a pod")
	e.edit(t, a, func() { a.Status.Phase = corev1.PodRunning })
	anew("after a time without a pod")
	if status := e.passes(t, 11*time.Second); status != e.at(version) {
		t.Fatalf("after five minutes the status is %+v, want %s loaded and rewritten", status, version)
	}
	e.stores(t, encryptionFile(t, "key-2", "key-1"))
	says("", "after another write of the Secret")
}

func TestATenantAtRestIsAskedNothingButTheLookOfTheDay(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "resting", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a")
	settled := e.at(e.secret(t).ResourceVersion)
	rests := func(looks int, whole time.Duration, who string) {
		t.Helper()
		e.looks, e.lists, _ = 0, 0, e.sent()
		if status := e.passes(t, whole); status != settled || e.looks != looks || e.lists != 0 || len(e.requests) != 0 {
			t.Errorf("within %s %s reports %+v after %d looks, %d lists of the pods and the requests %v, want %+v after %d and nothing else", whole, who, status, e.looks, e.lists, e.requests, settled, looks)
		}
	}
	if status := e.passes(t, 6*time.Minute); status != settled || e.looks != 2 {
		t.Fatalf("after five minutes the status is %+v and etcd was looked at %d times, want %+v and twice", status, e.looks, settled)
	}
	rests(3, 72*time.Hour, "the replica")
	e.r = &datastore.EncryptionReconciler{Client: e.r.Client, Reader: e.r.Reader, Secrets: e.r.Secrets, EtcdClient: e.r.EtcdClient, Clock: e.clock, Timeout: e.r.Timeout, Dial: e.r.Dial}
	rests(2, 6*time.Minute, "another replica")
	rests(1, 24*time.Hour, "that one")
}

func TestAKeyThatTheFileLacksIsToldAtOnceAndLookedForEveryFiveMinutes(t *testing.T) {
	t.Parallel()
	good := encryptionFile(t, "key-3", "key-1")
	e := encrypted(t, "lacking", testetcd.Config{}, good)
	e.put(t, "key-3", "web/a")
	e.put(t, "key-1", "web/b")
	e.passes(t, 6*time.Minute)
	e.stores(t, encryptionFile(t, "key-1"))
	lacks := lodiav1alpha1.EncryptionStatus{MissingKey: "key-3"}
	if status, _ := e.pass(t); status != lacks {
		t.Fatalf("the first pass over an old file reports %+v, want %+v", status, lacks)
	}
	dial := e.r.EtcdClient
	e.r.EtcdClient = func(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod) (*clientv3.Client, error) {
		c, err := dial(ctx, cp, set, pod)
		return c, errors.Join(err, c.Close())
	}
	e.stores(t, encryptionFile(t, "key-1"))
	if status, _ := e.pass(t); status != lacks {
		t.Errorf("over another file, before etcd answers, the status is %+v, want %+v still", status, lacks)
	}
	e.r.EtcdClient = dial
	e.pass(t)
	e.looks = 0
	if status := e.passes(t, time.Hour); status != lacks || e.looks != 12 {
		t.Errorf("after an hour the status is %+v and etcd was looked at %d times, want %+v and every five minutes", status, e.looks, lacks)
	}
	if on := e.on(t); on["key-3"] != 2 {
		t.Errorf("with a key missing the values are on %v, want nothing written", on)
	}
	e.shows["10.0.0.2"] = good
	lacks.WaitsFor = "pod lacking-apiserver-b on node node-b, which has not loaded the file yet"
	for range 60 {
		if status, _ := e.pass(t); status != lacks {
			t.Fatalf("%d looks after a pod showed another file the status is %+v, want %+v", e.looks-12, status, lacks)
		}
		e.clock.Step(10 * time.Second)
	}
	delete(e.shows, "10.0.0.2")
	e.stores(t, good)
	if status, _ := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{Complete: e.secret(t).ResourceVersion}) {
		t.Errorf("the first pass over the good copy reports %+v, want it complete", status)
	}
	if status := e.passes(t, 6*time.Minute); status != e.at(e.secret(t).ResourceVersion) || e.on(t)["key-3"] != 2 {
		t.Errorf("behind the good copy the status is %+v and the values are on %v, want all on key-3", status, e.on(t))
	}

	e.put(t, "key-9", "web/c")
	if status := e.passes(t, 24*time.Hour); status != (lodiav1alpha1.EncryptionStatus{MissingKey: "key-9"}) {
		t.Errorf("a day after a value on a key of another file the status is %+v, want key-9 missing and nothing loaded", status)
	}
	if _, err := e.etcd.Delete(t.Context(), secretsInEtcd+"web/c"); err != nil {
		t.Fatal(err)
	}
	if status := e.passes(t, 6*time.Minute); status != e.at(e.secret(t).ResourceVersion) {
		t.Errorf("once that value is deleted the status is %+v, want the file loaded and rewritten", status)
	}
}

func TestAKeyThatOnlyACopyOfTheFileLacksIsNotTold(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "behind", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-2", "web/a")
	copied := e.secret(t)
	e.stores(t, encryptionFile(t, "key-2", "key-1"))
	e.r.Secrets = interceptor.NewClient(e.stored, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if secret, ok := obj.(*corev1.Secret); ok && key.Name == copied.Name {
			copied.DeepCopyInto(secret)
			return nil
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	if status, after := e.pass(t); status.MissingKey != "" || after != 10*time.Second {
		t.Errorf("over a copy that is behind the status is %+v and the next pass in %s, want no key missing and 10s", status, after)
	}
}

func TestAnOldFileIsToldOfWhereNoAPIServerStartsWithIt(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "down", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-2", "web/a")
	e.put(t, "key-1", "web/b")
	answers := func(answers metav1.ConditionStatus) {
		t.Helper()
		cp := e.controlPlane(t)
		e.edit(t, cp, func() { cp.Status.Conditions[1].Status = answers })
	}
	answers(metav1.ConditionFalse)
	lacks := lodiav1alpha1.EncryptionStatus{MissingKey: "key-2"}
	if status, after := e.pass(t); status != lacks || after != 5*time.Minute {
		t.Fatalf("over an old file the status is %+v, and the next pass in %s, want %+v and 5m", status, after, lacks)
	}
	good := encryptionFile(t, "key-2", "key-1")
	e.stores(t, good)
	for range 20 {
		e.pass(t)
		e.clock.Step(30 * time.Second)
	}
	if status := e.passes(t, 48*time.Hour); status != (lodiav1alpha1.EncryptionStatus{Complete: e.secret(t).ResourceVersion}) || e.lists != 0 {
		t.Errorf("over the good copy the status is %+v after %d lists of the pods, want it complete and not loaded, and no list", status, e.lists)
	}
	answers(metav1.ConditionTrue)
	version := e.loads(t, good)
	answers(metav1.ConditionFalse)
	if status, _ := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version}) || len(e.requests) != 0 {
		t.Errorf("with a value left to write the status is %+v and the tenant got %v, want no request", status, e.requests)
	}
}

func TestAnotherVersionOfTheFileIsLookedAtByItsOwnEvent(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "watched", "")
	create(t, cp)
	runsEtcd(t, k8s, cp, spaceQuota)
	create(t, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "watched-encryption-config", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}},
		Data:       map[string][]byte{lodiav1alpha1.EncryptionConfigKey: encryptionFile(t, "key-1")},
	})
	buildertest.SetCondition(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionTrue, "Example", "set by the test")
	endpoint := testetcd.Start(t, testetcd.Config{}).ClientURL
	runIn(t, ns, func(mgr ctrl.Manager) error {
		return (&datastore.EncryptionReconciler{
			Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Secrets: mgr.GetAPIReader(), Clock: clock.RealClock{}, Timeout: 5 * time.Second,
			EtcdClient: func(ctx context.Context, _ string, _ *appsv1.StatefulSet, _ *corev1.Pod) (*clientv3.Client, error) {
				return engine.Connect(ctx, endpoint, nil)
			},
		}).SetupWithManager(mgr, 1)
	})
	for range 2 {
		written := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "watched-encryption-config"}, written); err != nil {
			t.Fatal(err)
		}
		metav1.SetMetaDataAnnotation(&written.ObjectMeta, "example.com/after", written.ResourceVersion)
		if err := k8s.Update(t.Context(), written); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error {
			if status := getControlPlane(t, ns, cp.Name).Status.Encryption; status.Complete != written.ResourceVersion {
				return fmt.Errorf("the status is %+v, want the file of version %s complete", status, written.ResourceVersion)
			}
			return nil
		})
	}
}

func numbered(namespace string, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%s/%05d", namespace, i)
	}
	return names
}

func tenantAnswer(code int32, message string) metav1.Status {
	return metav1.Status{Status: metav1.StatusFailure, Code: code, Message: message}
}

func (e *encryptedTenant) loads(t *testing.T, file []byte) string {
	t.Helper()
	e.stores(t, file)
	version := e.secret(t).ResourceVersion
	for range 40 {
		status, after := e.pass(t)
		if status.Loaded == version {
			_ = e.sent()
			return version
		}
		e.clock.Step(after)
	}
	t.Fatal("the file is not loaded")
	return ""
}

func TestWhatIsNotOnTheFirstKeyIsWrittenAgain(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "rewriting", testetcd.Config{}, encryptionFile(t, "key-1", "identity"))
	e.put(t, "key-1", "web/a", "web/gone")
	e.put(t, "identity", "db/plain")
	e.put(t, "key-2", "db/done")
	e.refuses["web/gone"] = tenantAnswer(http.StatusNotFound, apierrors.NewNotFound(corev1.Resource("secrets"), "gone").Error())
	version := e.loads(t, encryptionFile(t, "key-2", "key-1", "identity"))
	if status := e.controlPlane(t).Status.Encryption; status.Rewritten != "" {
		t.Fatalf("before the values are written the status is %+v, want none rewritten", status)
	}
	if _, err := e.etcd.Delete(t.Context(), secretsInEtcd+"web/gone"); err != nil {
		t.Fatal(err)
	}
	status, _ := e.pass(t)
	sent := e.sent()
	if want := []string{"PATCH example.com/api/v1/namespaces/db/secrets/plain", "PATCH example.com/api/v1/namespaces/web/secrets/a", "PATCH example.com/api/v1/namespaces/web/secrets/gone"}; !slices.Equal(sent, want) {
		t.Errorf("the tenant got %v, want %v", sent, want)
	}
	if on := e.on(t); status != e.at(version) || on["key-2"] != 3 || len(on) != 1 {
		t.Errorf("the status is %+v and the values are on %v, want %s rewritten and all on key-2", status, on, version)
	}
}

func TestARefusedSecretIsNamedAndTriedAgainOnceAMinuteWhileTheRestGoesOn(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "refusing", testetcd.Config{}, encryptionFile(t, "key-1"))
	held := numbered("held", 12)
	e.put(t, "key-1", held...)
	e.put(t, "key-1", "web/a", "zone/lost")
	for _, name := range held {
		e.refuses[name] = tenantAnswer(http.StatusForbidden, `admission webhook "keep.example.com" denied the request: the password is hunter2`)
	}
	e.refuses["zone/lost"] = tenantAnswer(http.StatusNotFound, apierrors.NewNotFound(corev1.Resource("namespaces"), "zone").Error())
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	waits := func(patches int, waitsFor string, next time.Duration, when string) {
		t.Helper()
		status, after := e.pass(t)
		if sent := e.sent(); len(sent) != patches || status != (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: waitsFor}) || after != next {
			t.Fatalf("%s the tenant got %d requests, the status is %+v and the next pass comes in %s, want %d, %q and %s", when, len(sent), status, after, patches, waitsFor, next)
		}
		e.clock.Step(after)
	}
	const named = `Secret held/00000, which is refused by the tenant's API server: admission webhook "keep.example.com" denied the request`
	waits(14, named, time.Minute, "in the first pass")
	if on := e.on(t); on["key-2"] != 1 {
		t.Errorf("behind the refusals the values are on %v, want web/a on key-2", on)
	}
	waits(13, named, time.Minute, "after a minute")
	for _, name := range held {
		delete(e.refuses, name)
	}
	waits(13, "Secret zone/lost, whose Namespace is gone: delete the Secret or create the Namespace again", time.Minute, "once the webhook admits them")
	delete(e.refuses, "zone/lost")
	if status := e.passes(t, 2*time.Minute); status != e.at(version) {
		t.Errorf("once nothing is refused the status is %+v, want %s rewritten", status, version)
	}
}

func TestASecretWhoseWriteGetsNoAnswerIsNamedAndHoldsUpNoOther(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "unanswered", testetcd.Config{}, encryptionFile(t, "key-1"))
	e.put(t, "key-1", "web/a", "web/b", "web/c")
	e.meets = func(r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, "/a") {
			panic(http.ErrAbortHandler)
		}
		return false
	}
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	status, _ := e.pass(t)
	want := lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "Secret web/a, for which the tenant's API server gives no answer: the connection was closed"}
	if on := e.on(t); status != want || on["key-2"] != 2 {
		t.Errorf("beside a Secret whose write gets no answer the status is %+v and the values are on %v, want %+v and the two others on key-2", status, on, want)
	}
	e.meets = nil
	if status := e.passes(t, 2*time.Minute); status != e.at(version) {
		t.Errorf("once it gets one the status is %+v, want %s rewritten", status, version)
	}
}

func TestNoMoreIsWrittenAgainThanTheQuotaAllows(t *testing.T) {
	t.Parallel()
	const quota = 16 << 20
	e := encrypted(t, "bounded", testetcd.Config{QuotaBackendBytes: quota}, encryptionFile(t, "key-1"))
	e.size = 4 << 10
	names := numbered("web", 2_000)
	e.put(t, "key-1", names...)
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	used := func() int64 {
		status, err := e.etcd.Status(t.Context(), e.endpoint)
		if err != nil {
			t.Fatal(err)
		}
		return status.DbSizeInUse
	}
	before := used()
	status, _ := e.pass(t)
	if written := e.on(t)["key-2"]; status != (lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "room in etcd, which is at nine tenths of its quota"}) || written == 0 || before+int64(written*e.size) > quota/10*9 {
		t.Fatalf("with %d bytes in use of %d a pass wrote %d values of %d bytes again and reports %+v, want some, none past nine tenths, and the wait", before, quota, written, e.size, status)
	}
	for range 100 {
		response, err := e.etcd.Get(t.Context(), "/")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = e.etcd.Compact(t.Context(), response.Header.GetRevision(), clientv3.WithCompactPhysical())
		if status, _ = e.pass(t); status == e.at(version) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if status != e.at(version) || e.on(t)["key-2"] != len(names) {
		t.Errorf("once etcd has room again the status is %+v and the values are on %v, want all on key-2", status, e.on(t))
	}
}

func TestARefusedSecretTakesNoRoomFromTheOthers(t *testing.T) {
	t.Parallel()
	const quota = 16 << 20
	e := encrypted(t, "roomy", testetcd.Config{QuotaBackendBytes: quota}, encryptionFile(t, "key-1"))
	e.size = 1 << 20
	for _, name := range numbered("held", 8) {
		e.put(t, "key-1", name)
		e.refuses[name] = tenantAnswer(http.StatusForbidden, "no")
	}
	e.put(t, "key-1", "web/a")
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	want := lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "Secret held/00000, which is refused by the tenant's API server: no"}
	if status, _ := e.pass(t); status != want || e.on(t)["key-2"] != 1 {
		t.Errorf("behind eight refused Secrets of 1 MiB in an etcd of 16 the status is %+v and the values are on %v, want %+v and one on key-2", status, e.on(t), want)
	}
}

func TestMoreNamesThanTheListTakesGoInPartsPastOneThatIsRefused(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "many", testetcd.Config{QuotaBackendBytes: 256 << 20}, encryptionFile(t, "key-1"))
	names := numbered("web", 10_020)
	e.put(t, "key-1", names...)
	e.refuses[names[0]] = tenantAnswer(http.StatusForbidden, "no")
	version := e.loads(t, encryptionFile(t, "key-2", "key-1"))
	for i, want := range []int{10_000, 21} {
		_, after := e.pass(t)
		if sent := e.sent(); len(sent) != want || after != time.Minute {
			t.Fatalf("pass %d, with one that is refused, sent the tenant %d requests and the next comes in %s, want %d and 1m0s", i+1, len(sent), after, want)
		}
		e.clock.Step(after)
	}
	if on := e.on(t); on["key-1"] != 1 {
		t.Errorf("beside one that is refused the values are on %v, want all others on key-2", on)
	}
	e.refuses = nil
	if status := e.passes(t, 2*time.Minute); status != e.at(version) {
		t.Errorf("once it is taken the status is %+v, want %s rewritten", status, version)
	}
}

func TestATenantThatIsPausedDeletedOrWithoutItsEtcdIsAskedNothing(t *testing.T) {
	t.Parallel()
	e := encrypted(t, "still", testetcd.Config{}, encryptionFile(t, "key-1"))
	for name, change := range map[string]func(*lodiav1alpha1.ControlPlane){
		"that is paused":   func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) },
		"without its etcd": func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Conditions[0].Status = metav1.ConditionFalse },
		"that is being deleted": func(cp *lodiav1alpha1.ControlPlane) {
			cp.DeletionTimestamp, cp.Finalizers = new(metav1.NewTime(sampledAt)), []string{"test/held"}
		},
	} {
		cp := e.controlPlane(t)
		change(cp)
		e.r.Client = interceptor.NewClient(e.stored, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if shown, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				cp.DeepCopyInto(shown)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		if status, after := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{}) || after != 0 || e.looks+e.lists+len(e.requests) != 0 {
			t.Errorf("a tenant %s has the status %+v after %d looks, %d lists and the requests %v, want nothing", name, status, e.looks, e.lists, e.requests)
		}
	}
	e.r.Client = e.stored
	cp := e.controlPlane(t)
	e.edit(t, cp, func() { cp.Status.Target = &lodiav1alpha1.Target{OperatorRevision: "another"} })
	if status := e.passes(t, 6*time.Minute); status != e.at(e.secret(t).ResourceVersion) {
		t.Errorf("a tenant that waits for a release has the status %+v, want its file followed", status)
	}
}

func TestALookGoesToTheFirstMemberThatServesAndElseTheLogSaysWhyThereIsNone(t *testing.T) {
	t.Parallel()
	edited := func(edit func(*appsv1.StatefulSet)) func(*testing.T, *encryptedTenant, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, e *encryptedTenant, cp *lodiav1alpha1.ControlPlane) {
			set := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "chosen-etcd"}}
			e.edit(t, set, func() { edit(set) })
		}
	}
	for name, c := range map[string]struct {
		has          func(*testing.T, *encryptedTenant, *lodiav1alpha1.ControlPlane)
		dialled, log string
	}{
		"with a member down": {func(t *testing.T, e *encryptedTenant, cp *lodiav1alpha1.ControlPlane) {
			cp.Spec.HighAvailability.FailureTolerance = "Node"
			runsEtcd(t, e.stored, cp, spaceQuota)
			runsEtcd(t, e.stored, cp, spaceQuota, etcdtest.Down(0))
		}, "chosen chosen-etcd-1", ""},
		"without a quorum": {func(t *testing.T, e *encryptedTenant, cp *lodiav1alpha1.ControlPlane) {
			runsEtcd(t, e.stored, cp, spaceQuota, etcdtest.QuorumLost())
		}, "", "no member of StatefulSet chosen-etcd serves"},
		"of another ControlPlane":    {edited(func(set *appsv1.StatefulSet) { set.OwnerReferences[0].UID = "another" }), "", "the ControlPlane has no StatefulSet chosen-etcd of its own"},
		"with a record of no member": {edited(func(set *appsv1.StatefulSet) { set.Annotations[lodiav1alpha1.EtcdSaysAnnotation] = "{}" }), "", lodiav1alpha1.EtcdSaysAnnotation},
	} {
		e := encrypted(t, "chosen", testetcd.Config{}, encryptionFile(t, "key-1"))
		dialled, dial := "", e.r.EtcdClient
		e.r.EtcdClient = func(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod) (*clientv3.Client, error) {
			dialled = cp + " " + pod.Name
			return dial(ctx, cp, set, pod)
		}
		c.has(t, e, e.controlPlane(t))
		var log string
		ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { log += args }, funcr.Options{}))
		if _, err := e.r.Reconcile(ctx, ctrl.Request{NamespacedName: e.key}); err != nil {
			t.Fatal(err)
		}
		if status := e.controlPlane(t).Status.Encryption; dialled != c.dialled || (status.Complete != "") != (c.dialled != "") {
			t.Errorf("over the etcd %s a look goes to %q and the status is %+v, want %q", name, dialled, status, c.dialled)
		}
		if (log != "") != (c.log != "") || !strings.Contains(log, c.log) {
			t.Errorf("over the etcd %s the log is %q, want %q", name, log, c.log)
		}
	}
}

func TestTheFileIsFollowedAndEachSecretWrittenAgainUnderATenantAPIServer(t *testing.T) {
	t.Parallel()
	const kept, gone = "kept", "gone"
	file, endpoint := filepath.Join(t.TempDir(), "config.yaml"), testetcd.Start(t, testetcd.Config{}).ClientURL
	writes := func(names ...string) []byte {
		t.Helper()
		config := encryptionFile(t, names...)
		if err := os.WriteFile(file, config, 0o600); err != nil {
			t.Fatal(err)
		}
		return config
	}
	starts := func() (*envtest.Environment, client.Client) {
		t.Helper()
		env := &envtest.Environment{UseExistingCluster: new(false)}
		env.ControlPlane.GetAPIServer().Configure().Set("etcd-servers", endpoint).Set("encryption-provider-config", file).Set("encryption-provider-config-automatic-reload", "true")
		cfg, err := env.Start()
		t.Cleanup(func() { _ = env.Stop() })
		if err != nil {
			t.Fatal(err)
		}
		c, err := client.New(cfg, client.Options{})
		if err != nil {
			t.Fatal(err)
		}
		return env, c
	}
	create := func(c client.Client, obj client.Object) {
		t.Helper()
		if err := c.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	secret := func(namespace, name string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Data: map[string][]byte{"password": []byte("of " + name)}}
	}
	var secrets []*corev1.Secret
	for _, names := range [][]string{{"identity", "key-aes1", "key-2"}, {"key-aes1", "key-2", "identity"}} {
		writes(names...)
		env, c := starts()
		secrets = append(secrets, secret(metav1.NamespaceDefault, names[0]))
		create(c, secrets[len(secrets)-1].DeepCopy())
		if err := env.Stop(); err != nil {
			t.Fatal(err)
		}
	}
	old := writes("key-2", "key-aes1", "identity")
	env, c := starts()
	for _, name := range []string{kept, gone} {
		secrets = append(secrets, secret(name, name))
		create(c, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
		create(c, secrets[len(secrets)-1].DeepCopy())
	}
	webhook := testenv.RefusingWebhook(testenv.Denying(t, http.StatusForbidden), admissionregistrationv1.RuleWithOperations{
		Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
		Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"}},
	}, &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: kept}})
	create(c, webhook)
	testenv.EventuallyWithin(t, 30*time.Second, func() error {
		if err := c.Update(t.Context(), secret(kept, kept), client.DryRunAll); !apierrors.IsForbidden(err) {
			return fmt.Errorf("an update of Secret %s was answered with %w, want the webhook's refusal", kept, err)
		}
		return nil
	})

	user, err := env.AddUser(envtest.User{Name: "lodia", Groups: []string{user.SystemPrivilegedGroup}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	e := &encryptedTenant{}
	e.begins(t, "served", endpoint, 0, old, kubeconfig, env.ControlPlane.APIServer.HostPort())
	if on, want := e.on(t), map[string]int{"identity": 1, "key-aes1": 1, "key-2": 2}; !maps.Equal(on, want) {
		t.Fatalf("the values in etcd are on %v, want %v", on, want)
	}
	if _, err := e.etcd.Delete(t.Context(), "/registry/namespaces/"+gone); err != nil {
		t.Fatal(err)
	}
	if status, _ := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{Complete: e.secret(t).ResourceVersion}) {
		t.Fatalf("over the file that the API server started with the status is %+v, want it shown", status)
	}
	e.stores(t, writes("key-3", "key-2", "key-aes1", "identity"))
	version := e.secret(t).ResourceVersion
	if status, _ := e.pass(t); status.WaitsFor != "pod served-apiserver-a on node node-a, which has not loaded the file yet" {
		t.Fatalf("before the API server reads the new file the status is %+v, want its pod waited for", status)
	}
	testenv.EventuallyWithin(t, 2*time.Minute, func() error {
		if status, _ := e.pass(t); status != (lodiav1alpha1.EncryptionStatus{Complete: version}) {
			return fmt.Errorf("the status is %+v, want the new file shown", status)
		}
		return nil
	})

	holds := func(status lodiav1alpha1.EncryptionStatus, on map[string]int, when string) {
		t.Helper()
		if got := e.passes(t, 8*time.Minute); got != status || !maps.Equal(e.on(t), on) {
			t.Fatalf("%s the status is %+v and the values are on %v, want %+v and %v", when, got, e.on(t), status, on)
		}
	}
	holds(lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: "Secret gone/gone, whose Namespace is gone: delete the Secret or create the Namespace again"}, map[string]int{"key-2": 2, "key-3": 2}, "with a webhook and without a Namespace")
	create(c, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: gone}})
	holds(lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: `Secret kept/kept, which is refused by the tenant's API server: admission webhook "` + testenv.Webhook + `" denied the request`}, map[string]int{"key-2": 1, "key-3": 3}, "with a webhook")
	if err := c.Delete(t.Context(), webhook); err != nil {
		t.Fatal(err)
	}
	holds(e.at(version), map[string]int{"key-3": 4}, "once nothing refuses it")
	for _, want := range secrets {
		got := &corev1.Secret{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(want), got); err != nil || !reflect.DeepEqual(got.Data, want.Data) {
			t.Errorf("Secret %s/%s holds %q, %v, want %q", want.Namespace, want.Name, got.Data, err, want.Data)
		}
	}
}
