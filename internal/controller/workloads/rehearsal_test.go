// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/secretcache"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/versions"
)

const (
	operatorNamespace = "lodia-system"
	copyIP            = "10.99.0.1"
	rehearsedFrom     = "v1.37.6"
	unknownGate       = `E1119 21:04:24.723547       1 run.go:72] "command failed" err="unrecognized feature gate: APIServerTracing"`
)

var quotedGate = strings.Join(strings.Fields(unknownGate), " ")

type offsetClock struct{ offset atomic.Int64 }

func (c *offsetClock) Now() time.Time { return time.Now().Add(time.Duration(c.offset.Load())) }

func (c *offsetClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

type copyServer struct {
	cfg   *rest.Config
	admin client.Client
	etcd  string
}

type stage struct {
	*httptest.Server
	tenantProxy   *httptest.Server
	tenantAddress string
	copy          *copyServer
	clock         offsetClock
	mgr           ctrl.Manager
	secrets       *secretcache.Reader
	recorded      func() (*consistency.Record, client.Client, client.Reader)
	namespaces    []string
	taken         int
	refuse        atomic.Bool
	refused       atomic.Int32
	mu            sync.Mutex
	paths         []string
	faults        map[string]*fault
	delays        map[string]*delays
}

type delays struct {
	each    []time.Duration
	queries []string
}

type fault struct {
	code, left int
	cut        bool
	served     atomic.Int32
}

var (
	sharedCopy   *copyServer
	serving      tls.Certificate
	managerRole  *rest.Config
	testenvAdmin *rest.Config
	apis         client.Client
)

func startCopies(env *testenv.Env) error {
	testenvAdmin = env.Admin()
	var err error
	if apis, err = client.New(testenvAdmin, client.Options{Scheme: copyScheme()}); err != nil {
		return err
	}
	if serving, err = tls.LoadX509KeyPair(env.ServingCertificate()); err != nil {
		return err
	}
	second := env.StartSecond()
	sharedCopy, err = newCopyServer(second, env.SecondEtcd())
	return err
}

func copyScheme() *runtime.Scheme {
	return testenv.Scheme(apiextensionsv1.AddToScheme, apiregistrationv1.AddToScheme)
}

func newCopyServer(cfg *rest.Config, etcd string) (*copyServer, error) {
	admin, err := client.New(cfg, client.Options{Scheme: copyScheme()})
	if err != nil {
		return nil, err
	}
	return &copyServer{cfg: cfg, admin: admin, etcd: etcd}, copyCRDs(apis, admin)
}

func copyOfItsOwn(t *testing.T) *copyServer {
	t.Helper()
	env := testenv.APIServer(t)
	cfg, err := env.Start()
	t.Cleanup(func() { _ = env.Stop() })
	if err != nil {
		t.Fatal(err)
	}
	c, err := newCopyServer(cfg, env.ControlPlane.Etcd.URL.String())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func onStage(t *testing.T, more ...string) *stage {
	t.Helper()
	return stageOver(t, sharedCopy, more...)
}

func stageOver(t *testing.T, over *copyServer, more ...string) *stage {
	t.Helper()
	s := &stage{copy: over, faults: map[string]*fault{}, delays: map[string]*delays{}, namespaces: []string{namespace(t), namespace(t), namespace(t)}}
	options, err := operator.Cache(true, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	options.NewInformer = testenv.Within(slices.Concat(s.namespaces, more)...)
	options.ReaderFailOnMissingInformer = true
	s.mgr, err = ctrl.NewManager(managerRole, ctrl.Options{
		Scheme: operator.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"}, Cache: options, Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.secrets = secretcache.New(s.mgr.GetCache(), s.mgr.GetAPIReader())
	if s.recorded, err = testenv.Records(s.mgr, operator.Served{GatewayAPI: true, BackendTrafficPolicy: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.startedRehearsal().SetupWithManager(s.mgr, 2); err != nil {
		t.Fatal(err)
	}
	s.openProxies(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	if !s.mgr.GetCache().WaitForCacheSync(t.Context()) {
		t.Fatal("the cache of the rehearsal's manager did not sync")
	}
	return s
}

func (s *stage) openProxies(t *testing.T) {
	t.Helper()
	proxyTo := func(cfg *rest.Config) (proxy *httputil.ReverseProxy, address string) {
		target, err := url.Parse(cfg.Host)
		if err != nil {
			t.Fatal(err)
		}
		proxy = httputil.NewSingleHostReverseProxy(target)
		if proxy.Transport, err = rest.TransportFor(cfg); err != nil {
			t.Fatal(err)
		}
		return proxy, target.Host
	}
	started := func(handler http.HandlerFunc) *httptest.Server {
		server := httptest.NewUnstartedServer(handler)
		server.TLS = &tls.Config{Certificates: []tls.Certificate{serving}, MinVersion: tls.VersionTLS12}
		server.StartTLS()
		t.Cleanup(server.Close)
		return server
	}
	toCopy, _ := proxyTo(s.copy.cfg)
	toTenant, tenantAddress := proxyTo(testenvAdmin)
	s.tenantAddress = tenantAddress
	s.Server = started(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.paths = append(s.paths, r.URL.Path)
		var wait time.Duration
		if d := s.delays[r.URL.Path]; d != nil {
			d.queries = append(d.queries, r.URL.RawQuery)
			if len(d.each) > 0 {
				wait, d.each = d.each[0], d.each[1:]
			}
		}
		s.mu.Unlock()
		select {
		case <-time.After(wait):
		case <-r.Context().Done():
			return
		}
		if !s.fail("copy", w, r) {
			toCopy.ServeHTTP(w, r)
		}
	})
	s.tenantProxy = started(func(w http.ResponseWriter, r *http.Request) {
		if !s.fail("tenant", w, r) {
			toTenant.ServeHTTP(w, r)
		}
	})
}

func (s *stage) newRehearsal() *workloads.RehearsalReconciler {
	return &workloads.RehearsalReconciler{
		Client: s.mgr.GetClient(), Reader: ownPods{s.mgr.GetAPIReader(), s.namespaces}, Secrets: s.secrets, Clock: &s.clock, SignerImage: signerImage,
		Network: network, Resources: resources, Druid: &etcddruid.Engine{}, OperatorNamespace: operatorNamespace, MaxConcurrent: 1, Timeout: 5 * time.Second, Dial: s.dial,
	}
}

func (s *stage) startedRehearsal() *workloads.RehearsalReconciler {
	r := s.newRehearsal()
	r.Record, r.Client, r.Reader = s.recorded()
	r.Reader = ownPods{r.Reader, s.namespaces}
	return r
}

type ownPods struct {
	client.Reader
	namespaces []string
}

func (r ownPods) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := r.Reader.List(ctx, list, opts...)
	if pods, ok := list.(*corev1.PodList); ok {
		pods.Items = slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool { return !slices.Contains(r.namespaces, pod.Namespace) })
	}
	return err
}

func (s *stage) unpaused() client.WithWatch {
	return interceptor.NewClient(unpaused(), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return ownPods{c, s.namespaces}.List(ctx, list, opts...)
		},
	})
}

func (s *stage) namespace(t *testing.T) string {
	t.Helper()
	if s.taken == len(s.namespaces) {
		t.Fatalf("the rehearsal's cache holds %d namespaces, and the test asks for another", s.taken)
	}
	s.taken++
	return s.namespaces[s.taken-1]
}

func (s *stage) inject(side, path string, code, times int) *fault {
	return s.add(side, path, &fault{code: code, left: times})
}

func (s *stage) cut(side, path string, times int) *fault {
	return s.add(side, path, &fault{code: http.StatusOK, left: times, cut: true})
}

func (s *stage) add(side, path string, f *fault) *fault {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults[side+" "+path] = f
	return f
}

func (s *stage) slow(path string, each ...time.Duration) *delays {
	d := &delays{each: each}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delays[path] = d
	return d
}

func (s *stage) queries(d *delays) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(d.queries)
}

func (s *stage) fail(side string, w http.ResponseWriter, r *http.Request) bool {
	s.mu.Lock()
	f := s.faults[side+" "+r.URL.Path]
	answer := f != nil && f.left != 0
	if answer && f.left > 0 {
		f.left--
	}
	s.mu.Unlock()
	if !answer {
		return false
	}
	f.served.Add(1)
	if f.cut {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{},"columnDefinitions":[],"rows":[`))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	reason := map[int]string{http.StatusTooManyRequests: "TooManyRequests", http.StatusServiceUnavailable: "ServiceUnavailable"}[f.code]
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(f.code)
	_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"injected","reason":%q,"code":%d}`, reason, f.code)
	return true
}

func (s *stage) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if address == net.JoinHostPort(copyIP, "6443") {
		if s.refuse.Load() {
			s.refused.Add(1)
			return nil, errors.New("connection refused")
		}
		address = s.Listener.Addr().String()
	} else if address == s.tenantAddress {
		address = s.tenantProxy.Listener.Addr().String()
	}
	return (&net.Dialer{}).DialContext(ctx, network, address)
}

func (s *stage) read() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.paths)
}

func copyCRDs(tenant, copyAdmin client.Client) error {
	ctx := context.Background()
	list := &apiextensionsv1.CustomResourceDefinitionList{}
	if err := tenant.List(ctx, list); err != nil {
		return err
	}
	for _, crd := range list.Items {
		if err := copyAdmin.Create(ctx, &apiextensionsv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: crd.Name, Annotations: crd.Annotations}, Spec: crd.Spec}); err != nil {
			return err
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for _, crd := range list.Items {
		for {
			served := &apiextensionsv1.CustomResourceDefinition{}
			if err := copyAdmin.Get(ctx, client.ObjectKey{Name: crd.Name}, served); err != nil {
				return err
			}
			if slices.ContainsFunc(served.Status.Conditions, func(c apiextensionsv1.CustomResourceDefinitionCondition) bool {
				return c.Type == apiextensionsv1.Established && c.Status == apiextensionsv1.ConditionTrue
			}) {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("CRD %s is not established in the copy", crd.Name)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	return nil
}

func (s *stage) rehearsing(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := s.controlPlaneForRehearsal(t)
	startRehearsal(t, cp)
	return cp
}

func (s *stage) controlPlaneForRehearsal(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return readyForRehearsal(t, apart(t, s.namespace(t)))
}

const unbuilt = "test/unbuilt"

func apart(t *testing.T, ns string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return createWith(t, metav1.ObjectMeta{Namespace: ns, Annotations: map[string]string{unbuilt: "true"}}, loadBalancer())
}

func runsAt(t *testing.T, cp *lodiav1alpha1.ControlPlane, target string) {
	t.Helper()
	applyStatus(t, cp, "test/target", map[string]any{"target": map[string]any{"version": target}})
}

func rehearse(t *testing.T, r *workloads.RehearsalReconciler, cp *lodiav1alpha1.ControlPlane) (result ctrl.Result, err error) {
	t.Helper()
	testenv.Eventually(t, func() error {
		result, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err == nil && result.RequeueAfter == consistency.Stale {
			return errors.New("another write came before the pass's")
		}
		return nil
	})
	return result, err
}

func (s *stage) expectLookAgainWithin(t *testing.T, cp *lodiav1alpha1.ControlPlane, most time.Duration) {
	t.Helper()
	if result, err := rehearse(t, s.startedRehearsal(), cp); err != nil || result.RequeueAfter <= 0 || result.RequeueAfter > most {
		t.Errorf("a pass over the copy ends with %v and waits %s, want a look again within %s", err, result.RequeueAfter, most)
	}
}

func readyForRehearsal(t *testing.T, cp *lodiav1alpha1.ControlPlane, class ...*lodiav1alpha1.DatastoreClass) *lodiav1alpha1.ControlPlane {
	t.Helper()
	runsAt(t, cp, rehearsedFrom)
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": lbAddress, "port": int64(443)},
		"konnectivity": map[string]any{"host": lbAddress, "port": int64(8132)},
		"inCluster":    map[string]any{"host": "240.0.0.1", "port": int64(6443)},
	}})
	runEtcd(t, cp, class...)
	writeKubeconfig(t, cp)
	return cp
}

func runEtcd(t *testing.T, cp *lodiav1alpha1.ControlPlane, class ...*lodiav1alpha1.DatastoreClass) {
	t.Helper()
	for _, role := range contract.EtcdCertificateRoles() {
		if err := k8s.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdCertificateSecretName(cp.Name, role, 1), Namespace: cp.Namespace}}); err != nil {
			t.Fatal(err)
		}
	}
	buildertest.SetDatastore(t, k8s, cp, revision, class...)
}

func startRehearsal(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	applyStatus(t, cp, "test/upgrade", step(lodiav1alpha1.UpgradeStepRehearsal))
	t.Cleanup(func() { endRehearsal(t, cp) })
}

func step(s lodiav1alpha1.UpgradeStep) map[string]any {
	return map[string]any{"kubernetes": map[string]any{"upgrade": map[string]any{"step": string(s), "startTime": "2026-11-20T00:00:00Z"}}}
}

func endRehearsal(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     step(lodiav1alpha1.UpgradeStepBackup),
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := k8s.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/upgrade"), client.ForceOwnership); err != nil {
		t.Error(err)
		return
	}
	for ctx.Err() == nil {
		if pod, err := liveCopy(ctx, cp); err == nil && pod == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("the copy of %s/%s is still there after its step", cp.Namespace, cp.Name)
}

func copyPods(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]corev1.Pod, error) {
	list := &corev1.PodList{}
	if err := k8s.List(ctx, list, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func liveCopy(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*corev1.Pod, error) {
	all, err := copyPods(ctx, cp)
	if err != nil {
		return nil, err
	}
	for i := range all {
		if all[i].DeletionTimestamp.IsZero() && metav1.IsControlledBy(&all[i], cp) {
			return &all[i], nil
		}
	}
	return nil, nil
}

func writeKubeconfig(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	admin := testenvAdmin
	config := clientcmdapi.NewConfig()
	config.Clusters["tenant"] = &clientcmdapi.Cluster{Server: admin.Host, CertificateAuthorityData: admin.CAData}
	config.AuthInfos["lodia"] = &clientcmdapi.AuthInfo{ClientCertificateData: admin.CertData, ClientKeyData: admin.KeyData}
	config.Contexts["lodia"] = &clientcmdapi.Context{Cluster: "tenant", AuthInfo: "lodia"}
	config.CurrentContext = "lodia"
	kubeconfig, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name), Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}},
		Data:       map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfig},
	}
	if err := k8s.Create(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
}

func copyOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.Pod {
	t.Helper()
	pod, err := liveCopy(t.Context(), cp)
	if err != nil {
		t.Fatal(err)
	}
	return pod
}

func eventuallyCopy(t *testing.T, cp *lodiav1alpha1.ControlPlane, generation int64) *corev1.Pod {
	t.Helper()
	var pod *corev1.Pod
	testenv.Eventually(t, func() error {
		if pod = copyOf(t, cp); pod == nil || pod.Annotations["lodia.io/rehearsal-generation"] != fmt.Sprint(generation) {
			return fmt.Errorf("no copy of generation %d: %+v", generation, pod)
		}
		return nil
	})
	return pod
}

func setCopy(t *testing.T, pod *corev1.Pod, status corev1.PodStatus) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := &corev1.Pod{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(pod), fresh); err != nil {
			return err
		}
		fresh.Status = status
		return k8s.Status().Update(t.Context(), fresh)
	})
}

func readyCopy() corev1.PodStatus {
	return corev1.PodStatus{Phase: corev1.PodRunning, PodIP: copyIP, ContainerStatuses: []corev1.ContainerStatus{{
		Name: "kube-apiserver", Ready: true, Started: new(true), Image: "registry.k8s.io/kube-apiserver:" + version,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
	}}}
}

func exitedCopy(message string) corev1.PodStatus {
	return corev1.PodStatus{Phase: corev1.PodRunning, PodIP: copyIP, ContainerStatuses: []corev1.ContainerStatus{{
		Name: "kube-apiserver", Image: "registry.k8s.io/kube-apiserver:" + version,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: message}},
	}}}
}

func rehearsed(t *testing.T, cp *lodiav1alpha1.ControlPlane) (*metav1.Condition, string) {
	t.Helper()
	fresh := get(t, cp)
	rehearsalVersion := ""
	if fresh.Status.Rehearsal != (lodiav1alpha1.RehearsalStatus{}) {
		rehearsalVersion = fresh.Status.Rehearsal.Version
	}
	return meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionRehearsed), rehearsalVersion
}

func expectRehearsed(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason string, contains ...string) *metav1.Condition {
	t.Helper()
	var c *metav1.Condition
	testenv.Eventually(t, func() error {
		var at string
		c, at = rehearsed(t, cp)
		switch {
		case c == nil || c.Status != status || c.Reason != reason || c.ObservedGeneration != get(t, cp).Generation || at != version:
			return fmt.Errorf("Rehearsed is %+v for %q", c, at)
		case slices.ContainsFunc(contains, func(s string) bool { return !strings.Contains(c.Message, s) }):
			return fmt.Errorf("Rehearsed's message is %q, want %q in it", c.Message, contains)
		}
		return nil
	})
	return c
}

func expectNoCopy(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if pod := copyOf(t, cp); pod != nil {
			return fmt.Errorf("the copy %s is still there", pod.Name)
		}
		policy := &networkingv1.NetworkPolicy{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-upgrade-rehearsal"}, policy); !apierrors.IsNotFound(err) {
			return fmt.Errorf("the copy's NetworkPolicy is still there: %w", err)
		}
		return nil
	})
}

func TestAReadyCopyPassesWithItsReport(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	generation := get(t, cp).Generation
	pod := eventuallyCopy(t, cp, generation)
	expectRehearsed(t, cp, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, version)
	if !metav1.IsControlledBy(pod, get(t, cp)) || pod.Labels[lodiav1alpha1.ComponentLabel] != lodiav1alpha1.RehearsalComponent || pod.Spec.Containers[0].Image != "registry.k8s.io/kube-apiserver:"+version {
		t.Errorf("the copy is labelled %v, owned by %+v and runs %s", pod.Labels, pod.OwnerReferences, pod.Spec.Containers[0].Image)
	}
	policy := &networkingv1.NetworkPolicy{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-upgrade-rehearsal"}, policy); err != nil {
		t.Fatal(err)
	}
	if from := policy.Spec.Ingress[0].From[0]; from.NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != operatorNamespace {
		t.Errorf("the copy's NetworkPolicy admits %+v", from)
	}
	if want := append(network.DNSOverUDP(), etcddruid.ClientEgress(get(t, cp))); !equality.Semantic.DeepEqual(policy.Spec.Egress, want) ||
		!slices.Equal(policy.Spec.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}) {
		t.Errorf("the copy's NetworkPolicy has types %v and egress %+v, want Ingress, Egress and %+v", policy.Spec.PolicyTypes, policy.Spec.Egress, want)
	}
	before := len(s.read())
	setCopy(t, pod, readyCopy())
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed, "the copy at "+version+" listed ", " objects of ")
	expectNoCopy(t, cp)
	testenv.Eventually(t, func() error {
		list := &eventsv1.EventList{}
		if err := k8s.List(t.Context(), list, client.InNamespace(cp.Namespace)); err != nil {
			return err
		}
		if !slices.ContainsFunc(list.Items, func(e eventsv1.Event) bool {
			return e.ReportingController == "lodia.io/rehearsal" && e.Reason == lodiav1alpha1.ReasonPassed && e.Type == corev1.EventTypeNormal
		}) {
			return fmt.Errorf("no event of lodia.io/rehearsal says Passed: %d events", len(list.Items))
		}
		return nil
	})
	for _, entry := range get(t, cp).ManagedFields {
		fields := string(entry.FieldsV1.GetRawBytes())
		owns := strings.Contains(fields, `"f:rehearsal"`) || strings.Contains(fields, `"k:{\"type\":\"Rehearsed\"}"`)
		if owns != (entry.Manager == "lodia/rehearsal" && entry.Subresource == "status") {
			t.Errorf("%s writes %s of the status: %t", entry.Manager, fields, owns)
		}
	}
	read := s.read()[before:]
	for _, path := range []string{"/api", "/apis", "/apis/apiregistration.k8s.io/v1/apiservices", "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", "/api/v1/configmaps", "/apis/lodia.io/v1alpha1/controlplanes"} {
		if !slices.Contains(read, path) {
			t.Errorf("the sweep did not read %s through the copy: %v", path, read)
		}
	}
}

func TestWhatThePlatformSetsUnderNetworkReachesTheCopysPolicy(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	pause(t, cp)
	startRehearsal(t, cp)
	platform := egress.Network{DNSPorts: []int32{5353}, ManagementAPIPorts: []int32{6443}}
	stopped := errors.New("the pass stops at its first write")
	var policy *networkingv1.NetworkPolicy
	r := s.newRehearsal()
	r.Network = platform
	r.Client = interceptor.NewClient(s.unpaused(), interceptor.Funcs{
		Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			raw, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			policy = &networkingv1.NetworkPolicy{}
			if err := json.Unmarshal(raw, policy); err != nil {
				return err
			}
			return stopped
		},
	})
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, stopped) {
		t.Fatalf("the pass returned %v, want it to stop at its first write", err)
	}
	if got, want := dnsPortsOf(policy.Spec.Egress), dnsPortsOf(platform.DNSOverUDP()); !slices.Equal(got, want) {
		t.Errorf("the copy's NetworkPolicy lets DNS through on %v, want the platform's %v", got, want)
	}
}

func TestTheCopyIsAdmittedInANamespaceThatEnforcesRestricted(t *testing.T) {
	t.Parallel()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "workloads-", Labels: map[string]string{"pod-security.kubernetes.io/enforce": "restricted"}}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	onStage(t, ns.Name)
	cp := readyForRehearsal(t, apart(t, ns.Name))
	startRehearsal(t, cp)
	pod := eventuallyCopy(t, cp, get(t, cp).Generation)
	for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		limit := c.Resources.Limits.Memory()
		if limit.IsZero() {
			t.Errorf("the copy's %s has no memory limit", c.Name)
		}
		if _, set := c.Resources.Limits[corev1.ResourceEphemeralStorage]; set {
			t.Errorf("the copy's %s has an ephemeral-storage limit", c.Name)
		}
		told := limit.Value() / 10 * 9
		if c.Name == "etcd" {
			told = limit.Value() / 4 * 3
		}
		want := []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: strconv.FormatInt(told, 10)}}
		if !slices.Equal(c.Env, want) {
			t.Errorf("the copy's %s runs with %v, want %v", c.Name, c.Env, want)
		}
	}
}

func copysEtcd(t *testing.T, pod *corev1.Pod) corev1.Container {
	t.Helper()
	i := slices.IndexFunc(pod.Spec.InitContainers, func(c corev1.Container) bool { return c.Name == "etcd" })
	if i < 0 {
		t.Fatalf("the copy has no etcd: %+v", pod.Spec.InitContainers)
	}
	return pod.Spec.InitContainers[i]
}

func TestACopyWaitsForTheTenantsEtcdAndRunsItsDefaultQuotaWhenItNamesNone(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := apart(t, s.namespace(t))
	runsAt(t, cp, rehearsedFrom)
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": lbAddress, "port": int64(443)},
		"konnectivity": map[string]any{"host": lbAddress, "port": int64(8132)},
		"inCluster":    map[string]any{"host": "240.0.0.1", "port": int64(6443)},
	}})
	writeKubeconfig(t, cp)
	startRehearsal(t, cp)
	r := s.newRehearsal()
	testenv.Eventually(t, func() error {
		result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil {
			return err
		}
		if result.RequeueAfter != 30*time.Second {
			return fmt.Errorf("a rehearsal without the tenant's Etcd ends its pass with %+v, want a look again in 30s", result)
		}
		return nil
	})
	expectNoCopy(t, cp)
	runEtcd(t, cp)
	stored := (&etcddruid.Engine{}).StoreObject()
	stored.SetNamespace(cp.Namespace)
	stored.SetName(contract.EtcdName(cp.Name))
	if err := k8s.Patch(t.Context(), stored, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"etcd":{"quota":null}}}`))); err != nil {
		t.Fatal(err)
	}
	wakeRehearsal(t, cp)
	etcd := copysEtcd(t, eventuallyCopy(t, cp, get(t, cp).Generation))
	if !slices.Contains(etcd.Command, "--quota-backend-bytes=4294967296") {
		t.Errorf("the copy of an Etcd without a quota runs etcd with %v, want the default quota", etcd.Command)
	}
}

func TestTheCopysEtcdTakesTheTenantsEtcdFiguresWhenItsClassIsGone(t *testing.T) {
	t.Parallel()
	raised := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("6Gi")},
	}
	s := onStage(t)
	cp := readyForRehearsal(t, apart(t, s.namespace(t)), &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gone", UID: "c1a55000-0000-4000-8000-000000000001", Generation: 3},
		Spec: lodiav1alpha1.DatastoreClassSpec{
			Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("48Gi")},
			Etcd: &lodiav1alpha1.EtcdSettings{
				QuotaBackendBytes: new(resource.MustParse("12Gi")),
				Resources:         &lodiav1alpha1.Resources{Requests: raised.Requests, Limits: raised.Limits},
			},
		},
	})
	startRehearsal(t, cp)
	pod := eventuallyCopy(t, cp, get(t, cp).Generation)
	etcd := copysEtcd(t, pod)
	if !slices.Contains(etcd.Command, "--quota-backend-bytes=12884901888") {
		t.Errorf("the copy runs etcd with %v, want the Etcd's quota", etcd.Command)
	}
	for _, c := range pod.Spec.InitContainers {
		told, ofEtcd := map[string]string{"snapshot": "5798205846", "restore": "5798205846", "etcd": "4831838208"}[c.Name]
		if !ofEtcd {
			continue
		}
		if !equality.Semantic.DeepEqual(c.Resources, raised) {
			t.Errorf("the copy's %s has %+v, want the Etcd's %+v", c.Name, c.Resources, raised)
		}
		if c.Env[0] != (corev1.EnvVar{Name: "GOMEMLIMIT", Value: told}) {
			t.Errorf("the copy's %s runs with %v, want GOMEMLIMIT %s from the Etcd's limit", c.Name, c.Env, told)
		}
	}
}

func TestACopyThatDoesNotAnswerIsReadAgainAndNotFailed(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	s.refuse.Store(true)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	time.Sleep(3 * time.Second)
	if c, _ := rehearsed(t, cp); c == nil || c.Reason != lodiav1alpha1.ReasonRehearsing {
		t.Errorf("Rehearsed is %+v while the copy does not answer, want Rehearsing", c)
	}
	s.refuse.Store(false)
	testenv.EventuallyWithin(t, 2*time.Minute, func() error {
		c, _ := rehearsed(t, cp)
		if c == nil || c.Reason != lodiav1alpha1.ReasonPassed {
			return fmt.Errorf("Rehearsed is %+v", c)
		}
		return nil
	})
}

func TestAReadyCopyWhoseNodeIsGoneEndsAtItsDeadline(t *testing.T) {
	t.Parallel()
	for _, after := range []time.Duration{20 * time.Minute, time.Hour, 24 * time.Hour} {
		t.Run(after.String(), func(t *testing.T) {
			s := onStage(t)
			s.refuse.Store(true)
			cp := s.rehearsing(t)
			gone := eventuallyCopy(t, cp, get(t, cp).Generation)
			keep(t, gone)
			refused := s.refused.Load()
			setCopy(t, gone, readyCopy())
			testenv.Eventually(t, func() error {
				if s.refused.Load() == refused {
					return errors.New("the sweep has not dialled the copy")
				}
				return nil
			})
			if result, err := rehearse(t, s.newRehearsal(), cp); err != nil || result.RequeueAfter <= 0 || result.RequeueAfter > 5*time.Second {
				t.Errorf("a pass over the copy that does not answer ends with %v and waits %s, want the read sent again within 5 s", err, result.RequeueAfter)
			}
			s.clock.offset.Store(int64(after))
			wakeRehearsal(t, cp)
			expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonCopyFailed, "gave no verdict within 15m of its creation: ", "connection refused")
			testenv.Eventually(t, func() error {
				if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(gone), gone); err != nil {
					return err
				}
				if gone.DeletionTimestamp.IsZero() {
					return errors.New("the copy is not being deleted")
				}
				return nil
			})
			s.clock.offset.Store(0)

			other := s.rehearsing(t)
			setCopy(t, eventuallyCopy(t, other, get(t, other).Generation), corev1.PodStatus{Phase: corev1.PodPending})
			expectRehearsed(t, other, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing)
			endRehearsal(t, other)
			fresh := get(t, cp)
			patch := client.MergeFrom(fresh.DeepCopy())
			fresh.Spec.APIServer = &lodiav1alpha1.APIServer{FeatureGates: map[string]bool{"APIServerTracing": true}}
			if err := k8s.Patch(t.Context(), fresh, patch); err != nil {
				t.Fatal(err)
			}
			if replaced := eventuallyCopy(t, cp, fresh.Generation); replaced.Name == gone.Name {
				t.Errorf("the copy of generation %d took the name %s of the one being deleted", fresh.Generation, replaced.Name)
			}
		})
	}
}

func TestAVerdictKeepsItsReasonWhileTheCacheStillShowsTheCopy(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	s.refuse.Store(true)
	cp := s.controlPlaneForRehearsal(t)
	pause(t, cp)
	startRehearsal(t, cp)
	deletions := 0
	r := s.newRehearsal()
	r.Client = interceptor.NewClient(s.unpaused(), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				deletions++
				return nil
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	pass := func() {
		t.Helper()
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			t.Fatal(err)
		}
	}
	var pod *corev1.Pod
	testenv.Eventually(t, func() error {
		pass()
		if pod = copyOf(t, cp); pod == nil {
			return errors.New("no copy yet")
		}
		return nil
	})
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), pod, client.GracePeriodSeconds(0)) })
	setCopy(t, pod, readyCopy())
	pass()
	s.clock.offset.Store(int64(20 * time.Minute))
	for want := 1; want <= 2; want++ {
		pass()
		if c, _ := rehearsed(t, cp); c == nil || c.Reason != lodiav1alpha1.ReasonCopyFailed || !strings.HasSuffix(c.Message, "connection refused") || deletions != want {
			t.Errorf("after pass %d past the deadline Rehearsed is %+v and the copy was deleted %d times, want the refusal in it and a deletion each pass", want, c, deletions)
		}
	}
}

func TestARehearsalWhoseStatusWritesConflictComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	pause(t, cp)
	startRehearsal(t, cp)
	r := s.newRehearsal()
	r.Client = testenv.Overtaken(s.unpaused())
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	if pod := copyOf(t, cp); pod != nil {
		t.Cleanup(func() { _ = k8s.Delete(context.Background(), pod, client.GracePeriodSeconds(0)) })
	}
	if err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Errorf("a pass whose status write conflicts returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
}

func TestAPassOnACacheBehindTheRehearsalsLastWriteSendsNoRequest(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := controlPlane(t, loadBalancer())
	var requests testenv.Requests
	server := requests.Server(k8s)
	r := s.newRehearsal()
	r.Client, r.Reader, r.Record = server, server, testenv.Behind(t, cp)
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	if err != nil || result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind the rehearsal's last write returned %+v, %v after %d requests, want a requeue after %s and none", result, err, requests.Sent(), consistency.Stale)
	}
}

func keep(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := &corev1.Pod{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(pod), fresh); err != nil {
			return err
		}
		fresh.Finalizers = append(fresh.Finalizers, "test/node-gone")
		return k8s.Update(t.Context(), fresh)
	})
	t.Cleanup(func() {
		testenv.Eventually(t, func() error {
			fresh := &corev1.Pod{}
			if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(pod), fresh); err != nil {
				return client.IgnoreNotFound(err)
			}
			fresh.Finalizers = slices.DeleteFunc(fresh.Finalizers, func(f string) bool { return f == "test/node-gone" })
			return k8s.Update(context.Background(), fresh)
		})
	})
}

func TestAPodWithTheCopysLabelsNoControlPlaneControlsIsNeitherCountedNorJudged(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "owner"}}
	if err := k8s.Create(t.Context(), owner); err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}
	spec := corev1.PodSpec{Containers: []corev1.Container{{Name: "kube-apiserver", Image: "registry.example/kube-apiserver:" + version}}}
	foreign := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cp.Namespace, Name: cp.Name + "-upgrade-rehearsal-foreign", Labels: labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: owner.Name, UID: owner.UID, Controller: new(true)}},
		},
		Spec: spec,
	}
	elsewhere := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace(t), Name: "not-a-copy", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "anything", lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}}, Spec: spec}
	for _, pod := range []*corev1.Pod{foreign, elsewhere} {
		if err := k8s.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(k8s.Delete(context.Background(), pod, client.GracePeriodSeconds(0))); err != nil {
				t.Error(err)
			}
		})
		setCopy(t, pod, readyCopy())
	}
	startRehearsal(t, cp)
	pod := eventuallyCopy(t, cp, get(t, cp).Generation)
	expectRehearsed(t, cp, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing)
	setCopy(t, pod, readyCopy())
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	expectNoCopy(t, cp)
	for _, pod := range []*corev1.Pod{foreign, elsewhere} {
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(pod), pod); err != nil || !pod.DeletionTimestamp.IsZero() {
			t.Errorf("the Pod %s/%s no ControlPlane controls is gone or being deleted: %v", pod.Namespace, pod.Name, err)
		}
	}
}

func TestACopyItsNodeEndedHoldsNoPlaceWhileItsControlPlaneIsPaused(t *testing.T) {
	t.Parallel()
	endedCopyHoldsNoPlaceWhilePaused(t, corev1.PodStatus{Phase: corev1.PodFailed, Reason: "DeadlineExceeded", Message: "Pod was active on the node longer than the specified deadline", PodIP: copyIP})
}

func TestACopyThatSucceededHoldsNoPlaceWhileItsControlPlaneIsPaused(t *testing.T) {
	t.Parallel()
	endedCopyHoldsNoPlaceWhilePaused(t, corev1.PodStatus{Phase: corev1.PodSucceeded, PodIP: copyIP})
}

func endedCopyHoldsNoPlaceWhilePaused(t *testing.T, ended corev1.PodStatus) {
	t.Helper()
	s := onStage(t)
	paused := s.rehearsing(t)
	pod := eventuallyCopy(t, paused, get(t, paused).Generation)
	pause := func(ctx context.Context, on bool) error {
		fresh := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(paused), fresh); err != nil {
			return err
		}
		patch := client.MergeFrom(fresh.DeepCopy())
		fresh.Spec.Paused = new(on)
		return k8s.Patch(ctx, fresh, patch)
	}
	if err := pause(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pause(context.Background(), false); err != nil {
			t.Error(err)
		}
	})
	time.Sleep(2 * time.Second)
	setCopy(t, pod, ended)

	other := s.rehearsing(t)
	eventuallyCopy(t, other, get(t, other).Generation)
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(pod), pod); err != nil || !pod.DeletionTimestamp.IsZero() {
		t.Errorf("the paused tenant's ended copy is gone or being deleted: %v", err)
	}
}

func TestTwoTenantsUnderALimitOfOneNeverGetTwoCopies(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	watcher, err := k8s.Watch(t.Context(), &corev1.PodList{}, client.MatchingLabels{lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent})
	if err != nil {
		t.Fatal(err)
	}
	var most atomic.Int32
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		running := map[string]bool{}
		for event := range watcher.ResultChan() {
			pod, ok := event.Object.(*corev1.Pod)
			if !ok || !slices.Contains(s.namespaces, pod.Namespace) {
				continue
			}
			key := pod.Namespace + "/" + pod.Name
			running[key] = event.Type != watch.Deleted
			n := int32(0)
			for _, r := range running {
				if r {
					n++
				}
			}
			if n > most.Load() {
				most.Store(n)
			}
		}
	}()
	a, b := s.rehearsing(t), s.rehearsing(t)
	var first, second *lodiav1alpha1.ControlPlane
	testenv.Eventually(t, func() error {
		switch {
		case copyOf(t, a) != nil:
			first, second = a, b
		case copyOf(t, b) != nil:
			first, second = b, a
		default:
			return errors.New("neither tenant has a copy")
		}
		return nil
	})
	expectRehearsed(t, second, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsalLimit, "fleet.maxConcurrentRehearsals, 1, copies run")
	if result, err := rehearse(t, s.newRehearsal(), second); err != nil || result.RequeueAfter != 30*time.Second {
		t.Errorf("a tenant that waits for a place ends its pass with %v and waits %s, want a look for one in 30 s", err, result.RequeueAfter)
	}
	setCopy(t, eventuallyCopy(t, first, get(t, first).Generation), readyCopy())
	expectRehearsed(t, first, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	testenv.Eventually(t, func() error {
		if copyOf(t, second) == nil {
			wakeRehearsal(t, second)
			return errors.New("the place is free, and the tenant that waits for it has no copy")
		}
		return nil
	})
	setCopy(t, eventuallyCopy(t, second, get(t, second).Generation), readyCopy())
	expectRehearsed(t, second, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	watcher.Stop()
	<-watched
	if n := most.Load(); n != 1 {
		t.Errorf("%d copies ran at once under a limit of 1", n)
	}
}

func TestAnAPIServerThatExitsFailsTheRehearsalWhichRunsAgainKeepingItsVerdict(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	generation := get(t, cp).Generation
	setCopy(t, eventuallyCopy(t, cp, generation), exitedCopy(unknownGate))
	failed := expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed, "exited 1 (Error): "+quotedGate)
	expectNoCopy(t, cp)

	updates, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(cp.Namespace))
	if err != nil {
		t.Fatal(err)
	}
	defer updates.Stop()
	s.clock.offset.Store(int64(11 * time.Minute))
	wakeRehearsal(t, cp)
	again := eventuallyCopy(t, cp, generation)
	setCopy(t, again, corev1.PodStatus{Phase: corev1.PodPending})
	time.Sleep(time.Second)
	setCopy(t, again, readyCopy())
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	deadline := time.After(time.Minute)
	for {
		select {
		case event := <-updates.ResultChan():
			fresh, ok := event.Object.(*lodiav1alpha1.ControlPlane)
			if !ok {
				t.Fatalf("watch: %v", event.Object)
			}
			c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionRehearsed)
			if c.Reason == lodiav1alpha1.ReasonPassed {
				return
			}
			if c.Reason != failed.Reason || c.Message != failed.Message || !c.LastTransitionTime.Equal(&failed.LastTransitionTime) {
				t.Fatalf("Rehearsed is %+v while the rehearsal runs again, want %+v kept", c, failed)
			}
		case <-deadline:
			t.Fatal("the watch did not see the Passed verdict")
		}
	}
}

func TestTheWaitBeforeARunAgainSurvivesARestart(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	for _, c := range []struct{ restart, mark time.Duration }{{4 * time.Minute, 10 * time.Minute}, {14 * time.Minute, 20 * time.Minute}} {
		t.Run(c.restart.String(), func(t *testing.T) {
			cp := s.rehearsing(t)
			setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), exitedCopy(unknownGate))
			failed := expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed)
			expectNoCopy(t, cp)

			copies := watchCopies(t, cp)
			s.clock.offset.Store(int64(c.restart))
			restarted := s.startedRehearsal()
			result, err := rehearse(t, restarted, cp)
			if err != nil {
				t.Fatal(err)
			}
			if pod := created(copies, time.Second); pod != nil || result.RequeueAfter <= c.mark-c.restart-time.Minute || result.RequeueAfter > c.mark-c.restart {
				t.Errorf("a restarted operator %s after the verdict of %s made a copy (%t) and waits %s, want no copy and the rest of the time to the %s mark", c.restart, failed.LastTransitionTime, pod != nil, result.RequeueAfter, c.mark)
			}
			s.clock.offset.Store(int64(c.mark + time.Second))
			if _, err := rehearse(t, restarted, cp); err != nil {
				t.Fatal(err)
			}
			if created(copies, 30*time.Second) == nil {
				t.Errorf("a restarted operator made no copy at the %s mark", c.mark)
			}
		})
	}
}

func TestARunAgainThatFailsWaitsForTheNextMarkFromItsEnd(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	generation := get(t, cp).Generation
	setCopy(t, eventuallyCopy(t, cp, generation), exitedCopy(unknownGate))
	failed := expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed)
	expectNoCopy(t, cp)
	at := func(d time.Duration) {
		s.clock.offset.Store(int64(time.Until(failed.LastTransitionTime.Add(d))))
	}

	at(11 * time.Minute)
	wakeRehearsal(t, cp)
	setCopy(t, eventuallyCopy(t, cp, generation), exitedCopy(unknownGate+" again"))
	again := expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed, quotedGate+" again")
	expectNoCopy(t, cp)
	if !again.LastTransitionTime.Equal(&failed.LastTransitionTime) {
		t.Errorf("the failed verdict's lastTransitionTime moved from %s to %s", failed.LastTransitionTime, again.LastTransitionTime)
	}
	copies := watchCopies(t, cp)
	wakeRehearsal(t, cp)
	if pod := created(copies, 3*time.Second); pod != nil {
		t.Fatalf("a run again that ended 11 minutes after the verdict was followed by %s before the 20-minute mark", pod.Name)
	}
	at(20*time.Minute + time.Second)
	wakeRehearsal(t, cp)
	if created(copies, 30*time.Second) == nil {
		t.Error("no copy at the 20-minute mark")
	}
}

func TestARunAgainThatFindsNoPlaceKeepsItsVerdictAndLooksForOneAgain(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), exitedCopy(unknownGate))
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed)
	expectNoCopy(t, cp)
	other := s.rehearsing(t)
	eventuallyCopy(t, other, get(t, other).Generation)

	restarted := s.startedRehearsal()
	if _, err := rehearse(t, restarted, cp); err != nil {
		t.Fatal(err)
	}
	s.clock.offset.Store(int64(11 * time.Minute))
	if result, err := rehearse(t, restarted, cp); err != nil || result.RequeueAfter != 30*time.Second {
		t.Errorf("a run again that finds no place ends with %v and waits %s, want a look for one in 30 s", err, result.RequeueAfter)
	}
	if c, _ := rehearsed(t, cp); c == nil || c.Reason != lodiav1alpha1.ReasonAPIServerFailed {
		t.Errorf("Rehearsed is %+v while the run again waits for a place, want the failed verdict", c)
	}
}

func watchCopies(t *testing.T, cp *lodiav1alpha1.ControlPlane) <-chan watch.Event {
	t.Helper()
	w, err := k8s.Watch(t.Context(), &corev1.PodList{}, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return w.ResultChan()
}

func created(copies <-chan watch.Event, within time.Duration) *corev1.Pod {
	deadline := time.After(within)
	for {
		select {
		case event, open := <-copies:
			if !open {
				return nil
			}
			if pod, ok := event.Object.(*corev1.Pod); ok && event.Type == watch.Added {
				return pod
			}
		case <-deadline:
			return nil
		}
	}
}

func TestAPolicyAnotherOwnerKeepsIsTriedAgainSooner(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	foreign := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-upgrade-rehearsal"},
		Spec:       networkingv1.NetworkPolicySpec{PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}},
	}
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "owner"}}
	if err := k8s.Create(t.Context(), owner); err != nil {
		t.Fatal(err)
	}
	foreign.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: owner.Name, UID: owner.UID, Controller: new(true)}}
	if err := k8s.Update(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	startRehearsal(t, cp)
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, "NetworkPolicy "+cp.Name+"-upgrade-rehearsal")
	if result, err := rehearse(t, s.newRehearsal(), cp); err != nil || result.RequeueAfter != time.Minute {
		t.Errorf("a pass over a NetworkPolicy of another owner ends with %v and waits %s, want a look again in a minute", err, result.RequeueAfter)
	}
	if err := k8s.Delete(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	wakeRehearsal(t, cp)
	eventuallyCopy(t, cp, get(t, cp).Generation)
}

func TestAPodTheAPIServerRefusesIsRefusedAndTriedAgainSooner(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "no-pods"},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("0")}},
	}
	if err := k8s.Create(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	quota.Status = corev1.ResourceQuotaStatus{Hard: quota.Spec.Hard, Used: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("0")}}
	if err := k8s.Status().Update(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	startRehearsal(t, cp)
	madeUp := cp.Name + "-upgrade-rehearsal-…"
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, "the API server refuses Pod "+madeUp+`: pods "`+madeUp+`" is forbidden: exceeded quota: no-pods`)
	if err := k8s.Delete(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	eventuallyCopy(t, cp, get(t, cp).Generation)
}

func TestARefusalWhoseStatusWriteConflictsIsStillThePassesError(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	pause(t, cp)
	startRehearsal(t, cp)
	const refusal = "this namespace takes no more Pods"
	r := s.newRehearsal()
	r.Client = testenv.Overtaken(interceptor.NewClient(s.unpaused(), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				return apierrors.NewForbidden(corev1.Resource("pods"), "", errors.New(refusal))
			}
			return c.Create(ctx, obj, opts...)
		},
	}))
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	if err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("a pass that could not report a refused Pod returned %v, want the refusal", err)
	}
}

func wakeRehearsal(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	fresh := get(t, cp)
	patch := client.MergeFrom(fresh.DeepCopy())
	fresh.Status.Endpoint.InCluster.Port++
	if err := k8s.Status().Patch(t.Context(), fresh, patch); err != nil {
		t.Fatal(err)
	}
}

func TestANewGenerationReplacesARunningCopy(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	old := eventuallyCopy(t, cp, get(t, cp).Generation)
	fresh := get(t, cp)
	patch := client.MergeFrom(fresh.DeepCopy())
	fresh.Spec.APIServer = &lodiav1alpha1.APIServer{FeatureGates: map[string]bool{"APIServerTracing": true}}
	if err := k8s.Patch(t.Context(), fresh, patch); err != nil {
		t.Fatal(err)
	}
	replaced := eventuallyCopy(t, cp, fresh.Generation)
	if replaced.UID == old.UID || !slices.Contains(replaced.Spec.Containers[0].Command, "--feature-gates=APIServerTracing=true,UnknownVersionInteroperabilityProxy=false") {
		t.Errorf("the copy of generation %d is %s with %v", fresh.Generation, replaced.UID, replaced.Spec.Containers[0].Command)
	}
	expectRehearsed(t, cp, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing)
}

func TestANewGenerationAfterAFailedVerdictIsRehearsedAtOnce(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), exitedCopy(unknownGate))
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed, quotedGate)
	expectNoCopy(t, cp)
	fresh := get(t, cp)
	patch := client.MergeFrom(fresh.DeepCopy())
	fresh.Spec.APIServer = &lodiav1alpha1.APIServer{FeatureGates: map[string]bool{"StorageVersionMigrator": true}}
	if err := k8s.Patch(t.Context(), fresh, patch); err != nil {
		t.Fatal(err)
	}
	eventuallyCopy(t, cp, fresh.Generation)
	expectRehearsed(t, cp, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing)
}

func TestAChainsSecondMinorIsRehearsedAtTheGenerationTheFirstPassedAt(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	latest137, _ := versions.Latest("1.37")
	runsAt(t, cp, "v1.36.10")
	startRehearsal(t, cp)
	generation := get(t, cp).Generation
	passed := func(step string) {
		t.Helper()
		pod := eventuallyCopy(t, cp, generation)
		if pod.Annotations["lodia.io/rehearsal-version"] != step || pod.Spec.Containers[0].Image != "registry.k8s.io/kube-apiserver:"+step {
			t.Fatalf("the copy rehearses %s with %s, want %s", pod.Annotations["lodia.io/rehearsal-version"], pod.Spec.Containers[0].Image, step)
		}
		setCopy(t, pod, readyCopy())
		testenv.Eventually(t, func() error {
			c, at := rehearsed(t, cp)
			if c == nil || c.Reason != lodiav1alpha1.ReasonPassed || c.ObservedGeneration != generation || at != step {
				return fmt.Errorf("Rehearsed is %+v for %q, want Passed for %s at %d", c, at, step, generation)
			}
			return nil
		})
		expectNoCopy(t, cp)
	}
	passed(latest137)
	runsAt(t, cp, latest137)
	applyStatus(t, cp, "test/upgrade", map[string]any{"kubernetes": map[string]any{"upgrade": map[string]any{"step": string(lodiav1alpha1.UpgradeStepRehearsal), "startTime": "2026-11-20T01:00:00Z"}}})
	passed(version)
	if g := get(t, cp).Generation; g != generation {
		t.Errorf("the generation moved to %d, want both minors at %d", g, generation)
	}
}

func TestACopyThatDoesNotRunItsAPIServerSaysWhatItWaitsForAndThenFailsTheStep(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), corev1.PodStatus{
		Phase: corev1.PodFailed, Reason: "DeadlineExceeded", Message: "Pod was active on the node longer than the specified deadline",
		InitContainerStatuses: []corev1.ContainerStatus{{
			Name: "snapshot", Image: "etcd", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: "context deadline exceeded"}},
		}},
	})
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonCopyFailed, "init container snapshot CrashLoopBackOff, last exited 1 (Error): context deadline exceeded")
	expectNoCopy(t, cp)

	stuck := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, stuck, get(t, stuck).Generation), corev1.PodStatus{Phase: corev1.PodRunning, PodIP: copyIP, ContainerStatuses: []corev1.ContainerStatus{{
		Name: "kube-apiserver", Started: new(true), Image: "registry.k8s.io/kube-apiserver:" + version,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
	}}})
	expectRehearsed(t, stuck, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "a copy of the API server at "+version+" runs on a fresh snapshot of the etcd")
	s.expectLookAgainWithin(t, stuck, 5*time.Minute)
	s.clock.offset.Store(int64(6 * time.Minute))
	wakeRehearsal(t, stuck)
	expectRehearsed(t, stuck, metav1.ConditionFalse, lodiav1alpha1.ReasonAPIServerFailed, "runs and is not ready 5m after the pod's creation")
	expectNoCopy(t, stuck)
	s.clock.offset.Store(0)

	const noNode = "not scheduled: Unschedulable: 0/3 nodes are available: 3 Insufficient cpu."
	unscheduled := s.rehearsing(t)
	pod := eventuallyCopy(t, unscheduled, get(t, unscheduled).Generation)
	expectRehearsed(t, unscheduled, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "a copy of the API server at "+version+" does not run yet: the pod is Pending")
	setCopy(t, pod, corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: "0/3 nodes are available: 3 Insufficient cpu."},
	}})
	expectRehearsed(t, unscheduled, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "does not run yet: "+noNode)
	s.expectLookAgainWithin(t, unscheduled, 15*time.Minute)
	s.clock.offset.Store(int64(16 * time.Minute))
	wakeRehearsal(t, unscheduled)
	expectRehearsed(t, unscheduled, metav1.ConditionFalse, lodiav1alpha1.ReasonCopyFailed, "within 15m of its creation: "+noNode)
	expectNoCopy(t, unscheduled)
}

func TestACopyThatWasReadyIsReadOnWhenItLosesItsReadiness(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	failing := s.inject("copy", "/api/v1/configmaps", http.StatusServiceUnavailable, 3)
	cp := s.rehearsing(t)
	pod := eventuallyCopy(t, cp, get(t, cp).Generation)
	setCopy(t, pod, readyCopy())
	testenv.Eventually(t, func() error {
		if failing.served.Load() == 0 {
			return errors.New("the copy has not answered the list of configmaps")
		}
		return nil
	})
	s.clock.offset.Store(int64(6 * time.Minute))
	notReady := readyCopy()
	notReady.ContainerStatuses[0].Ready = false
	setCopy(t, pod, notReady)
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	if n := failing.served.Load(); n != 3 {
		t.Errorf("the copy answered 503 %d times, want 3", n)
	}
}

func TestACopyItsNodeEndsIsCopyFailedWhateverRanBefore(t *testing.T) {
	t.Parallel()
	ended := func(state corev1.ContainerState) corev1.PodStatus {
		return corev1.PodStatus{
			Phase: corev1.PodFailed, Reason: "DeadlineExceeded", Message: "Pod was active on the node longer than the specified deadline", PodIP: copyIP,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "kube-apiserver", Image: "registry.k8s.io/kube-apiserver:" + version, Started: new(false), State: state}},
		}
	}
	for _, c := range []struct {
		name   string
		status corev1.PodStatus
		want   string
	}{
		{"its deadline after the API server exited 0", ended(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}}),
			"its node ended the copy at " + version + " before a verdict: the pod is DeadlineExceeded: Pod was active on the node longer than the specified deadline; its kube-apiserver last exited 0 (Completed)"},
		{"its deadline after the API server was killed", ended(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error"}}),
			"the pod is DeadlineExceeded: Pod was active on the node longer than the specified deadline; its kube-apiserver last exited 137 (Error)"},
		{"an eviction of a ready copy", corev1.PodStatus{
			Phase: corev1.PodFailed, Reason: "Evicted", Message: "The node was low on resource: memory.", PodIP: copyIP,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "kube-apiserver", Image: "registry.k8s.io/kube-apiserver:" + version, Started: new(true), Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}},
		}, "its node ended the copy at " + version + " before a verdict: the pod is Evicted: The node was low on resource: memory."},
		{"an OOM kill of the API server", corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: copyIP,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "kube-apiserver", Image: "registry.k8s.io/kube-apiserver:" + version,
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}},
			}},
		}, "its node ended the copy at " + version + " at its memory limit: its kube-apiserver exited 137 (OOMKilled)"},
		{"an OOM kill of the etcd of a ready copy", corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: copyIP,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "etcd", Image: "etcd", Started: new(true), Ready: true,
				State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}},
			}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "kube-apiserver", Image: "registry.k8s.io/kube-apiserver:" + version, Started: new(true), Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}},
		}, "its node ended the copy at " + version + " at its memory limit: its etcd exited 137 (OOMKilled)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := onStage(t)
			cp := s.rehearsing(t)
			setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), c.status)
			expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonCopyFailed, c.want)
			expectNoCopy(t, cp)
		})
	}
}

func TestAnObjectTheCopyCannotReadStopsTheStepAndOneNeitherCanIsReported(t *testing.T) {
	t.Parallel()
	s := stageOver(t, copyOfItsOwn(t))
	ns := namespace(t)
	corrupt(t, s.copy.etcd, "/registry/podtemplates/"+ns+"/broken")
	corrupt(t, s.copy.etcd, "/registry/controllerrevisions/"+ns+"/broken")
	corrupt(t, etcd, "/registry/controllerrevisions/"+ns+"/broken")
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonListFailed,
		"podtemplates of v1 lists through the tenant and not through the copy: ",
		"reported: ", "controllerrevisions of apps/v1 fails through the tenant too: ")
	expectNoCopy(t, cp)
}

func TestATenantThatAnswers503OnceDoesNotHideWhatTheCopyCannotRead(t *testing.T) {
	t.Parallel()
	s := stageOver(t, copyOfItsOwn(t))
	ns := namespace(t)
	corrupt(t, s.copy.etcd, "/registry/podtemplates/"+ns+"/broken")
	once := s.inject("tenant", "/api/v1/podtemplates", http.StatusServiceUnavailable, 1)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonListFailed, "podtemplates of v1 lists through the tenant and not through the copy: ")
	if n := once.served.Load(); n != 1 {
		t.Errorf("the tenant answered 503 %d times, want once", n)
	}
}

func TestATransientAnswerOfTheCopyIsReadAgain(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	discovery := s.inject("copy", "/api", http.StatusTooManyRequests, 1)
	list := s.inject("copy", "/api/v1/configmaps", http.StatusServiceUnavailable, 1)
	cutDiscovery := s.cut("copy", "/apis", 1)
	cutList := s.cut("copy", "/api/v1/secrets", 1)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	for _, once := range []*fault{discovery, cutDiscovery, list, cutList} {
		testenv.Eventually(t, func() error {
			if once.served.Load() == 0 {
				c, _ := rehearsed(t, cp)
				return fmt.Errorf("the sweep has not come to the next read that fails: Rehearsed is %+v", c)
			}
			return nil
		})
	}
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	if discovery.served.Load() != 1 || list.served.Load() != 1 || cutDiscovery.served.Load() != 1 || cutList.served.Load() != 1 {
		t.Errorf("the copy answered 429 %d times, 503 %d times and cut its discovery %d times and its list %d times, want once each",
			discovery.served.Load(), list.served.Load(), cutDiscovery.served.Load(), cutList.served.Load())
	}
}

func TestATenantsAnswerCutMidBodyDoesNotHideWhatTheCopyCannotRead(t *testing.T) {
	t.Parallel()
	s := stageOver(t, copyOfItsOwn(t))
	ns := namespace(t)
	corrupt(t, s.copy.etcd, "/registry/podtemplates/"+ns+"/broken")
	once := s.cut("tenant", "/api/v1/podtemplates", 1)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonListFailed, "podtemplates of v1 lists through the tenant and not through the copy: ")
	if n := once.served.Load(); n != 1 {
		t.Errorf("the tenant cut its answer %d times, want once", n)
	}
}

func TestAListThatStillFailsThroughTheCopyAtItsDeadlineStopsTheStep(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	always := s.inject("copy", "/api/v1/configmaps", http.StatusServiceUnavailable, -1)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	testenv.Eventually(t, func() error {
		if always.served.Load() == 0 {
			return errors.New("the copy has not answered the list of configmaps")
		}
		return nil
	})
	expectRehearsed(t, cp, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "runs on a fresh snapshot of the etcd; the list of configmaps of v1 fails and is read again: injected")
	s.clock.offset.Store(int64(16 * time.Minute))
	wakeRehearsal(t, cp)
	expectRehearsed(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonListFailed, "the list of configmaps of v1 still fails after 15m: injected")
	expectNoCopy(t, cp)
}

func TestASweepGoesOnFromItsContinueTokenAfterItsPassBudget(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	ns := namespace(t)
	if err := s.copy.admin.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	for i := range 501 {
		if err := s.copy.admin.Create(t.Context(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("page-%03d", i)}}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if err := s.copy.admin.DeleteAllOf(context.Background(), &corev1.ConfigMap{}, client.InNamespace(ns)); err != nil {
			t.Error(err)
		}
	})
	pages := s.slow("/api/v1/configmaps", 20*time.Second, 40*time.Second)
	cp := s.rehearsing(t)
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	testenv.EventuallyWithin(t, 2*time.Minute, func() error {
		if c, _ := rehearsed(t, cp); c == nil || c.Status == metav1.ConditionUnknown {
			return fmt.Errorf("Rehearsed is %+v", c)
		}
		return nil
	})
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed)
	queries := s.queries(pages)
	if len(queries) != 3 || strings.Contains(queries[0], "continue=") || !strings.Contains(queries[1], "continue=") || queries[2] != queries[1] {
		t.Errorf("the copy's lists of configmaps were %q, want a first page, then the second cut by the pass's 45 s and read again with its continue token", queries)
	}
}

func corrupt(t *testing.T, endpoint, key string) {
	t.Helper()
	etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := etcd.Delete(context.Background(), key); err != nil {
			t.Error(err)
		}
		_ = etcd.Close()
	})
	if _, err := etcd.Put(t.Context(), key, "k8s\x00not an object"); err != nil {
		t.Fatal(err)
	}
}

func TestAnAggregatedAPIAndAWebhookConvertedCRDAreReportedNotRead(t *testing.T) {
	s := onStage(t)
	service := &apiregistrationv1.APIService{
		ObjectMeta: metav1.ObjectMeta{Name: "v1beta1.metrics.rehearsal.example"},
		Spec: apiregistrationv1.APIServiceSpec{
			Group: "metrics.rehearsal.example", Version: "v1beta1", GroupPriorityMinimum: 100, VersionPriority: 100, InsecureSkipTLSVerify: true,
			Service: &apiregistrationv1.ServiceReference{Namespace: "default", Name: "missing"},
		},
	}
	converted := &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "widgets.rehearsal.example"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "rehearsal.example", Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "widgets", Singular: "widget", Kind: "Widget", ListKind: "WidgetList"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{Name: "v1", Served: true, Storage: true, Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: new(true)}}},
				{Name: "v2", Served: true, Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: new(true)}}},
			},
			Conversion: &apiextensionsv1.CustomResourceConversion{Strategy: apiextensionsv1.WebhookConverter, Webhook: &apiextensionsv1.WebhookConversion{
				ClientConfig:             &apiextensionsv1.WebhookClientConfig{Service: &apiextensionsv1.ServiceReference{Namespace: "default", Name: "missing", Path: new("/convert")}},
				ConversionReviewVersions: []string{"v1"},
			}},
		},
	}
	for _, c := range []client.Client{apis, s.copy.admin} {
		for _, obj := range []client.Object{service.DeepCopy(), converted.DeepCopy()} {
			if err := c.Create(t.Context(), obj); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := client.IgnoreNotFound(c.Delete(context.Background(), obj)); err != nil {
					t.Error(err)
				}
			})
		}
	}
	cp := s.rehearsing(t)
	before := len(s.read())
	setCopy(t, eventuallyCopy(t, cp, get(t, cp).Generation), readyCopy())
	expectRehearsed(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonPassed,
		"metrics.rehearsal.example/v1beta1 is served by an APIService that names a Service, not read through a copy",
		"widgets.rehearsal.example is converted by a webhook, not read through a copy")
	for _, path := range s.read()[before:] {
		if strings.HasPrefix(path, "/apis/metrics.rehearsal.example/") || strings.HasPrefix(path, "/apis/rehearsal.example/") {
			t.Errorf("the sweep read %s through the copy", path)
		}
	}
}

func TestTheCopyAcceptsTheIssuersStatusListsInTheirOrder(t *testing.T) {
	t.Parallel()
	s := onStage(t)
	cp := s.controlPlaneForRehearsal(t)
	listed := []string{"https://z.example.com/dev", defaultIssuer}
	applyStatus(t, cp, "test/issuers", map[string]any{"serviceAccount": map[string]any{"issuers": []any{
		map[string]any{"url": listed[0]},
		map[string]any{"url": listed[1], "stoppedSigningTime": "2026-12-01T00:00:00Z"},
	}}})
	startRehearsal(t, cp)
	copied := eventuallyCopy(t, cp, get(t, cp).Generation)
	if got := serviceAccountIssuers(copied.Spec.Containers[0].Command); !slices.Equal(got, listed) {
		t.Errorf("the copy accepts %v, want status.serviceAccount.issuers %v in its order", got, listed)
	}
	if jwks := "--service-account-jwks-uri=" + listed[0] + "/openid/v1/jwks"; !slices.Contains(copied.Spec.Containers[0].Command, jwks) {
		t.Errorf("the copy runs %v without %s", copied.Spec.Containers[0].Command, jwks)
	}
}
