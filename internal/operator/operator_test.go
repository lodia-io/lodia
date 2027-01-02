// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestTheCacheHoldsTheGatewayAPIWholeOnlyWhereItIsServed(t *testing.T) {
	for _, served := range []bool{false, true} {
		options, err := operator.Cache(served, operator.DiscoveryConfig{})
		if err != nil {
			t.Fatal(err)
		}
		for _, kind := range []client.Object{&gatewayv1.TLSRoute{}, &gatewayv1.Gateway{}} {
			var held []string
			for obj, byObject := range options.ByObject {
				if reflect.TypeOf(obj) == reflect.TypeOf(kind) {
					held = append(held, fmt.Sprintf("label %q", byObject.Label))
					if byObject.Label == nil || !byObject.Label.Empty() {
						t.Errorf("Cache(%t) holds %T by label %v, want every one", served, kind, byObject.Label)
					}
				}
			}
			if len(held) > 0 != served {
				t.Errorf("Cache(%t) holds %T by %v", served, kind, held)
			}
		}
	}
}

func TestTheCacheHoldsThePodsOfRehearsalsAndOfEtcdsAlone(t *testing.T) {
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	var pods labels.Selector
	for obj, byObject := range options.ByObject {
		if _, ok := obj.(*corev1.Pod); ok {
			pods = byObject.Label
		}
	}
	if pods == nil {
		t.Fatal("the cache holds Pods by the default selector")
	}
	for _, c := range []struct {
		labels labels.Set
		held   bool
	}{
		{labels.Set{lodiav1alpha1.ControlPlaneLabel: "dev", lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}, true},
		{labels.Set{lodiav1alpha1.ControlPlaneLabel: "dev", lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent}, false},
		{labels.Set{lodiav1alpha1.ControlPlaneLabel: "dev", lodiav1alpha1.ComponentLabel: lodiav1alpha1.EtcdComponent}, true},
		{labels.Set{lodiav1alpha1.ComponentLabel: lodiav1alpha1.EtcdComponent}, false},
		{labels.Set{lodiav1alpha1.ControlPlaneLabel: "dev"}, false},
	} {
		if got := pods.Matches(c.labels); got != c.held {
			t.Errorf("the cache holds a Pod labelled %v: %t, want %t", c.labels, got, c.held)
		}
	}
}

func TestTheCacheHoldsEveryKindOfLodiaWhole(t *testing.T) {
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	held := map[reflect.Type]labels.Selector{}
	for obj, byObject := range options.ByObject {
		held[reflect.TypeOf(obj)] = byObject.Label
	}
	kinds := 0
	for gvk, typ := range operator.Scheme().AllKnownTypes() {
		if _, ok := reflect.TypeAssert[client.Object](reflect.New(typ)); !ok || gvk.Group != lodiav1alpha1.GroupVersion.Group {
			continue
		}
		kinds++
		if selector := held[reflect.PointerTo(typ)]; selector == nil || !selector.Empty() {
			t.Errorf("the cache holds %s by the label selector %v, want every object", gvk.Kind, selector)
		}
	}
	if kinds == 0 {
		t.Fatal("the scheme holds no kind of lodia.io")
	}
}

type watched struct {
	cache.Cache
	mu    sync.Mutex
	kinds map[string]bool
}

func (w *watched) GetInformer(ctx context.Context, obj client.Object, opts ...cache.InformerGetOption) (cache.Informer, error) {
	if len(opts) == 0 {
		kind, err := heldAs(obj)
		if err != nil {
			return nil, err
		}
		w.mu.Lock()
		w.kinds[kind] = true
		w.mu.Unlock()
	}
	return w.Cache.GetInformer(ctx, obj, opts...)
}

func (w *watched) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	kind, err := heldAs(obj)
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.kinds[kind] = true
	w.mu.Unlock()
	return w.Cache.Get(ctx, key, obj, opts...)
}

func heldAs(obj client.Object) (string, error) {
	gvk, err := apiutil.GVKForObject(obj, operator.Scheme())
	if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
		return "the metadata of " + gvk.String(), err
	}
	return gvk.String(), err
}

func TestTheKindsOnRecordAreThoseThatControllersWatchOrRead(t *testing.T) {
	cfg := start(t, append(gatewayAPI(t), backendTrafficPolicy(t))...)
	in := testInputs
	in.Served = operator.Served{GatewayAPI: true, BackendTrafficPolicy: true}
	kinds, err := operator.Kinds(in.Served)
	if err != nil {
		t.Fatal(err)
	}
	var recorded []string
	for _, k := range kinds {
		kind, err := heldAs(k.Object)
		if err != nil {
			t.Fatal(err)
		}
		recorded = append(recorded, kind)
	}
	slices.Sort(recorded)
	leftOut := map[string]bool{}
	for _, obj := range []client.Object{&lodiav1alpha1.DatastoreClass{}, &gatewayv1.Gateway{}, &lodiav1alpha1.KubeconfigRequest{}, &lodiav1alpha1.ComponentCredential{}} {
		kind, err := heldAs(obj)
		if err != nil {
			t.Fatal(err)
		}
		leftOut[kind] = true
	}
	options, err := operator.Cache(true, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	w := &watched{kinds: map[string]bool{}}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  operator.Scheme(),
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   options,
		NewCache: func(cfg *rest.Config, options cache.Options) (cache.Cache, error) {
			inner, err := cache.New(cfg, options)
			w.Cache = inner
			return w, err
		},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := operator.Setup(mgr, in); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	if err := mgr.GetClient().Create(t.Context(), &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "fast", Annotations: map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")}},
	}); err != nil {
		t.Fatal(err)
	}
	cp := createControlPlane(t, mgr.GetClient())
	testenv.Eventually(t, func() error {
		set := &appsv1.StatefulSet{}
		if err := mgr.GetAPIReader().Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}, set); err != nil {
			return err
		}
		if set.Annotations[lodiav1alpha1.EtcdSaysAnnotation] == "" {
			return errors.New("the members' controller has not passed yet")
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		var watches []string
		for _, kind := range slices.Sorted(maps.Keys(w.kinds)) {
			if !leftOut[kind] {
				watches = append(watches, kind)
			}
		}
		if !slices.Equal(watches, recorded) {
			return fmt.Errorf("the controllers watch or read %q, and on record are %q", watches, recorded)
		}
		return nil
	})
}

const cacheSyncTimeout = 3 * time.Second

const gatewayUnsupported = "the management cluster did not serve TLSRoute and Gateway at gateway.networking.k8s.io/v1 when the operator started, the only time it looks: restart the operator once they are served"

func TestWithoutTheGatewayAPIsCRDs(t *testing.T) {
	cfg := start(t)
	if served, err := operator.Discover(cfg); err != nil || served != (operator.Served{}) {
		t.Fatalf("Discover says %+v, %v without the CRDs, want neither served", served, err)
	}
	k8s, stopped := run(t, cfg, operator.Served{})
	expectAPass(t, k8s, stopped, lodiav1alpha1.ReasonGatewayUnsupported, gatewayUnsupported)
}

func TestTheOperatorStartsUnderItsRolesWithAndWithoutADiscoveryURL(t *testing.T) {
	for name, published := range map[string]operator.DiscoveryConfig{
		"without a URL or the right to read the write policy":  {},
		"with a URL and the chart's role for the write policy": {URL: "https://oidc.example.com/lodia", Namespace: "lodia-discovery"},
	} {
		t.Run(name, func(t *testing.T) {
			var policyRole *rbacv1.ClusterRole
			if published.URL != "" {
				policyRole = renderedPolicyRole(t, published)
			}
			cfg := start(t)
			in := testInputs
			in.Config.Discovery = published
			k8s, stopped := runAs(t, cfg, asTheOperator(t, cfg, policyRole), in)
			expectAPassOf(t, in, k8s, stopped, lodiav1alpha1.ReasonGatewayUnsupported, gatewayUnsupported)
		})
	}
}

func renderedPolicyRole(t *testing.T, published operator.DiscoveryConfig) *rbacv1.ClusterRole {
	t.Helper()
	helm, chart := chartWithoutDependencies(t)
	dir := t.TempDir()
	out, err := exec.CommandContext(t.Context(), helm, "template", "lodia", chart, "--kubeconfig", filepath.Join(dir, "none"), "--namespace", "lodia-system",
		"--show-only", "templates/discovery.yaml", "--set", "discovery.url="+published.URL, "--set", "discovery.namespace="+published.Namespace).Output()
	if err != nil {
		t.Fatalf("render the chart: %v", err)
	}
	reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(out)))
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			t.Fatal("the chart renders no ClusterRole lodia-discovery-policy")
		}
		if err != nil {
			t.Fatal(err)
		}
		role := &rbacv1.ClusterRole{}
		if err := yaml.Unmarshal(doc, role); err != nil {
			t.Fatal(err)
		}
		if role.Kind == "ClusterRole" && role.Name == "lodia-discovery-policy" {
			return role
		}
	}
}

func asTheOperator(t *testing.T, cfg *rest.Config, extra *rbacv1.ClusterRole) *rest.Config {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "charts", "lodia", "files", "rbac", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no generated ClusterRole: %v", err)
	}
	var roles []*rbacv1.ClusterRole
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		role := &rbacv1.ClusterRole{}
		if err := yaml.UnmarshalStrict(raw, role); err != nil {
			t.Fatal(err)
		}
		roles = append(roles, role)
	}
	if extra != nil {
		roles = append(roles, extra)
	}
	as, err := testenv.Impersonate(t.Context(), cfg, "lodia-operator", roles...)
	if err != nil {
		t.Fatalf("the operator's roles never took effect: %v", err)
	}
	return as
}

func TestWithTheGatewayAPIsCRDs(t *testing.T) {
	cfg := start(t, gatewayAPI(t)...)
	if served, err := operator.Discover(cfg); err != nil || served != (operator.Served{GatewayAPI: true}) {
		t.Fatalf("Discover says %+v, %v with the Gateway API's CRDs, want the Gateway API alone served", served, err)
	}
	k8s, stopped := run(t, cfg, operator.Served{GatewayAPI: true})
	expectAPass(t, k8s, stopped, lodiav1alpha1.ReasonGatewayNotFound, "Gateway gateways/edge does not exist")
}

func TestWithTheBackendTrafficPolicysCRD(t *testing.T) {
	cfg := start(t, append(gatewayAPI(t), backendTrafficPolicy(t))...)
	all := operator.Served{GatewayAPI: true, BackendTrafficPolicy: true}
	if served, err := operator.Discover(cfg); err != nil || served != all {
		t.Fatalf("Discover says %+v, %v with the Gateway API's CRDs and the policy's, want both served", served, err)
	}
	k8s, stopped := run(t, cfg, all)
	expectAPass(t, k8s, stopped, lodiav1alpha1.ReasonGatewayNotFound, "Gateway gateways/edge does not exist")
}

func TestTheGatewayAPIIsServedWithBothKindsAtV1(t *testing.T) {
	kinds := map[string]*apiextensionsv1.CustomResourceDefinition{}
	for _, crd := range gatewayAPI(t) {
		kinds[crd.Spec.Names.Kind] = crd
	}
	tlsRouteV1Alpha2 := kinds["TLSRoute"].DeepCopy()
	for i := range tlsRouteV1Alpha2.Spec.Versions {
		v := &tlsRouteV1Alpha2.Spec.Versions[i]
		v.Served, v.Storage = v.Name == "v1alpha2", v.Name == "v1alpha2"
	}
	for _, c := range []struct {
		name string
		crds []*apiextensionsv1.CustomResourceDefinition
	}{
		{"TLSRoute without Gateway", []*apiextensionsv1.CustomResourceDefinition{kinds["TLSRoute"]}},
		{"Gateway with TLSRoute at v1alpha2 alone", []*apiextensionsv1.CustomResourceDefinition{kinds["Gateway"], tlsRouteV1Alpha2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if served, err := operator.Discover(start(t, c.crds...)); err != nil || served.GatewayAPI {
				t.Errorf("Discover says %+v, %v, want the Gateway API not served", served, err)
			}
		})
	}
}

func TestAnUnreachableAPIServerIsAnError(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	if served, err := operator.Discover(&rest.Config{Host: gone.URL, Timeout: 5 * time.Second}); err == nil || served != (operator.Served{}) {
		t.Errorf("Discover says %+v, %v for %s, which refuses connections, want an error", served, err, gone.URL)
	}
}

func TestADiscoveryErrorIsAnError(t *testing.T) {
	for _, path := range []string{"/apis", "/apis/gateway.envoyproxy.io/v1alpha1"} {
		t.Run(path, func(t *testing.T) {
			cfg := rest.CopyConfig(start(t, gatewayAPI(t)...))
			var asked atomic.Bool
			cfg.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
				return roundTripper(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != path {
						return next.RoundTrip(req)
					}
					asked.Store(true)
					body := `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"ServiceUnavailable","code":503}`
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(body)),
						Request:    req,
					}, nil
				})
			}
			served, err := operator.Discover(cfg)
			if !asked.Load() || served != (operator.Served{}) || !apierrors.IsServiceUnavailable(err) || meta.IsNoMatchError(err) {
				t.Errorf("Discover says %+v, %v while %s answers 503 (asked: %t), want that error", served, err, path, asked.Load())
			}
		})
	}
}

func TestTheMetricsServeTheSamplesOfTheSamplerSetupReturns(t *testing.T) {
	cfg := start(t)
	member := testetcd.Start(t, testetcd.Config{})
	k8s, err := client.New(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	cp := createControlPlane(t, k8s)
	held := fake.NewClientBuilder().WithScheme(operator.Scheme()).WithObjects(cp).WithStatusSubresource(&appsv1.StatefulSet{}, &corev1.Pod{}).Build()
	class := &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "fast", UID: "class-of-the-sampler", Generation: 1},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")}},
	}
	if _, err := etcdtest.Apply(t.Context(), held, etcd.Inputs{ControlPlane: cp, Class: class}); err != nil {
		t.Fatal(err)
	}
	if err := etcdtest.Serve(t.Context(), held, cp.Namespace, cp.Name); err != nil {
		t.Fatal(err)
	}

	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     operator.Scheme(),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      options,
		Controller: config.Controller{SkipNameValidation: new(true), CacheSyncTimeout: cacheSyncTimeout},
	})
	if err != nil {
		t.Fatal(err)
	}
	sources, err := operator.Setup(mgr, testInputs)
	if err != nil {
		t.Fatal(err)
	}
	sources.Etcd.Cache = held
	sources.Etcd.EtcdClient = func(context.Context, string, *appsv1.StatefulSet, *corev1.Pod) (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{Endpoints: []string{member.ClientURL}, DialTimeout: 5 * time.Second})
	}
	collector, err := operator.Metrics(mgr.GetCache(), mgr.Elected(), testInputs, sources)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	testenv.Eventually(t, func() error {
		if got, ok := collector.EtcdSample(client.ObjectKeyFromObject(cp), cp.UID); !ok || !got.HasLeader {
			return fmt.Errorf("the metrics serve the sample %+v, %t, want the manager's sampler's, with its leader", got, ok)
		}
		return nil
	})
}

func TestEachControllerRunsTheWorkersOfItsKey(t *testing.T) {
	cfg := start(t)
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     operator.Scheme(),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      options,
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	in := testInputs
	in.Config.Controllers = operator.ControllersConfig{
		KubeconfigRequest: operator.ControllerConfig{ConcurrentSyncs: 22},
		Backup:            operator.ControllerConfig{ConcurrentSyncs: 24}, DatastoreSample: operator.ControllerConfig{ConcurrentSyncs: 25}, ControlPlane: operator.ControllerConfig{ConcurrentSyncs: 26},
		Tenant: operator.ControllerConfig{ConcurrentSyncs: 27}, Health: operator.ControllerConfig{ConcurrentSyncs: 28}, HealthNodes: operator.ControllerConfig{ConcurrentSyncs: 29},
		Rehearsal: operator.ControllerConfig{ConcurrentSyncs: 31}, ComponentCredential: operator.ControllerConfig{ConcurrentSyncs: 32},
		BackupRehearsal: operator.ControllerConfig{ConcurrentSyncs: 33}, DatastoreSpace: operator.ControllerConfig{ConcurrentSyncs: 34},
		DatastoreEncryption: operator.ControllerConfig{ConcurrentSyncs: 35}, DatastoreMembers: operator.ControllerConfig{ConcurrentSyncs: 36},
	}
	if _, err := operator.Setup(mgr, in); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	want := map[string]float64{
		"kubeconfigrequest": 22, datastore.BackupName: 24, datastore.SampleName: 25,
		controlplane.Name: 26, tenant.Name: 27, health.Name: 28, health.NodesName: 29, workloads.RehearsalName: 31, "componentcredential": 32, datastore.BackupRehearsalName: 33, datastore.SpaceName: 34, datastore.EncryptionName: 35, members.Name: 36,
	}
	testenv.Eventually(t, func() error {
		families, err := ctrlmetrics.Registry.Gather()
		if err != nil {
			return err
		}
		got := map[string]float64{}
		for _, family := range families {
			if family.GetName() == "controller_runtime_max_concurrent_reconciles" {
				for _, m := range family.GetMetric() {
					got[m.GetLabel()[0].GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
		var wrong []string
		for name, n := range want {
			if got[name] != n {
				wrong = append(wrong, fmt.Sprintf("%s runs %v workers, want %v", name, got[name], n))
			}
		}
		if len(wrong) > 0 {
			return errors.New(strings.Join(wrong, "; "))
		}
		return nil
	})
}

func TestSetupRefusesWithAnInformerGateOffBeforeItRegistersAnything(t *testing.T) {
	for _, gate := range []features.Feature{features.InOrderInformers, features.AtomicFIFO} {
		t.Run(string(gate), func(t *testing.T) {
			clientfeaturestesting.SetFeatureDuringTest(t, gate, false)
			if _, err := operator.Setup(nil, testInputs); err == nil || !strings.Contains(err.Error(), string(gate)) {
				t.Errorf("Setup with client-go's %s off returned %v, want a refusal naming the gate", gate, err)
			}
		})
	}
}

func TestSetupRefusesTheOperatorsNamespaceForDiscovery(t *testing.T) {
	in := testInputs
	in.Config.Discovery = operator.DiscoveryConfig{URL: "https://oidc.example.com", Namespace: in.OperatorNamespace}
	if _, err := operator.Setup(nil, in); err == nil || !strings.Contains(err.Error(), "discovery.namespace "+in.OperatorNamespace) {
		t.Errorf("Setup with the discovery namespace %s returned %v, want a refusal naming it", in.OperatorNamespace, err)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func start(t *testing.T, extra ...*apiextensionsv1.CustomResourceDefinition) *rest.Config {
	t.Helper()
	return startEnv(t, extra...).Config
}

func startEnv(t *testing.T, extra ...*apiextensionsv1.CustomResourceDefinition) *envtest.Environment {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "crds")},
		ErrorIfCRDPathMissing: true,
		CRDs:                  extra,
		UseExistingCluster:    new(false),
	}
	_, err := env.Start()
	t.Cleanup(func() { _ = env.Stop() })
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func gatewayAPI(t *testing.T) []*apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	module, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/gateway-api").Output()
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(strings.TrimSpace(string(module)), "config", "crd", "standard", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("the Gateway API module has no standard CRDs: %v", err)
	}
	var out []*apiextensionsv1.CustomResourceDefinition
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw)))
		for {
			doc, err := reader.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			crd := &apiextensionsv1.CustomResourceDefinition{}
			if err := yaml.Unmarshal(doc, crd); err != nil {
				t.Fatal(err)
			}
			if crd.Kind == "CustomResourceDefinition" {
				out = append(out, crd)
			}
		}
	}
	return out
}

func backendTrafficPolicy(t *testing.T) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "controller", "workloads", "testdata", "envoy-gateway", "gateway.envoyproxy.io_backendtrafficpolicies.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := yaml.Unmarshal(raw, crd); err != nil {
		t.Fatal(err)
	}
	return crd
}

func run(t *testing.T, cfg *rest.Config, served operator.Served) (client.Client, <-chan struct{}) {
	t.Helper()
	in := testInputs
	in.Served = served
	return runAs(t, cfg, cfg, in)
}

func runAs(t *testing.T, cfg, as *rest.Config, in operator.Inputs) (client.Client, <-chan struct{}) {
	t.Helper()
	scheme := operator.Scheme()
	options, err := operator.Cache(in.Served.GatewayAPI, in.Config.Discovery)
	if err != nil {
		t.Fatal(err)
	}
	options.ReaderFailOnMissingInformer = true
	mgr, err := ctrl.NewManager(as, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      options,
		Controller: config.Controller{SkipNameValidation: new(true), CacheSyncTimeout: cacheSyncTimeout},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := operator.Setup(mgr, in); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	var stopErr error
	go func() {
		stopErr = mgr.Start(ctx)
		close(stopped)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
		if stopErr != nil {
			t.Errorf("manager: %v", stopErr)
		}
	})
	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return k8s, stopped
}

var testInputs = operator.Inputs{Config: operator.DefaultConfig(), Version: "v0.0.0-test", SignerImage: "registry.example/lodia-signer:test", ExecImage: "registry.example/lodia-exec:test", EtcdHelperImage: "registry.example/lodia-etcd:test", OperatorNamespace: "lodia-system"}

func createControlPlane(t *testing.T, k8s client.Client) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "operator-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.38.1",
			Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				ParentRef: lodiav1alpha1.ParentReference{Name: "edge", Namespace: "gateways", SectionName: "tls"},
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.com", Konnectivity: "konnectivity.dev.example.com", Tunnel: "tunnel.dev.example.com"},
			}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func expectAPass(t *testing.T, k8s client.Client, stopped <-chan struct{}, reason, message string) {
	t.Helper()
	expectAPassOf(t, testInputs, k8s, stopped, reason, message)
}

func expectAPassOf(t *testing.T, in operator.Inputs, k8s client.Client, stopped <-chan struct{}, reason, message string) {
	t.Helper()
	cp := createControlPlane(t, k8s)
	revision, err := in.Revision()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		lodiav1alpha1.ConditionRoutesReady: message,
		lodiav1alpha1.ConditionReady:       "RoutesReady: " + message,
	}
	var last error
	if err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
			return false, err
		}
		last = nil
		for conditionType, message := range want {
			if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason || c.Message != message && !strings.HasPrefix(c.Message, message+"; also ") {
				last = errors.Join(last, fmt.Errorf("%s is %+v, want False %s %q", conditionType, c, reason, message))
			}
		}
		if cp.Status.Target == nil || cp.Status.Target.OperatorRevision != revision {
			last = errors.Join(last, fmt.Errorf("status.target is %+v, want the operator revision of the Inputs", cp.Status.Target))
		}
		return last == nil, nil
	}); err != nil {
		t.Fatalf("%v: %v", err, last)
	}
	select {
	case <-stopped:
		t.Fatal("the manager stopped")
	case <-time.After(cacheSyncTimeout + time.Second):
	}
}

func TestHealthsMetricsAreServedByLodiasCollectorAloneOnceElected(t *testing.T) {
	cfg := start(t)
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     operator.Scheme(),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      options,
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	sources, err := operator.Setup(mgr, testInputs)
	if err != nil {
		t.Fatal(err)
	}
	collector, err := operator.Metrics(mgr.GetCache(), mgr.Elected(), testInputs, sources)
	if err != nil {
		t.Fatal(err)
	}
	for name, gatherer := range map[string]prometheus.Gatherer{"controller-runtime's": ctrlmetrics.Registry, "the default": prometheus.DefaultGatherer} {
		families, err := gatherer.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if strings.HasPrefix(family.GetName(), "lodia_") {
				t.Errorf("%s registry serves %s beside Lodia's collector", name, family.GetName())
			}
		}
	}
	if n := testutil.CollectAndCount(collector); n != 0 {
		t.Errorf("before the election Lodia's collector serves %d series, want none", n)
	}

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	k8s, err := client.New(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "operator-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.38.1",
			Endpoint:   lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := map[string]any{"host": "127.0.0.1", "port": int64(listener.Addr().(*net.TCPAddr).Port)}
	_ = listener.Close()
	applyStatus(t, k8s, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{"apiServer": dead, "konnectivity": dead, "inCluster": dead}})
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(collector)
	var last error
	if err := wait.PollUntilContextTimeout(t.Context(), 200*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
		families, err := registry.Gather()
		if err != nil {
			return false, err
		}
		served := map[string]int{}
		var observed uint64
		var failed float64
		for _, family := range families {
			served[family.GetName()] = len(family.GetMetric())
			switch family.GetName() {
			case "lodia_health_nodes_sample_lag_seconds":
				observed = family.GetMetric()[0].GetHistogram().GetSampleCount()
			case "lodia_health_probe_failures_total":
				for _, m := range family.GetMetric() {
					if m.GetLabel()[0].GetValue() == lodiav1alpha1.MetricProbeAPI {
						failed = m.GetCounter().GetValue()
					}
				}
			}
		}
		if observed == 0 || failed == 0 || served["lodia_health_probe_failures_total"] != 4 {
			last = fmt.Errorf("the collector serves %v, with %d passes of health-nodes observed and %v failed probes of the public endpoint", served, observed, failed)
			return false, nil
		}
		return true, nil
	}); err != nil {
		t.Fatalf("%v: %v", err, last)
	}
}

func TestTheMetricsServeTheCountsOfTheSourcesHealthNodes(t *testing.T) {
	cfg := start(t)
	k8s, err := client.New(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	cp := createControlPlane(t, k8s)
	applyStatus(t, k8s, cp, "test/access", map[string]any{"conditions": []any{map[string]any{
		"type": lodiav1alpha1.ConditionAccessReady, "status": string(metav1.ConditionTrue), "reason": lodiav1alpha1.ReasonBound, "message": "set by the test",
		"observedGeneration": cp.Generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}}})
	kubeconfig, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"tenant": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"lodia": {ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}},
		Contexts:       map[string]*clientcmdapi.Context{"tenant": {Cluster: "tenant", AuthInfo: "lodia"}},
		CurrentContext: "tenant",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name), Namespace: cp.Namespace},
		Data:       map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfig},
	}); err != nil {
		t.Fatal(err)
	}
	nodes := &health.NodesReconciler{Client: k8s, Reader: k8s, Secrets: k8s, Timeout: 5 * time.Second, MaxNodes: 5000, Clock: clock.RealClock{}}
	if _, err := nodes.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := nodes.Counts(client.ObjectKeyFromObject(cp), cp.UID); !ok {
		t.Fatal("a pass with silentAfter 0 over a tenant that lists its nodes published no count")
	}
	collector, err := operator.Metrics(k8s, nil, testInputs, &operator.Sources{Health: &health.Reconciler{}, Nodes: nodes})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := collector.NodeCounts(client.ObjectKeyFromObject(cp), cp.UID); !ok {
		t.Error("the metrics serve no count of the Sources' health-nodes")
	}
}

func applyStatus(t *testing.T, k8s client.Client, cp *lodiav1alpha1.ControlPlane, owner string, status map[string]any) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     status,
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(owner), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}
