// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/gardener/etcd-druid/api/core/v1alpha1/crds"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/etcddruid"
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

func TestTheCacheHoldsTheRehearsalsCopiesAloneOfThePods(t *testing.T) {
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
		{labels.Set{lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}, false},
		{labels.Set{lodiav1alpha1.ControlPlaneLabel: "dev"}, false},
	} {
		if got := pods.Matches(c.labels); got != c.held {
			t.Errorf("the cache holds a Pod labelled %v: %t, want %t", c.labels, got, c.held)
		}
	}
}

const cacheSyncTimeout = 3 * time.Second

const gatewayUnsupported = "the management cluster did not serve TLSRoute and Gateway at gateway.networking.k8s.io/v1 when the operator started, the only time it looks: restart the operator once they are served"

func TestWithoutTheGatewayAPIsCRDs(t *testing.T) {
	cfg := start(t)
	if served, err := operator.Discover(cfg); err != nil || served != (operator.Served{}) {
		t.Fatalf("Discover says %+v, %v without the CRDs, want neither served", served, err)
	}
	options, err := operator.Cache(true, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: operator.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"}, Cache: options}); !meta.IsNoMatchError(err) {
		t.Errorf("a manager whose cache holds the Gateway API without its CRDs: %v, want no match", err)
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
	const user = "lodia-operator"
	admin, err := client.New(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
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
	for _, role := range roles {
		role.ResourceVersion = ""
		binding := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: role.Name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
		}
		for _, obj := range []client.Object{role, binding} {
			if err := admin.Create(t.Context(), obj); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:               user,
			ResourceAttributes: &authorizationv1.ResourceAttributes{Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Verb: "watch"},
		}}
		if err := admin.Create(ctx, review); err != nil {
			return false, err
		}
		return review.Status.Allowed, nil
	}); err != nil {
		t.Fatalf("the operator's roles never took effect: %v", err)
	}
	as := rest.CopyConfig(cfg)
	as.Impersonate = rest.ImpersonationConfig{UserName: user}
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
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{
		Name: contract.EtcdName(cp.Name), Namespace: cp.Namespace, UID: "etcd-of-dev",
		Annotations:     map[string]string{lodiav1alpha1.EtcdFormedAnnotation: "etcd-of-dev"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}}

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
	sources.Etcd.Cache = fake.NewClientBuilder().WithScheme(operator.Scheme()).WithObjects(cp, etcd).Build()
	sources.Etcd.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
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
		PKI: operator.ControllerConfig{Workers: 21}, KubeconfigRequest: operator.ControllerConfig{Workers: 22}, Datastore: operator.ControllerConfig{Workers: 23},
		Backup: operator.ControllerConfig{Workers: 24}, DatastoreSample: operator.ControllerConfig{Workers: 25}, Lifecycle: operator.ControllerConfig{Workers: 26},
		Tenant: operator.ControllerConfig{Workers: 27}, Health: operator.ControllerConfig{Workers: 28}, HealthNodes: operator.ControllerConfig{Workers: 29},
		Workloads: operator.ControllerConfig{Workers: 30}, Rehearsal: operator.ControllerConfig{Workers: 31},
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
		"pki": 21, "kubeconfigrequest": 22, datastore.Name: 23, datastore.BackupName: 24, datastore.SampleName: 25,
		lifecycle.Name: 26, tenant.Name: 27, health.Name: 28, health.NodesName: 29, workloads.Name: 30, workloads.RehearsalName: 31,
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

func TestSetupRefusesADiscoveryNamespaceOfTheOperatorsOrEtcdDruids(t *testing.T) {
	for _, namespace := range []string{testInputs.OperatorNamespace, testInputs.EtcdDruidNamespace} {
		in := testInputs
		in.Config.Discovery = operator.DiscoveryConfig{URL: "https://oidc.example.com", Namespace: namespace}
		if _, err := operator.Setup(nil, in); err == nil || !strings.Contains(err.Error(), "discovery.namespace "+namespace) {
			t.Errorf("Setup with the discovery namespace %s returned %v, want a refusal naming it", namespace, err)
		}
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
	manifests, err := crds.GetAll("1.35")
	if err != nil {
		t.Fatal(err)
	}
	var all []*apiextensionsv1.CustomResourceDefinition
	for name, manifest := range manifests {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := yaml.Unmarshal([]byte(manifest), crd); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		all = append(all, crd)
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "crds")},
		ErrorIfCRDPathMissing: true,
		CRDs:                  append(all, extra...),
		UseExistingCluster:    new(false),
	}
	// @todo Drop with testenv.Start's flag of the same gate.
	env.ControlPlane.GetAPIServer().Configure().Set("feature-gates", "StrictIPCIDRValidation=true")
	if _, err := env.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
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

var testInputs = operator.Inputs{Config: operator.DefaultConfig(), Version: "v0.0.0-test", SignerImage: "registry.example/lodia-signer:test", TunnelImage: "registry.example/lodia-tunnel:test", EtcdDruidVersion: "v0.39.2", EtcdDruidNamespace: "etcd-druid", EtcdDruidDeployment: "etcd-druid", EtcdDruidStatusSync: 15 * time.Second, OperatorNamespace: "lodia-system"}

func createControlPlane(t *testing.T, k8s client.Client) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "operator-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.37.1",
			Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				ParentRef: lodiav1alpha1.ParentReference{Name: "edge", Namespace: "gateways", SectionName: "tls"},
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.com", Konnectivity: "konnectivity.dev.example.com", Tunnel: "tunnel.dev.example.com"},
			}},
			Network: lodiav1alpha1.Network{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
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
			Version:  "v1.37.1",
			Endpoint: lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			Network:  lodiav1alpha1.Network{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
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

func TestTheSecretsOfTheAccessAreReadThroughOneReaderHealthAndTheEtcdSamplerShare(t *testing.T) {
	cfg := start(t)
	var named atomic.Int32
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(req *http.Request) (*http.Response, error) {
			if parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/"); req.Method == http.MethodGet && len(parts) == 6 && parts[2] == "namespaces" && parts[4] == "secrets" {
				named.Add(1)
			}
			return next.RoundTrip(req)
		})
	})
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
	if sources.Nodes.Secrets != sources.Health.Secrets {
		t.Errorf("health-nodes reads Secrets through %T, want health's %T", sources.Nodes.Secrets, sources.Health.Secrets)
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
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name}}
	ca, err := certs.NewCA("etcd", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue(certs.Profile{CommonName: "client", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := certs.CertPEM(leaf.Cert)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, err := certs.KeyPEM(leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	for _, secret := range []*corev1.Secret{
		{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-etcd-client", Labels: labels}, Data: map[string][]byte{corev1.TLSCertKey: certPEM, corev1.TLSPrivateKeyKey: keyPEM}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-etcd-ca", Labels: labels}, Data: map[string][]byte{lodiav1alpha1.CACertKey: caPEM}},
	} {
		if err := k8s.Create(t.Context(), secret); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		for _, name := range []string{"dev-etcd-client", "dev-etcd-ca"} {
			held := &metav1.PartialObjectMetadata{}
			held.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
			if err := mgr.GetCache().Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, held); err != nil {
				return err
			}
		}
		return nil
	})

	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdName(cp.Name), Namespace: cp.Namespace}}
	etcd.Spec.Etcd.ClientUrlTLS = &druidv1alpha1.TLSConfig{
		TLSCASecretRef:     druidv1alpha1.SecretReference{SecretReference: corev1.SecretReference{Name: "dev-etcd-ca"}},
		ClientTLSSecretRef: corev1.SecretReference{Name: "dev-etcd-client"},
	}
	store, err := sources.Etcd.Druid.Get(t.Context(), fake.NewClientBuilder().WithScheme(operator.Scheme()).WithObjects(etcd).Build(), cp)
	if err != nil {
		t.Fatal(err)
	}
	named.Store(0)
	for range 3 {
		c, err := sources.Etcd.EtcdClient(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
	}
	if got := named.Load(); got != 2 {
		t.Errorf("3 dials of the etcd sent %d reads of a Secret, want the 2 of the first, which the others did not repeat", got)
	}
	for _, name := range []string{"dev-etcd-client", "dev-etcd-ca"} {
		if err := sources.Health.Secrets.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, &corev1.Secret{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := named.Load(); got != 2 {
		t.Errorf("health's reader sent %d reads of the Secrets the etcd sampler had read, want none: the sampler reads through another reader", got-2)
	}
}
