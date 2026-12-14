// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"bytes"
	"flag"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/versions"
)

var updateGolden = flag.Bool("update-golden", false, "write testdata/render from the render instead of comparing with it")

func TestTheRenderIsPinned(t *testing.T) {
	images, ok := versions.For("v1.37.1")
	if !ok {
		t.Fatal("no images for v1.37.1")
	}
	tableTag := ":" + images.KonnectivityServer[strings.LastIndex(images.KonnectivityServer, ":")+1:]
	const tableTagInGolden = ":$konnectivity"
	for mode, c := range map[string]struct {
		endpoint lodiav1alpha1.Endpoint
		status   lodiav1alpha1.EndpointStatus
		audit    lodiav1alpha1.Audit
	}{
		"loadBalancer": {
			endpoint: lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			status:   lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}, Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 8132}, InCluster: lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443}},
		},
		"loadBalancer-ip": {
			endpoint: lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: "203.0.113.10"}},
			status:   lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}, Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 8132}, InCluster: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}},
		},
		"nodePort": {
			endpoint: lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			status:   lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "192.0.2.11", Port: 31443}, Konnectivity: lodiav1alpha1.HostPort{Host: "192.0.2.11", Port: 31132}, InCluster: lodiav1alpha1.HostPort{Host: "192.0.2.11", Port: 31443}},
		},
		"audit": {
			endpoint: lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			status:   lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}, Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 8132}, InCluster: lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443}},
			audit:    designsPolicy(),
		},
		"gateway": {
			endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				ParentRef: lodiav1alpha1.ParentReference{Name: "edge", Namespace: "gateways", SectionName: "tls"},
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"},
			}},
			status: lodiav1alpha1.EndpointStatus{
				APIServer:    lodiav1alpha1.HostPort{Host: "api.dev.example.test", Port: 443},
				Konnectivity: lodiav1alpha1.HostPort{Host: "konnectivity.dev.example.test", Port: 443},
				InCluster:    lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443},
				Tunnel:       lodiav1alpha1.HostPort{Host: "tunnel.dev.example.test", Port: 443},
			},
		},
	} {
		cp := &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"},
			Spec: lodiav1alpha1.ControlPlaneSpec{
				Version:    "v1.37.1",
				Endpoint:   c.endpoint,
				Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}, ClusterDomain: "cluster.local"},
				APIServer:  &lodiav1alpha1.APIServer{Audit: c.audit},
			},
		}
		var objects []any
		objects = append(objects, service(cp), konnectivityService(cp))
		written, _, err := configMaps(cp)
		if err != nil {
			t.Fatal(err)
		}
		if audited(cp) {
			objects = append(objects, named(written, cp, "audit-policy"))
		}
		objects = append(objects, named(written, cp, "scheduler-config"))
		if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
			for _, route := range routes(cp) {
				objects = append(objects, route)
			}
		}
		for _, p := range networkPolicies(cp, egress.Default()) {
			objects = append(objects, p)
		}
		for _, d := range (rendering{
			cp:          cp,
			images:      images,
			signerImage: "registry.example/lodia-signer:test",
			tunnelImage: "registry.example/lodia-tunnel:test",
			revision:    "v0.0.0-test+golden",
			endpoint:    &c.status,
			etcd:        []lodiav1alpha1.HostPort{{Host: "dev-etcd-client.team-a.svc", Port: 2379}},
			hashes:      map[string]string{apiServer: "api-hash", controllerManager: "cm-hash", scheduler: "scheduler-hash"},
			defaults:    chartDefaults(t),
			issuers:     []string{defaultURL},
		}).deployments() {
			objects = append(objects, d)
		}
		var rendered bytes.Buffer
		for _, obj := range objects {
			doc, err := yaml.Marshal(obj)
			if err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
			rendered.WriteString("---\n")
			rendered.Write(doc)
		}
		path := filepath.Join("testdata", "render", mode+".yaml")
		if *updateGolden {
			if err := os.WriteFile(path, bytes.ReplaceAll(rendered.Bytes(), []byte(tableTag), []byte(tableTagInGolden)), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		want = bytes.ReplaceAll(want, []byte(tableTagInGolden), []byte(tableTag))
		if !bytes.Equal(rendered.Bytes(), want) {
			t.Errorf("%s renders other bytes than %s, which would roll every tenant in that mode:\n%s", mode, path, rendered.Bytes())
		}
	}
}

func TestEveryContainerOfEveryPodRunsRestrictedOnAReadOnlyRoot(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.37.1",
			Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"},
			}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			APIServer:  &lodiav1alpha1.APIServer{Audit: designsPolicy()},
		},
	}
	r := copyRendering(t, cp, lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "api.dev.example.test", Port: 443}, InCluster: lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443}})
	pods := map[string]corev1.PodSpec{"copy": r.rehearsalCopy("v1.37.1", 1, resource.MustParse("4Gi"), members(t)).Spec}
	for _, d := range r.deployments() {
		pods[d.Name] = d.Spec.Template.Spec
	}
	wantPod := &corev1.PodSecurityContext{
		RunAsUser: new(int64(65532)), RunAsGroup: new(int64(65532)), RunAsNonRoot: new(true),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	containers := 0
	for name, pod := range pods {
		if !equality.Semantic.DeepEqual(pod.SecurityContext, wantPod) {
			t.Errorf("%s runs in the pod context %+v", name, pod.SecurityContext)
		}
		for _, c := range slices.Concat(pod.InitContainers, pod.Containers) {
			containers++
			want := &corev1.SecurityContext{AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true), Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
			if c.Name == apiServer {
				want.Capabilities.Add = []corev1.Capability{"NET_BIND_SERVICE"}
			}
			if !equality.Semantic.DeepEqual(c.SecurityContext, want) {
				t.Errorf("%s's %s runs in the context %+v, want %+v", name, c.Name, c.SecurityContext, want)
			}
		}
	}
	if want := 6 + 1 + 1 + 5; containers != want {
		t.Errorf("the pods hold %d containers, want %d", containers, want)
	}
}

func TestUnderTheDefaultsEveryContainerHasAMemoryLimitAndItsGoRuntime(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.37.1",
			Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"},
			}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			APIServer:  &lodiav1alpha1.APIServer{Audit: designsPolicy()},
		},
	}
	r := copyRendering(t, cp, lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "api.dev.example.test", Port: 443}, InCluster: lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443}})
	seen := map[string]bool{}
	for _, d := range r.deployments() {
		component := d.Labels[lodiav1alpha1.ComponentLabel]
		pod := d.Spec.Template.Spec
		for _, c := range slices.Concat(pod.InitContainers, pod.Containers) {
			seen[c.Name] = true
			limit := c.Resources.Limits.Memory()
			if limit.IsZero() {
				t.Errorf("%s's %s has no memory limit", d.Name, c.Name)
			}
			want := []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: strconv.FormatInt(limit.Value()/10*9, 10)}}
			if c.Name == component {
				want = append(want, corev1.EnvVar{Name: "GOGC", Value: "50"})
			}
			if !slices.Equal(c.Env, want) {
				t.Errorf("%s's %s runs with %v, want %v", d.Name, c.Name, c.Env, want)
			}
		}
	}
	if want := []string{"audit", "konnectivity-gate", "konnectivity-server", "kube-apiserver", "kube-controller-manager", "kube-scheduler", "lodia-signer", "lodia-tunnel"}; !slices.Equal(slices.Sorted(maps.Keys(seen)), want) {
		t.Errorf("the Deployments hold %v, want %v", slices.Sorted(maps.Keys(seen)), want)
	}
	r.defaults[scheduler] = lodiav1alpha1.Resources{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("32Mi")}}
	r.defaults["lodia-signer"] = lodiav1alpha1.Resources{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")}, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")}}
	if env := r.scheduler().Spec.Template.Spec.Containers[0].Env; !slices.Equal(env, []corev1.EnvVar{{Name: "GOGC", Value: "50"}}) {
		t.Errorf("the scheduler without a memory limit runs with %v, want GOGC alone", env)
	}
	for _, c := range r.apiServer().Spec.Template.Spec.InitContainers {
		if c.Name == "lodia-signer" && len(c.Env) != 0 {
			t.Errorf("the signer with a zero memory limit runs with %v, want no GOMEMLIMIT", c.Env)
		}
	}
	r.defaults[apiServer] = lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("10Gi")}}
	if env := r.apiServer().Spec.Template.Spec.Containers[0].Env; !slices.Equal(env, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "9663676416"}, {Name: "GOGC", Value: "50"}}) {
		t.Errorf("kube-apiserver under a limit of 10Gi runs with %v", env)
	}
}

func TestKonnectivityHasAServiceOfItsOwnInEveryModeThatPublishesEveryPod(t *testing.T) {
	lb := &lodiav1alpha1.LoadBalancerEndpoint{
		LoadBalancerClass:        "example.com/l4",
		LoadBalancerSourceRanges: []lodiav1alpha1.CIDR{"203.0.113.0/24", "198.51.100.0/24"},
		Annotations:              map[string]string{"example.com/api": "a"},
		Konnectivity:             &lodiav1alpha1.KonnectivityLoadBalancer{Annotations: map[string]string{"example.com/konnectivity": "k"}},
	}
	for mode, c := range map[string]struct {
		endpoint          lodiav1alpha1.Endpoint
		kind              corev1.ServiceType
		apiPorts          string
		class             string
		ranges            []string
		api, konnectivity map[string]string
	}{
		"loadBalancer": {lodiav1alpha1.Endpoint{LoadBalancer: lb}, corev1.ServiceTypeLoadBalancer, "https 443 https", "example.com/l4", []string{"203.0.113.0/24", "198.51.100.0/24"},
			map[string]string{"example.com/api": "a"}, map[string]string{"example.com/konnectivity": "k"}},
		"loadBalancer without konnectivity's annotations": {lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Annotations: map[string]string{"example.com/api": "a"}}}, corev1.ServiceTypeLoadBalancer, "https 443 https", "", nil,
			map[string]string{"example.com/api": "a"}, nil},
		"nodePort": {lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, corev1.ServiceTypeNodePort, "https 443 https", "", nil, nil, nil},
		"gateway": {lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"}}},
			corev1.ServiceTypeClusterIP, "https 443 https, tunnel 6444 tunnel", "", nil, nil, nil},
	} {
		t.Run(mode, func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}, Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: c.endpoint}}
			api, konnectivity := service(cp), konnectivityService(cp)
			ports := func(svc *corev1.Service) string {
				var out []string
				for _, p := range svc.Spec.Ports {
					out = append(out, fmt.Sprintf("%s %d %s", p.Name, p.Port, p.TargetPort.String()))
				}
				return strings.Join(out, ", ")
			}
			if got := ports(api); got != c.apiPorts || api.Spec.PublishNotReadyAddresses {
				t.Errorf("the API server's Service has the ports %s and publishNotReadyAddresses %t, want %s and false", got, api.Spec.PublishNotReadyAddresses, c.apiPorts)
			}
			if konnectivity.Name != "dev-konnectivity" || konnectivity.Spec.Type != c.kind || ports(konnectivity) != "konnectivity 8132 konnectivity" || !konnectivity.Spec.PublishNotReadyAddresses {
				t.Errorf("konnectivity's Service is %s of type %s with the ports %s and publishNotReadyAddresses %t", konnectivity.Name, konnectivity.Spec.Type, ports(konnectivity), konnectivity.Spec.PublishNotReadyAddresses)
			}
			if !maps.Equal(konnectivity.Spec.Selector, api.Spec.Selector) || konnectivity.Spec.Selector[lodiav1alpha1.ComponentLabel] != apiServer {
				t.Errorf("konnectivity's Service selects %v, the API server's %v", konnectivity.Spec.Selector, api.Spec.Selector)
			}
			if got := ptr.Deref(konnectivity.Spec.LoadBalancerClass, ""); got != c.class || !slices.Equal(konnectivity.Spec.LoadBalancerSourceRanges, c.ranges) {
				t.Errorf("konnectivity's Service has the class %q and the source ranges %v, want %q and %v", got, konnectivity.Spec.LoadBalancerSourceRanges, c.class, c.ranges)
			}
			if !maps.Equal(api.Annotations, c.api) || !maps.Equal(konnectivity.Annotations, c.konnectivity) {
				t.Errorf("the API server's Service has the annotations %v and konnectivity's %v, want %v and %v", api.Annotations, konnectivity.Annotations, c.api, c.konnectivity)
			}
		})
	}
}

func TestTheKonnectivityRouteIsBackedByKonnectivitysService(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}, Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
		Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"},
	}}}}
	var got []string
	for _, route := range routes(cp) {
		ref := route.Spec.Rules[0].BackendRefs[0]
		got = append(got, fmt.Sprintf("%s → %s:%d", route.Name, ref.Name, *ref.Port))
	}
	if want := []string{"dev-kube-apiserver → dev-kube-apiserver:443", "dev-konnectivity → dev-konnectivity:8132", "dev-tunnel → dev-kube-apiserver:6444"}; !slices.Equal(got, want) {
		t.Errorf("the routes are %q, want %q", got, want)
	}
}

func TestEachConfigMapRollsTheComponentThatMountsItAndNoOther(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: lodiav1alpha1.ControlPlaneSpec{APIServer: &lodiav1alpha1.APIServer{Audit: designsPolicy()}}}
	_, config, err := configMaps(cp)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"dev-egress-selector", "dev-authentication-config", "dev-audit-policy", "dev-scheduler-config"} {
		if !slices.ContainsFunc(config, func(c *corev1.ConfigMap) bool { return c.Name == name }) {
			t.Fatalf("the ConfigMaps are %v, without %s", config, name)
		}
	}
	mounted := map[string][]string{}
	for _, d := range (rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, etcd: []lodiav1alpha1.HostPort{{Host: "dev-etcd-client.team.svc", Port: 2379}}, issuers: []string{defaultURL}}).deployments() {
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.ConfigMap != nil {
				mounted[v.ConfigMap.Name] = append(mounted[v.ConfigMap.Name], d.Labels[lodiav1alpha1.ComponentLabel])
			}
		}
	}
	before := restartHashes(cp.Name, nil, config)
	for i, c := range config {
		if len(mounted[c.Name]) == 0 {
			t.Errorf("no Deployment mounts %s", c.Name)
		}
		changed := slices.Clone(config)
		changed[i] = c.DeepCopy()
		for key := range changed[i].Data {
			changed[i].Data[key] += "\n"
		}
		after := restartHashes(cp.Name, nil, changed)
		for _, component := range components {
			if rolls, mounts := after[component] != before[component], slices.Contains(mounted[c.Name], component); rolls != mounts {
				t.Errorf("a change to %s rolls %s: %t, while its pods mount it: %t", c.Name, component, rolls, mounts)
			}
		}
	}
}

func TestTheWatchAdmitsTheSecretsAPassReadsAndNoOther(t *testing.T) {
	all := []lodiav1alpha1.Secret{
		lodiav1alpha1.CABundleSecret, lodiav1alpha1.ClientCASecret, lodiav1alpha1.FrontProxyCASecret, lodiav1alpha1.EtcdCASecret,
		lodiav1alpha1.KubeletSignerSecret, lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.APIServerKubeletClientSecret, lodiav1alpha1.APIServerEtcdClientSecret,
		lodiav1alpha1.FrontProxyClientSecret, lodiav1alpha1.KonnectivityServerSecret, lodiav1alpha1.TunnelServingSecret, lodiav1alpha1.TunnelCASecret, lodiav1alpha1.TunnelClientSecret,
		lodiav1alpha1.KonnectivityKubeconfigSecret, lodiav1alpha1.ControllerManagerKubeconfigSecret, lodiav1alpha1.SchedulerKubeconfigSecret,
		lodiav1alpha1.LodiaKubeconfigSecret, lodiav1alpha1.AdminKubeconfigSecret, lodiav1alpha1.ServiceAccountKeysSecret, lodiav1alpha1.EncryptionConfigSecret,
		lodiav1alpha1.EtcdBackupSecret,
	}
	for discovery, want := range map[string][]string{
		"":                           {"dev-ca-bundle", "dev-client-ca", "dev-etcd-ca", "dev-konnectivity-server"},
		"https://issuer.example.com": {"dev-ca-bundle", "dev-client-ca", "dev-etcd-ca", "dev-konnectivity-server", "dev-sa-keys"},
	} {
		r := &Reconciler{DiscoveryURL: discovery}
		var admitted []string
		for _, s := range all {
			secret := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: s.Name("dev"), Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}}}
			if r.watches(secret) {
				admitted = append(admitted, secret.Name)
			}
			secret.Labels = nil
			if r.watches(secret) {
				t.Errorf("the watch admits %s without its label", secret.Name)
			}
		}
		if slices.Sort(admitted); !slices.Equal(admitted, want) {
			t.Errorf("with discovery.url %q the watch admits %v, want %v", discovery, admitted, want)
		}
	}
}

func TestAScoringStrategyRollsTheSchedulerAloneAndOnlyAChangeOfItDoes(t *testing.T) {
	strategy := func(kind lodiav1alpha1.ScoringStrategyType, weight int64) lodiav1alpha1.NodeResourcesFit {
		return lodiav1alpha1.NodeResourcesFit{ScoringStrategy: lodiav1alpha1.ScoringStrategy{Type: kind, Resources: []lodiav1alpha1.ScoringResource{{Name: "cpu", Weight: weight}, {Name: "memory", Weight: 1}}}}
	}
	hashesOf := func(fit lodiav1alpha1.NodeResourcesFit) map[string]string {
		cp := &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
			Spec:       lodiav1alpha1.ControlPlaneSpec{APIServer: &lodiav1alpha1.APIServer{Audit: designsPolicy()}, Scheduler: &lodiav1alpha1.Scheduler{NodeResourcesFit: fit}},
		}
		_, config, err := configMaps(cp)
		if err != nil {
			t.Fatal(err)
		}
		return restartHashes(cp.Name, nil, config)
	}
	none, most := hashesOf(lodiav1alpha1.NodeResourcesFit{}), hashesOf(strategy("MostAllocated", 1))
	for name, c := range map[string]struct {
		before, after map[string]string
		rolls         bool
	}{
		"a strategy named":          {none, most, true},
		"the type changed":          {most, hashesOf(strategy("LeastAllocated", 1)), true},
		"a weight changed":          {most, hashesOf(strategy("MostAllocated", 2)), true},
		"the same strategy again":   {most, hashesOf(strategy("MostAllocated", 1)), false},
		"the strategy taken away":   {most, hashesOf(lodiav1alpha1.NodeResourcesFit{}), true},
		"no strategy before or now": {none, hashesOf(lodiav1alpha1.NodeResourcesFit{}), false},
	} {
		for _, component := range components {
			if rolled, only := c.after[component] != c.before[component], component == scheduler && c.rolls; rolled != only {
				t.Errorf("%s: %s rolls: %t, want %t", name, component, rolled, only)
			}
		}
	}
}

func TestTheSchedulerReadsItsFileAndItsKubeconfigWhereItsPodsMountThemAndTakesNoKubeconfigFlag(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}}
	written, _, err := configMaps(cp)
	if err != nil {
		t.Fatal(err)
	}
	file := named(written, cp, "scheduler-config")
	if file == nil || written[len(written)-1] != file || len(file.Data) != 1 {
		t.Fatalf("the ConfigMaps are %v, want dev-scheduler-config last, with one key", written)
	}
	pod := (rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}}).scheduler().Spec.Template.Spec
	mountedAt := func(source func(corev1.Volume) bool) string {
		for _, v := range pod.Volumes {
			if !source(v) {
				continue
			}
			for _, m := range pod.Containers[0].VolumeMounts {
				if m.Name == v.Name {
					return m.MountPath
				}
			}
		}
		return ""
	}
	kubeconfigDir := mountedAt(func(v corev1.Volume) bool {
		return v.Secret != nil && v.Secret.SecretName == lodiav1alpha1.SchedulerKubeconfigSecret.Name(cp.Name)
	})
	configDir := mountedAt(func(v corev1.Volume) bool { return v.ConfigMap != nil && v.ConfigMap.Name == file.Name })
	var config struct {
		ClientConnection struct {
			Kubeconfig string `json:"kubeconfig"`
		} `json:"clientConnection"`
	}
	for key, data := range file.Data {
		if err := yaml.Unmarshal([]byte(data), &config); err != nil {
			t.Fatal(err)
		}
		if kubeconfigDir == "" || config.ClientConnection.Kubeconfig != kubeconfigDir+"/"+lodiav1alpha1.KubeconfigKey {
			t.Errorf("the file names the kubeconfig %q, while the pods mount its Secret at %q", config.ClientConnection.Kubeconfig, kubeconfigDir)
		}
		if command := pod.Containers[0].Command; configDir == "" || !slices.Contains(command, "--config="+configDir+"/"+key) {
			t.Errorf("kube-scheduler runs %v, while the pods mount its file at %q", command, configDir)
		}
	}
	if i := slices.IndexFunc(pod.Containers[0].Command, func(arg string) bool { return strings.HasPrefix(arg, "--kubeconfig=") }); i >= 0 {
		t.Errorf("kube-scheduler runs %s, which it ignores beside --config", pod.Containers[0].Command[i])
	}
}

func TestTheSchedulersFileWithoutAScoringStrategyIsTheKubeconfigAloneWhateverElseTheSpecSetsOfIt(t *testing.T) {
	const want = `{"apiVersion":"kubescheduler.config.k8s.io/v1","kind":"KubeSchedulerConfiguration","clientConnection":{"kubeconfig":"/etc/lodia/kubeconfig/kubeconfig"}}`
	for name, scheduler := range map[string]*lodiav1alpha1.Scheduler{
		"no scheduler":       nil,
		"an empty scheduler": {},
		"its other fields": {
			ExtraArgs:    []lodiav1alpha1.Arg{{Name: "v", Value: new(lodiav1alpha1.FlagValue("2"))}},
			FeatureGates: map[string]bool{"A": true},
		},
	} {
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: lodiav1alpha1.ControlPlaneSpec{Scheduler: scheduler}}
		written, hashed, err := configMaps(cp)
		if err != nil {
			t.Fatal(err)
		}
		for _, configs := range [][]*corev1.ConfigMap{written, hashed} {
			if got := named(configs, cp, "scheduler-config").Data["scheduler-config.json"]; got != want {
				t.Errorf("%s: the scheduler's file is\n%s\nwant\n%s", name, got, want)
			}
		}
	}
}

func TestAnExtraArgumentNeverReplacesAFlagLodiaSets(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			APIServer: &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{
				{Name: "endpoint-reconciler-type", Value: new(lodiav1alpha1.FlagValue("lease"))},
				{Name: "shutdown-delay-duration", Value: new(lodiav1alpha1.FlagValue("70s"))},
				{Name: "enable-admission-plugins", Value: new(lodiav1alpha1.FlagValue("PodSecurity"))},
				{Name: "event-ttl", Value: new(lodiav1alpha1.FlagValue("2h"))},
			}},
			ControllerManager: &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "leader-elect", Value: new(lodiav1alpha1.FlagValue("false"))}, {Name: "node-monitor-grace-period", Value: new(lodiav1alpha1.FlagValue("40s"))}, {Name: "controllers", Value: new(lodiav1alpha1.FlagValue("-ttl-controller"))}}},
		},
	}
	r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, etcd: []lodiav1alpha1.HostPort{{Host: "dev-etcd-client.team.svc", Port: 2379}}, issuers: []string{defaultURL}}
	for component, want := range map[string][]string{
		"kube-apiserver":          {"--endpoint-reconciler-type=none", "--shutdown-delay-duration=0s", "--enable-admission-plugins=NodeRestriction,PodSecurity", "--event-ttl=2h"},
		"kube-controller-manager": {"--leader-elect=true", "--node-monitor-grace-period=60s", "--controllers=*,bootstrap-signer-controller,token-cleaner-controller,-ttl-controller"},
	} {
		d := map[string]func() *appsv1.Deployment{"kube-apiserver": r.apiServer, "kube-controller-manager": r.controllerManager}[component]()
		command := d.Spec.Template.Spec.Containers[0].Command
		for _, flag := range want {
			if !slices.Contains(command, flag) {
				t.Errorf("%s runs %v, without %s", component, command, flag)
			}
		}
	}
}

func TestTheControllerManagerSignsForTheLifetimeExtraArgsGivesElseForLodias(t *testing.T) {
	for name, c := range map[string]struct {
		args []lodiav1alpha1.Arg
		want string
	}{
		"no extra arguments":      {want: "--cluster-signing-duration=720h0m0s"},
		"an unrelated argument":   {args: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("100"))}}, want: "--cluster-signing-duration=720h0m0s"},
		"a shorter lifetime":      {args: []lodiav1alpha1.Arg{{Name: "cluster-signing-duration", Value: new(lodiav1alpha1.FlagValue("24h"))}}, want: "--cluster-signing-duration=24h"},
		"the least a CSR may ask": {args: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("100"))}, {Name: "cluster-signing-duration", Value: new(lodiav1alpha1.FlagValue("10m"))}}, want: "--cluster-signing-duration=10m"},
	} {
		cp := &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
			Spec: lodiav1alpha1.ControlPlaneSpec{
				Networking:        lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
				ControllerManager: &lodiav1alpha1.Component{ExtraArgs: c.args},
			},
		}
		r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, etcd: []lodiav1alpha1.HostPort{{Host: "dev-etcd-client.team.svc", Port: 2379}}, issuers: []string{defaultURL}}
		var got []string
		for _, flag := range r.controllerManager().Spec.Template.Spec.Containers[0].Command {
			if strings.HasPrefix(flag, "--cluster-signing-duration") {
				got = append(got, flag)
			}
		}
		if !slices.Equal(got, []string{c.want}) {
			t.Errorf("%s: the controller manager runs with %v, want %s once", name, got, c.want)
		}
	}
}

func TestExtraArgumentsRenderInTheOrderOfTheirNamesWhateverTheirOrderInTheList(t *testing.T) {
	args := []lodiav1alpha1.Arg{
		{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("800"))},
		{Name: "event-ttl", Value: new(lodiav1alpha1.FlagValue("2h"))},
		{Name: "enable-admission-plugins", Value: new(lodiav1alpha1.FlagValue("PodSecurity"))},
		{Name: "max-mutating-requests-inflight", Value: new(lodiav1alpha1.FlagValue("400"))},
	}
	command := func(args []lodiav1alpha1.Arg) []string {
		cp := &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
			Spec: lodiav1alpha1.ControlPlaneSpec{
				Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
				APIServer:  &lodiav1alpha1.APIServer{ExtraArgs: args},
			},
		}
		r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, etcd: []lodiav1alpha1.HostPort{{Host: "dev-etcd-client.team.svc", Port: 2379}}, issuers: []string{defaultURL}}
		return r.apiServer().Spec.Template.Spec.Containers[0].Command
	}
	given := command(args)
	reversed := slices.Clone(args)
	slices.Reverse(reversed)
	if got := command(reversed); !slices.Equal(given, got) {
		t.Errorf("the list reversed renders %v, the list as given %v", got, given)
	}
	var names []string
	for _, flag := range given[1:] {
		name, _, _ := strings.Cut(strings.TrimPrefix(flag, "--"), "=")
		names = append(names, name)
	}
	if !slices.IsSorted(names) {
		t.Errorf("kube-apiserver runs %v, its flags out of the order of their names", given)
	}
}

func TestKubeAPIServerRunsWithoutProfilingWhateverItsReplicasAndSoDoesTheRehearsalsCopy(t *testing.T) {
	for name, spec := range map[string]lodiav1alpha1.ControlPlaneSpec{
		"a single replica": {},
		"high availability": {
			HighAvailability: lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"},
		},
	} {
		spec.Version = "v1.37.1"
		spec.Endpoint = lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}
		spec.Networking = lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}}
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: spec}
		r := copyRendering(t, cp, lodiav1alpha1.EndpointStatus{})
		for what, command := range map[string][]string{
			"the API server": r.apiServer().Spec.Template.Spec.Containers[0].Command,
			"the copy":       r.rehearsalCopy("v1.37.1", 3, resource.MustParse("4Gi"), members(t)).Spec.Containers[0].Command,
		} {
			if !slices.Contains(command, "--profiling=false") {
				t.Errorf("%s of %s runs %v, without --profiling=false", what, name, command)
			}
		}
	}
}

func TestOnlyAHighlyAvailableControlPlaneHasAPodDisruptionBudgetForEachComponent(t *testing.T) {
	var all []string
	for _, component := range components {
		all = append(all, deploymentName("dev", component))
	}
	for name, c := range map[string]struct {
		availability lodiav1alpha1.HighAvailability
		want         []string
	}{
		"a single replica":  {lodiav1alpha1.HighAvailability{}, nil},
		"high availability": {lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}, all},
	} {
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: lodiav1alpha1.ControlPlaneSpec{HighAvailability: c.availability}}
		var got []string
		for _, budget := range podDisruptionBudgets(cp) {
			got = append(got, budget.Name)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("a ControlPlane with %s has the PodDisruptionBudgets %v, want %v", name, got, c.want)
		}
	}
}

func TestAvailabilityIsAReadyReplicaOfEachComponent(t *testing.T) {
	deployment := func(component string, replicas, ready int32, timedOut bool) *appsv1.Deployment {
		d := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-" + component, Labels: map[string]string{lodiav1alpha1.ComponentLabel: component}, Generation: 2},
			Spec:       appsv1.DeploymentSpec{Replicas: new(replicas)},
			Status:     appsv1.DeploymentStatus{ObservedGeneration: 2, ReadyReplicas: ready},
		}
		if timedOut {
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}
		}
		return d
	}
	stale := deployment(apiServer, 2, 2, true)
	stale.Status.ObservedGeneration = 1
	stale0 := deployment(apiServer, 2, 0, true)
	stale0.Status.ObservedGeneration = 1
	const held = "kube-controller-manager is held at 0 replicas until the restore is released: spec.restoreFrom.release is Pending"
	for _, row := range []struct {
		name        string
		deployments []*appsv1.Deployment
		held, want  string
	}{
		{"every replica ready", []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)}, "",
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"a held controller manager", []*appsv1.Deployment{deployment(apiServer, 2, 1, false), deployment(controllerManager, 0, 0, false), deployment(scheduler, 2, 2, false)}, held,
			"True Ready kube-apiserver has 1 of 2 replicas ready; " + held},
		{"a held controller manager beside an unavailable scheduler", []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 0, 0, false), deployment(scheduler, 2, 0, false)}, held,
			"False Unavailable " + held + "; kube-scheduler has 0 of 2 replicas ready"},
		{"a scheduler at 0 beside a held controller manager", []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 0, 0, false), deployment(scheduler, 0, 0, false)}, held,
			"False Unavailable " + held},
		{"a released controller manager", []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)}, held,
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"one API server of two ready", []*appsv1.Deployment{deployment(apiServer, 2, 1, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)}, "",
			"True Ready kube-apiserver has 1 of 2 replicas ready"},
		{"a surge", []*appsv1.Deployment{deployment(apiServer, 2, 4, false), deployment(controllerManager, 1, 1, false), deployment(scheduler, 1, 2, false)}, "",
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"a scheduler without a ready replica", []*appsv1.Deployment{deployment(apiServer, 2, 1, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 0, false)}, "",
			"False Unavailable kube-apiserver has 1 of 2 replicas ready; kube-scheduler has 0 of 2 replicas ready"},
		{"a rollout past its deadline", []*appsv1.Deployment{deployment(apiServer, 2, 2, true), deployment(controllerManager, 2, 1, false), deployment(scheduler, 2, 2, false)}, "",
			"True ProgressDeadlineExceeded the rollout of Deployment dev-kube-apiserver passed its progress deadline; kube-controller-manager has 1 of 2 replicas ready"},
		{"a deadline of a generation not observed", []*appsv1.Deployment{stale, deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)}, "",
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"a deadline and no ready replica", []*appsv1.Deployment{deployment(apiServer, 2, 0, true), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)}, "",
			"False ProgressDeadlineExceeded the rollout of Deployment dev-kube-apiserver passed its progress deadline; kube-apiserver has 0 of 2 replicas ready"},
		{"a deadline of a generation not observed with no ready replica", []*appsv1.Deployment{stale0, deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)}, "",
			"False Unavailable kube-apiserver has 0 of 2 replicas ready"},
		{"a scheduler without a Deployment", []*appsv1.Deployment{deployment(apiServer, 2, 1, false), deployment(controllerManager, 2, 2, false)}, "",
			"False Unavailable kube-apiserver has 1 of 2 replicas ready; kube-scheduler has no Deployment"},
	} {
		c := availability(row.deployments, row.held, false, nil)
		if got := fmt.Sprintf("%s %s %s", c.Status, c.Reason, c.Message); got != row.want {
			t.Errorf("%s: APIServerReady is %q, want %q", row.name, got, row.want)
		}
	}
	for _, row := range []struct {
		name        string
		deployments []*appsv1.Deployment
		held        bool
		want        string
	}{
		{name: "a controller manager with no ready replica under a hold", deployments: []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 2, false)}, held: true,
			want: "True Ready kube-controller-manager has 0 of 1 replicas ready while Health holds its leader Lease"},
		{name: "the same without the hold", deployments: []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 2, false)},
			want: "False Unavailable kube-controller-manager has 0 of 1 replicas ready"},
		{name: "a controller manager with a ready replica under a hold is counted as usual", deployments: []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 2, 1, false), deployment(scheduler, 2, 2, false)}, held: true,
			want: "True Ready kube-controller-manager has 1 of 2 replicas ready"},
		{name: "an API server with no ready replica under a hold", deployments: []*appsv1.Deployment{deployment(apiServer, 2, 0, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 2, false)}, held: true,
			want: "False Unavailable kube-apiserver has 0 of 2 replicas ready; kube-controller-manager has 0 of 1 replicas ready while Health holds its leader Lease"},
		{name: "a scheduler with no ready replica under a hold", deployments: []*appsv1.Deployment{deployment(apiServer, 2, 2, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 0, false)}, held: true,
			want: "False Unavailable kube-controller-manager has 0 of 1 replicas ready while Health holds its leader Lease; kube-scheduler has 0 of 2 replicas ready"},
	} {
		c := availability(row.deployments, "", row.held, nil)
		if got := fmt.Sprintf("%s %s %s", c.Status, c.Reason, c.Message); got != row.want {
			t.Errorf("%s: APIServerReady is %q, want %q", row.name, got, row.want)
		}
	}
}

func TestUpdatedCountsAvailableReplicasOfTheCurrentTemplate(t *testing.T) {
	for _, row := range []struct {
		name                                string
		observed                            bool
		replicas, updated, ready, available int32
		want                                string
	}{
		{"a template not observed", false, 2, 2, 2, 2, "2/2/absent"},
		{"a surge starts", true, 4, 2, 2, 2, "2/2/0"},
		{"one new replica available", true, 3, 2, 3, 2, "2/2/1"},
		{"both new available, the old ones going", true, 4, 2, 4, 4, "2/2/2"},
		{"rolled out", true, 2, 2, 2, 2, "2/2/2"},
		{"new replicas that never start", true, 4, 2, 2, 2, "2/2/0"},
		{"a replica lost", true, 2, 2, 1, 1, "2/1/1"},
	} {
		d := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Generation: 3},
			Spec:       appsv1.DeploymentSpec{Replicas: new(int32(2))},
			Status:     appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: row.replicas, UpdatedReplicas: row.updated, ReadyReplicas: row.ready, AvailableReplicas: row.available},
		}
		if row.observed {
			d.Status.ObservedGeneration = 3
		}
		count := rolloutCount(d)
		updated := "absent"
		if count.UpdatedReplicas != nil {
			updated = fmt.Sprint(*count.UpdatedReplicas)
		}
		if got := fmt.Sprintf("%d/%d/%s", ptr.Deref(count.DesiredReplicas, -1), ptr.Deref(count.ReadyReplicas, -1), updated); got != row.want {
			t.Errorf("%s: total/ready/updated %s, want %s", row.name, got, row.want)
		}
	}
}

func platformNetwork(blocked ...string) egress.Network {
	n := egress.Default()
	for _, cidr := range blocked {
		n.BlockCIDRs = append(n.BlockCIDRs, netip.MustParsePrefix(cidr))
	}
	n.APIServerEgress = []networkingv1.NetworkPolicyEgressRule{{
		To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: "issuer"}}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(8443))}},
	}}
	n.StoreEgress = []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.20.0.0/16"}}}}}
	return n
}

func TestEachPolicyHoldsItsPodsWholeEgress(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}, Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}}}
	for _, blocked := range [][]string{nil, {"203.0.113.0/24", "2001:db8::/32"}, {"0.0.0.0/0"}, {"0.0.0.0/0", "::/0"}} {
		network := platformNetwork(blocked...)
		apiServers := networkingv1.NetworkPolicyEgressRule{
			To:    []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: service(cp).Spec.Selector}}},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(6443))}},
		}
		beyond := append(network.Public(), network.APIServerEgress...)
		want := map[string][]networkingv1.NetworkPolicyEgressRule{
			deploymentName(cp.Name, apiServer):         append(append(network.DNS(), apiServers, etcddruid.ClientEgress(cp)), beyond...),
			deploymentName(cp.Name, controllerManager): append(network.DNS(), apiServers),
			deploymentName(cp.Name, scheduler):         append(network.DNS(), apiServers),
			copyName(cp.Name):                          append(network.DNSOverUDP(), etcddruid.ClientEgress(cp)),
		}
		policies := append(networkPolicies(cp, network), copyPolicy(cp, "lodia-system", network))
		if len(policies) != len(want) {
			t.Fatalf("%d policies, want %d", len(policies), len(want))
		}
		for _, p := range policies {
			if !equality.Semantic.DeepEqual(p.Spec.Egress, want[p.Name]) {
				t.Errorf("with %v blocked %s's egress is %+v, want %+v", blocked, p.Name, p.Spec.Egress, want[p.Name])
			}
			if !slices.Equal(p.Spec.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}) {
				t.Errorf("%s has the types %v, want Ingress and Egress", p.Name, p.Spec.PolicyTypes)
			}
			for _, rule := range p.Spec.Egress {
				if len(rule.To) == 0 && len(rule.Ports) == 0 {
					t.Errorf("with %v blocked %s holds a rule with neither a peer nor a port", blocked, p.Name)
				}
				for _, peer := range rule.To {
					if peer.IPBlock == nil {
						continue
					}
					if prefix := netip.MustParsePrefix(peer.IPBlock.CIDR); prefix.Bits() == 0 || len(peer.IPBlock.Except) > 0 {
						t.Errorf("with %v blocked %s admits %+v", blocked, p.Name, peer.IPBlock)
					}
				}
			}
		}
	}
}

func TestTheAPIServersPodsAreReachedByTheAPIServicesSelector(t *testing.T) {
	for _, endpoint := range []lodiav1alpha1.Endpoint{
		{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
		{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
		{Gateway: lodiav1alpha1.GatewayEndpoint{ParentRef: lodiav1alpha1.ParentReference{Name: "edge"}}},
	} {
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}, Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: endpoint}}
		for _, p := range networkPolicies(cp, egress.Default()) {
			var peers []map[string]string
			for _, rule := range p.Spec.Egress {
				if len(rule.Ports) == 1 && rule.Ports[0].Port.IntValue() == 6443 {
					for _, peer := range rule.To {
						peers = append(peers, peer.PodSelector.MatchLabels)
					}
				}
			}
			if len(peers) != 1 || !maps.Equal(peers[0], service(cp).Spec.Selector) {
				t.Errorf("%s reaches port 6443 of the pods %v, want those the API Service selects, %v", p.Name, peers, service(cp).Spec.Selector)
			}
		}
	}
}

func designsPolicy() lodiav1alpha1.Audit {
	return lodiav1alpha1.Audit{Policy: lodiav1alpha1.AuditPolicy{
		OmitStages:        []lodiav1alpha1.AuditStage{"RequestReceived"},
		OmitManagedFields: true,
		Rules: []lodiav1alpha1.AuditPolicyRule{
			{Level: "Metadata", Resources: []lodiav1alpha1.AuditGroupResources{{Group: "", Resources: []string{"secrets", "configmaps"}}}},
			{Level: "None", NonResourceURLs: []string{"/healthz*", "/livez*", "/readyz*"}},
			{Level: "Metadata"},
		},
	}}
}
