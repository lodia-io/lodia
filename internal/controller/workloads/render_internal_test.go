// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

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
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/versions"
	"go.lodia.io/lodia/internal/volumewatch"
)

var updateGolden = flag.Bool("update-golden", false, "write testdata/render from the render instead of comparing with it")

func TestTheRenderIsPinned(t *testing.T) {
	t.Parallel()
	images, ok := versions.For("v1.38.1")
	if !ok {
		t.Fatal("no images for v1.38.1")
	}
	tableTag := ":" + images.KonnectivityServer[strings.LastIndex(images.KonnectivityServer, ":")+1:]
	const tableTagInGolden = ":$konnectivity"
	for mode, c := range map[string]struct {
		endpoint  lodiav1alpha1.Endpoint
		status    lodiav1alpha1.EndpointStatus
		audit     lodiav1alpha1.Audit
		admission lodiav1alpha1.Admission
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
		"audit-admission": {
			endpoint:  lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			status:    lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}, Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 8132}, InCluster: lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443}},
			audit:     designsPolicy(),
			admission: designsAdmission(),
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
				Version:    "v1.38.1",
				Endpoint:   c.endpoint,
				Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}, ClusterDomain: "cluster.local"},
				APIServer:  &lodiav1alpha1.APIServer{Audit: c.audit, Admission: c.admission},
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
		if name := admissionConfig(cp); name != "" {
			objects = append(objects, named(written, cp, name))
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
			execImage:   "registry.example/lodia-exec:test",
			revision:    "v0.0.0-test+golden",
			endpoint:    &c.status,
			hashes:      map[string]string{apiServer: "api-hash", scheduler: "scheduler-hash"},
			restartTimes: map[string]time.Time{
				apiServer:         time.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC),
				controllerManager: time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC),
			},
			secretTimes: map[lodiav1alpha1.Secret]time.Time{
				lodiav1alpha1.ClientCASecret:           time.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC),
				lodiav1alpha1.EtcdCASecret:             time.Date(2026, 11, 26, 9, 0, 0, 0, time.UTC),
				lodiav1alpha1.FrontProxyCASecret:       time.Date(2026, 11, 26, 8, 0, 0, 0, time.UTC),
				lodiav1alpha1.ServiceAccountKeysSecret: time.Date(2026, 11, 26, 7, 0, 0, 0, time.UTC),
				lodiav1alpha1.CABundleSecret:           time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC),
			},
			defaults: chartDefaults(t),
			issuers:  []string{defaultURL},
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

func TestTheRunbookReadsEachSecretFromTheVolumeThatHoldsIt(t *testing.T) {
	t.Parallel()
	page, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "runbooks", "ca-key.md"))
	if err != nil {
		t.Fatal(err)
	}
	read := struct{ VolumeMounts []corev1.VolumeMount }{}
	if err := json.Unmarshal(regexp.MustCompile("(?s)```json\n(.*?)```").FindSubmatch(page)[1], &read); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "prod-eu", Namespace: "team-a"}, Spec: lodiav1alpha1.ControlPlaneSpec{Version: "v1.38.1"}}
	r := copyRendering(t, cp, lodiav1alpha1.EndpointStatus{})
	holds := func(d *appsv1.Deployment) map[string]string {
		of := map[string]string{}
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.Secret != nil {
				of[v.Name] = v.Secret.SecretName
			}
		}
		return of
	}
	apiServerHolds, controllerManagerHolds := holds(r.apiServer()), holds(r.controllerManager())
	secrets := map[string]string{"ca-bundle": controllerManagerHolds["ca-bundle"]}
	if apiServerHolds["client-ca"] != controllerManagerHolds["client-ca"] {
		t.Errorf("the controller manager's pod holds %v, and the page reads client-ca from it, too", controllerManagerHolds)
	}
	for _, m := range read.VolumeMounts {
		if m.MountPath != "/keys/"+m.Name || !m.ReadOnly || apiServerHolds[m.Name] == "" {
			t.Errorf("read.json mounts %+v, and the API server's pod holds %v", m, apiServerHolds)
		}
		secrets[m.Name] = apiServerHolds[m.Name]
	}
	put := map[string]string{}
	for _, c := range regexp.MustCompile(`create secret (?:generic|tls) (prod-eu-\S+) \\\n +--(?:from-file=|cert )([a-z-]+)`).FindAllSubmatch(page, -1) {
		put[string(c[2])] = string(c[1])
	}
	if !maps.Equal(put, secrets) {
		t.Errorf("by folder the page fills the Secrets %v, want %v", put, secrets)
	}
}

func TestEveryContainerOfEveryPodRunsRestrictedOnAReadOnlyRoot(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.38.1",
			Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"},
			}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			APIServer:  &lodiav1alpha1.APIServer{Audit: designsPolicy()},
		},
	}
	r := copyRendering(t, cp, lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "api.dev.example.test", Port: 443}, InCluster: lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443}})
	pods := map[string]corev1.PodSpec{"copy": r.rehearsalCopy("v1.38.1", 1, resource.MustParse("4Gi"), members(t)).Spec}
	for _, d := range r.deployments() {
		pods[d.Name] = d.Spec.Template.Spec
	}
	containers := 0
	for name, pod := range pods {
		wantPod := &corev1.PodSecurityContext{
			RunAsUser: new(int64(65532)), RunAsGroup: new(int64(65532)), RunAsNonRoot: new(true),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		}
		if name == "dev-"+apiServer {
			wantPod.Sysctls = []corev1.Sysctl{{Name: "net.ipv4.tcp_wmem", Value: "4096 16384 524288"}}
		}
		if !equality.Semantic.DeepEqual(pod.SecurityContext, wantPod) {
			t.Errorf("%s runs in the pod context %+v, want %+v", name, pod.SecurityContext, wantPod)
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
	if want := 7 + 2 + 2 + 5; containers != want {
		t.Errorf("the pods hold %d containers, want %d", containers, want)
	}
}

func TestUnderTheDefaultsEveryContainerHasAMemoryLimitAndItsGoRuntime(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.38.1",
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
		pod := d.Spec.Template.Spec
		for _, c := range slices.Concat(pod.InitContainers, pod.Containers) {
			seen[c.Name] = true
			limit := c.Resources.Limits.Memory()
			if limit.IsZero() {
				t.Errorf("%s's %s has no memory limit", d.Name, c.Name)
			}
			want := []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: strconv.FormatInt(limit.Value()/10*9, 10)}}
			if c.Name == apiServer || c.Name == "lodia-signer" || c.Name == "wait-secrets" {
				want = append(want, corev1.EnvVar{Name: "SECRET_TIMES", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['lodia.io/secret-times']"}}})
				if p := c.StartupProbe; p != nil && p.FailureThreshold*p.PeriodSeconds < 3600 {
					t.Errorf("%s's %s, which waits for the kubelet's copy of its Secrets, is ended after %d seconds", d.Name, c.Name, p.FailureThreshold*p.PeriodSeconds)
				}
			}
			if !equality.Semantic.DeepEqual(c.Env, want) {
				t.Errorf("%s's %s runs with %v, want %v", d.Name, c.Name, c.Env, want)
			}
		}
	}
	if want := []string{"audit", "install", "konnectivity-gate", "konnectivity-server", "kube-apiserver", "kube-controller-manager", "kube-scheduler", "lodia-signer", "tunnel", "wait-secrets"}; !slices.Equal(slices.Sorted(maps.Keys(seen)), want) {
		t.Errorf("the Deployments hold %v, want %v", slices.Sorted(maps.Keys(seen)), want)
	}
}

func TestKonnectivityHasAServiceOfItsOwnInEveryModeThatPublishesEveryPod(t *testing.T) {
	t.Parallel()
	lb := &lodiav1alpha1.LoadBalancerEndpoint{
		LoadBalancerClass:        "example.com/l4",
		LoadBalancerSourceRanges: []lodiav1alpha1.CIDR{"203.0.113.0/24", "198.51.100.0/24"},
		ExternalTrafficPolicy:    corev1.ServiceExternalTrafficPolicyLocal,
		Annotations:              map[string]string{"example.com/api": "a"},
		Konnectivity:             &lodiav1alpha1.KonnectivityLoadBalancer{Annotations: map[string]string{"example.com/konnectivity": "k"}},
	}
	for mode, c := range map[string]struct {
		endpoint          lodiav1alpha1.Endpoint
		kind              corev1.ServiceType
		apiPorts          string
		class             string
		ranges            []string
		policy            corev1.ServiceExternalTrafficPolicy
		api, konnectivity map[string]string
	}{
		"loadBalancer": {lodiav1alpha1.Endpoint{LoadBalancer: lb}, corev1.ServiceTypeLoadBalancer, "https 443 https", "example.com/l4", []string{"203.0.113.0/24", "198.51.100.0/24"}, corev1.ServiceExternalTrafficPolicyLocal,
			map[string]string{"example.com/api": "a"}, map[string]string{"example.com/konnectivity": "k"}},
		"loadBalancer without konnectivity's annotations": {lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Annotations: map[string]string{"example.com/api": "a"}}}, corev1.ServiceTypeLoadBalancer, "https 443 https", "", nil, "",
			map[string]string{"example.com/api": "a"}, nil},
		"nodePort": {lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, corev1.ServiceTypeNodePort, "https 443 https", "", nil, "", nil, nil},
		"gateway": {lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"}}},
			corev1.ServiceTypeClusterIP, "https 443 https, tunnel 6444 tunnel", "", nil, "", nil, nil},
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
			if api.Spec.ExternalTrafficPolicy != c.policy || konnectivity.Spec.ExternalTrafficPolicy != "" {
				t.Errorf("the API server's Service has the traffic policy %q and konnectivity's %q, want %q and none", api.Spec.ExternalTrafficPolicy, konnectivity.Spec.ExternalTrafficPolicy, c.policy)
			}
			if !maps.Equal(api.Annotations, c.api) || !maps.Equal(konnectivity.Annotations, c.konnectivity) {
				t.Errorf("the API server's Service has the annotations %v and konnectivity's %v, want %v and %v", api.Annotations, konnectivity.Annotations, c.api, c.konnectivity)
			}
		})
	}
}

func TestEveryComponentLeavesALostNodeAfterTenSecondsUnlessThePlacementToleratesItsTaint(t *testing.T) {
	t.Parallel()
	soon := func(taint string) corev1.Toleration {
		return corev1.Toleration{Key: taint, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: new(int64(10))}
	}
	for name, c := range map[string]struct {
		placement []lodiav1alpha1.Toleration
		added     []corev1.Toleration
	}{
		"a placement that tolerates another taint": {
			[]lodiav1alpha1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
			[]corev1.Toleration{soon(corev1.TaintNodeNotReady), soon(corev1.TaintNodeUnreachable)},
		},
		"a placement with which the scheduler may choose the lost node again": {
			[]lodiav1alpha1.Toleration{{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}, nil,
		},
		"a placement that tolerates one of the two for longer": {
			[]lodiav1alpha1.Toleration{{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: new(int64(600))}},
			[]corev1.Toleration{soon(corev1.TaintNodeNotReady)},
		},
		"a placement that names one of the two without tolerating it, and tolerates the other": {
			[]lodiav1alpha1.Toleration{
				{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpEqual, Value: "x", Effect: corev1.TaintEffectNoExecute},
				{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
			},
			[]corev1.Toleration{soon(corev1.TaintNodeUnreachable)},
		},
		"a placement that tolerates every taint": {[]lodiav1alpha1.Toleration{{Operator: corev1.TolerationOpExists}}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			placement := &lodiav1alpha1.Placement{Tolerations: c.placement}
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: lodiav1alpha1.ControlPlaneSpec{Placement: placement}}
			for _, d := range (rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}).deployments() {
				if got, want := d.Spec.Template.Spec.Tolerations, append(placement.PodTolerations(), c.added...); !equality.Semantic.DeepEqual(got, want) {
					t.Errorf("%s tolerates %+v, want %+v", d.Name, got, want)
				}
			}
		})
	}
}

func TestEachConfigMapRollsTheComponentThatMountsItAndNoOther(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: lodiav1alpha1.ControlPlaneSpec{APIServer: &lodiav1alpha1.APIServer{Audit: designsPolicy(), Admission: designsAdmission()}}}
	_, config, err := configMaps(cp)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"dev-egress-selector", "dev-authentication-config", "dev-audit-policy", "dev-admission-config", "dev-scheduler-config"} {
		if !slices.ContainsFunc(config, func(c *corev1.ConfigMap) bool { return c.Name == name }) {
			t.Fatalf("the ConfigMaps are %v, without %s", config, name)
		}
	}
	mounted := map[string][]string{}
	for _, d := range (rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}).deployments() {
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.ConfigMap != nil {
				mounted[v.ConfigMap.Name] = append(mounted[v.ConfigMap.Name], d.Labels[lodiav1alpha1.ComponentLabel])
			}
		}
	}
	before := restartHashes(cp.Name, config)
	for i, c := range config {
		if len(mounted[c.Name]) == 0 {
			t.Errorf("no Deployment mounts %s", c.Name)
		}
		changed := slices.Clone(config)
		changed[i] = c.DeepCopy()
		for key := range changed[i].Data {
			changed[i].Data[key] += "\n"
		}
		after := restartHashes(cp.Name, changed)
		for _, component := range components {
			if rolls, mounts := after[component] != before[component], slices.Contains(mounted[c.Name], component); rolls != mounts {
				t.Errorf("a change to %s rolls %s: %t, while its pods mount it: %t", c.Name, component, rolls, mounts)
			}
		}
	}
}

func TestKonnectivityServerEitherReloadsItsCertificateOrRestartsForIt(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	const flag = "--enable-tls-certificate-reload=true"
	reloads := map[string]map[string]bool{
		"1.36": {"": false, "v0.37.2": false, "v0.37.3": true},
		"1.37": {"": true, "v0.34.0": false, "v0.37.2": false, "v0.37.3": true},
		"1.38": {"": true, "v0.34.0": false, "v0.37.2": false, "v0.37.3": true},
	}
	for _, minor := range versions.Minors() {
		if len(reloads[minor]) == 0 {
			t.Errorf("no case for %s", minor)
		}
		latest, _ := versions.Latest(minor)
		table, _ := versions.For(latest)
		for pin, want := range reloads[minor] {
			images := versions.PinKonnectivity(table, pin)
			pod := (rendering{cp: cp, images: images, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}).apiServer().Spec.Template.Spec
			server := pod.InitContainers[slices.IndexFunc(pod.InitContainers, func(c corev1.Container) bool { return c.Name == "konnectivity-server" })]
			if told := slices.Contains(server.Command, flag); server.Image != images.KonnectivityServer || told != want {
				t.Errorf("%s pinned to %q runs %s with %s: %t, want %t", minor, pin, server.Image, flag, told, want)
			}
			issued := time.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC)
			renewed := map[lodiav1alpha1.Secret]time.Time{lodiav1alpha1.ClientCASecret: issued, lodiav1alpha1.FrontProxyCASecret: issued, lodiav1alpha1.EtcdCASecret: issued, lodiav1alpha1.CABundleSecret: issued, lodiav1alpha1.APIServerServingSecret: issued, lodiav1alpha1.ServiceAccountKeysSecret: issued, lodiav1alpha1.KonnectivityServerSecret: issued.Add(time.Hour)}
			in := &inputs{images: images, certificates: &pki.Answer{RestartTimes: renewed}}
			if rolls := in.restartTimes()[apiServer].After(issued); rolls == want {
				t.Errorf("a renewal of its certificate rolls the API server of %s pinned to %q: %t", minor, pin, rolls)
			}
		}
	}
}

func TestAPodWaitsForEverySecretThatItRestartsForAsOfItsTime(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	for _, minor := range versions.Minors() {
		latest, _ := versions.Latest(minor)
		table, _ := versions.For(latest)
		for _, pin := range []string{"", "v0.37.2", "v0.37.3"} {
			images := versions.PinKonnectivity(table, pin)
			times := map[lodiav1alpha1.Secret]time.Time{}
			for _, s := range slices.Concat(slices.Collect(maps.Values(restartsFor(images)))...) {
				times[s] = time.Date(2026, 11, 26, 1+len(times), 0, 0, 0, time.UTC)
			}
			deployments := (rendering{cp: cp, images: images, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}, secretTimes: times}).deployments()
			for component, secrets := range restartsFor(images) {
				template := deployments[slices.IndexFunc(deployments, func(d *appsv1.Deployment) bool { return d.Labels[lodiav1alpha1.ComponentLabel] == component })].Spec.Template
				asked := strings.Split(template.Annotations[secretTimesAnnotation], ",")
				if len(asked) != len(secrets) {
					t.Errorf("%s of %s with %s restarts for %v and asks for %q", component, minor, images.KonnectivityServer, secrets, asked)
				}
				for _, s := range secrets {
					at := times[s].Format(time.RFC3339)
					if first, waits := firstWith(template.Spec, s.Name(cp.Name), at, asked); !waits {
						t.Errorf("%s of %s with %s restarts for %s of %s, and its %s starts on whatever copy the kubelet has: the pod asks for %q", component, minor, images.KonnectivityServer, s, at, first, asked)
					}
				}
			}
		}
	}
}

func firstWith(pod corev1.PodSpec, secret, at string, asked []string) (container string, waits bool) {
	volume := pod.Volumes[slices.IndexFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Secret != nil && v.Secret.SecretName == secret })].Name
	for _, c := range slices.Concat(pod.InitContainers, pod.Containers) {
		i := slices.IndexFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == volume })
		if i < 0 {
			continue
		}
		told := slices.ContainsFunc(c.Env, func(e corev1.EnvVar) bool { return e.Name == volumewatch.TimesEnv })
		return c.Name, told && slices.ContainsFunc(slices.Concat(c.Command, c.Args), func(arg string) bool {
			flag, file, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
			return slices.Contains([]string{file, filepath.Dir(file)}, c.VolumeMounts[i].MountPath) && slices.Contains(asked, flag+"="+at)
		})
	}
	return "no container", false
}

func TestACertificateOfAClusterCAWithoutALinkRestartsTheAPIServerAlone(t *testing.T) {
	t.Parallel()
	issued := time.Date(2026, 12, 29, 11, 0, 0, 0, time.UTC)
	stamped := issued.Add(time.Hour)
	for _, minor := range versions.Minors() {
		latest, _ := versions.Latest(minor)
		images, _ := versions.For(latest)
		want := map[string]time.Time{apiServer: stamped, controllerManager: issued, scheduler: {}}
		in := &inputs{images: images, certificates: &pki.Answer{RestartTimes: map[lodiav1alpha1.Secret]time.Time{
			lodiav1alpha1.ClientCASecret: issued, lodiav1alpha1.FrontProxyCASecret: issued, lodiav1alpha1.EtcdCASecret: issued, lodiav1alpha1.CABundleSecret: issued,
			lodiav1alpha1.KonnectivityServerSecret: issued, lodiav1alpha1.APIServerServingSecret: stamped,
		}}}
		got := in.restartTimes()
		for component, at := range want {
			if !got[component].Equal(at) {
				t.Errorf("the %s of %s restarts for %s, want %s", component, minor, got[component], at)
			}
		}
	}
}

func TestAServiceAccountKeyThatLeavesRestartsTheAPIServerAlone(t *testing.T) {
	t.Parallel()
	issued := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	left := issued.Add(time.Hour)
	for _, minor := range versions.Minors() {
		latest, _ := versions.Latest(minor)
		images, _ := versions.For(latest)
		times := map[lodiav1alpha1.Secret]time.Time{lodiav1alpha1.ServiceAccountKeysSecret: left}
		for _, s := range []lodiav1alpha1.Secret{lodiav1alpha1.ClientCASecret, lodiav1alpha1.FrontProxyCASecret, lodiav1alpha1.EtcdCASecret, lodiav1alpha1.CABundleSecret, lodiav1alpha1.KonnectivityServerSecret, lodiav1alpha1.APIServerServingSecret} {
			times[s] = issued
		}
		got := (&inputs{images: images, certificates: &pki.Answer{RestartTimes: times}}).restartTimes()
		if !got[apiServer].Equal(left) || !got[controllerManager].Equal(issued) || got[scheduler].Equal(left) {
			t.Errorf("the components of %s restart for %v, want the API server alone for %s", minor, got, left)
		}
	}
}

func TestTheSchedulerReadsItsFileAndItsKubeconfigWhereItsPodsMountThemAndTakesNoKubeconfigFlag(t *testing.T) {
	t.Parallel()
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
	wait, command, _ := strings.Cut(strings.Join(pod.Containers[0].Command, " "), " -- ")
	if !strings.HasSuffix(wait, " wait --kubeconfig="+kubeconfigDir+"/"+lodiav1alpha1.KubeconfigKey) {
		t.Errorf("the scheduler waits by %q, while the pods mount its kubeconfig at %q", wait, kubeconfigDir)
	}
	if strings.Contains(command, " --kubeconfig=") {
		t.Errorf("kube-scheduler runs %q, whose --kubeconfig it ignores beside --config", command)
	}
}

func TestTheSchedulersFileWithoutAScoringStrategyIsTheKubeconfigAloneWhateverElseTheSpecSetsOfIt(t *testing.T) {
	t.Parallel()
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

func TestAnExtraArgumentAddsToAListOfLodiasAndIsPassedOnElse(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			APIServer: &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{
				{Name: "enable-admission-plugins", Value: new(lodiav1alpha1.FlagValue("PodSecurity"))},
				{Name: "event-ttl", Value: new(lodiav1alpha1.FlagValue("2h"))},
			}},
			ControllerManager: &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "controllers", Value: new(lodiav1alpha1.FlagValue("-ttl-controller"))}}},
		},
	}
	r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}
	for component, want := range map[string][]string{
		"kube-apiserver":          {"--enable-admission-plugins=NodeRestriction,PodSecurity", "--event-ttl=2h"},
		"kube-controller-manager": {"--controllers=*,bootstrap-signer-controller,token-cleaner-controller,-ttl-controller"},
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

func TestTheAPIServerReadsTheFileOfItsAdmissionAndEnablesEventRateLimitOnceWithLimits(t *testing.T) {
	t.Parallel()
	limits, podSecurity := designsAdmission(), designsAdmission()
	limits.PodSecurity, podSecurity.EventRateLimit = lodiav1alpha1.PodSecurity{}, lodiav1alpha1.EventRateLimit{}
	naming := []lodiav1alpha1.Arg{{Name: "enable-admission-plugins", Value: new(lodiav1alpha1.FlagValue("EventRateLimit,AlwaysPullImages"))}}
	for name, c := range map[string]struct {
		apiServer     lodiav1alpha1.APIServer
		file, without string
		enabled       string
	}{
		"PodSecurity alone":      {lodiav1alpha1.APIServer{Admission: podSecurity}, "pod-security-config", "admission-config", "NodeRestriction"},
		"limits the owner names": {lodiav1alpha1.APIServer{Admission: limits, ExtraArgs: naming}, "admission-config", "pod-security-config", "NodeRestriction,EventRateLimit,AlwaysPullImages"},
	} {
		t.Run(name, func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}, Spec: lodiav1alpha1.ControlPlaneSpec{APIServer: &c.apiServer}}
			written, hashed, err := configMaps(cp)
			if err != nil {
				t.Fatal(err)
			}
			if file := named(written, cp, c.file); file == nil || file != named(hashed, cp, c.file) || named(written, cp, c.without) != nil {
				t.Errorf("the ConfigMaps are %v and the restart hash is over %v, want %s in both and no %s", written, hashed, c.file, c.without)
			}
			pod := (rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}).apiServer().Spec.Template.Spec
			volume, dir := "", ""
			for _, v := range pod.Volumes {
				if v.Name == "admission-config" {
					volume = v.ConfigMap.Name
				}
			}
			for _, m := range pod.Containers[0].VolumeMounts {
				if m.Name == "admission-config" {
					dir = m.MountPath
				}
			}
			flags := flagsByName(pod.Containers[0].Command)
			if volume != "dev-"+c.file || flags["admission-control-config-file"] != dir+"/admission-config.json" {
				t.Errorf("the API server mounts %q at %q and reads %q, want dev-%s and its file", volume, dir, flags["admission-control-config-file"], c.file)
			}
			if flags["enable-admission-plugins"] != c.enabled {
				t.Errorf("the API server enables %s, want %s", flags["enable-admission-plugins"], c.enabled)
			}
		})
	}
}

func TestTheControllerManagerSignsForTheLifetimeExtraArgsGivesElseForLodias(t *testing.T) {
	t.Parallel()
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
		r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}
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
	t.Parallel()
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
		r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}
		return r.apiServer().Spec.Template.Spec.Containers[0].Command
	}
	given := command(args)
	reversed := slices.Clone(args)
	slices.Reverse(reversed)
	if got := command(reversed); !slices.Equal(given, got) {
		t.Errorf("the list reversed renders %v, the list as given %v", got, given)
	}
	var names []string
	for _, flag := range given[slices.Index(given, apiServer)+1:] {
		name, _, _ := strings.Cut(strings.TrimPrefix(flag, "--"), "=")
		names = append(names, name)
	}
	if !slices.IsSorted(names) {
		t.Errorf("kube-apiserver runs %v, its flags out of the order of their names", given)
	}
}

func TestOnlyAHighlyAvailableControlPlaneHasAPodDisruptionBudgetForEachComponent(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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
	made := func(deployments ...*appsv1.Deployment) map[string]*appsv1.Deployment {
		out := map[string]*appsv1.Deployment{}
		for _, d := range deployments {
			out[d.Labels[lodiav1alpha1.ComponentLabel]] = d
		}
		return out
	}
	stale := deployment(apiServer, 2, 2, true)
	stale.Status.ObservedGeneration = 1
	stale0 := deployment(apiServer, 2, 0, true)
	stale0.Status.ObservedGeneration = 1
	const held = "kube-controller-manager is held at 0 replicas until the restore is released: spec.restoreFrom.release is Pending"
	for _, row := range []struct {
		name        string
		deployments map[string]*appsv1.Deployment
		held, want  string
	}{
		{"every replica ready", made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)), "",
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"a held controller manager", made(deployment(apiServer, 2, 1, false), deployment(controllerManager, 0, 0, false), deployment(scheduler, 2, 2, false)), held,
			"True Ready kube-apiserver has 1 of 2 replicas ready; " + held},
		{"a held controller manager beside an unavailable scheduler", made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 0, 0, false), deployment(scheduler, 2, 0, false)), held,
			"False Unavailable " + held + "; kube-scheduler has 0 of 2 replicas ready"},
		{"a scheduler at 0 beside a held controller manager", made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 0, 0, false), deployment(scheduler, 0, 0, false)), held,
			"False Unavailable " + held},
		{"a released controller manager", made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)), held,
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"one API server of two ready", made(deployment(apiServer, 2, 1, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)), "",
			"True Ready kube-apiserver has 1 of 2 replicas ready"},
		{"a surge", made(deployment(apiServer, 2, 4, false), deployment(controllerManager, 1, 1, false), deployment(scheduler, 1, 2, false)), "",
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"a scheduler without a ready replica", made(deployment(apiServer, 2, 1, false), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 0, false)), "",
			"False Unavailable kube-apiserver has 1 of 2 replicas ready; kube-scheduler has 0 of 2 replicas ready"},
		{"a rollout past its deadline", made(deployment(apiServer, 2, 2, true), deployment(controllerManager, 2, 1, false), deployment(scheduler, 2, 2, false)), "",
			"True ProgressDeadlineExceeded the rollout of Deployment dev-kube-apiserver passed its progress deadline; kube-controller-manager has 1 of 2 replicas ready"},
		{"a deadline of a generation not observed", made(stale, deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)), "",
			"True Ready every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"},
		{"a deadline and no ready replica", made(deployment(apiServer, 2, 0, true), deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)), "",
			"False ProgressDeadlineExceeded the rollout of Deployment dev-kube-apiserver passed its progress deadline; kube-apiserver has 0 of 2 replicas ready"},
		{"a deadline of a generation not observed with no ready replica", made(stale0, deployment(controllerManager, 2, 2, false), deployment(scheduler, 2, 2, false)), "",
			"False Unavailable kube-apiserver has 0 of 2 replicas ready"},
	} {
		c := availability(row.deployments, row.held, false, nil)
		if got := fmt.Sprintf("%s %s %s", c.Status, c.Reason, c.Message); got != row.want {
			t.Errorf("%s: APIServerReady is %q, want %q", row.name, got, row.want)
		}
	}
	for _, row := range []struct {
		name        string
		deployments map[string]*appsv1.Deployment
		held        bool
		want        string
	}{
		{name: "a controller manager with no ready replica under a hold", deployments: made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 2, false)), held: true,
			want: "True Ready kube-controller-manager has 0 of 1 replicas ready while Lodia holds its leader Lease"},
		{name: "the same without the hold", deployments: made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 2, false)),
			want: "False Unavailable kube-controller-manager has 0 of 1 replicas ready"},
		{name: "a controller manager with a ready replica under a hold is counted as usual", deployments: made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 2, 1, false), deployment(scheduler, 2, 2, false)), held: true,
			want: "True Ready kube-controller-manager has 1 of 2 replicas ready"},
		{name: "an API server with no ready replica under a hold", deployments: made(deployment(apiServer, 2, 0, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 2, false)), held: true,
			want: "False Unavailable kube-apiserver has 0 of 2 replicas ready; kube-controller-manager has 0 of 1 replicas ready while Lodia holds its leader Lease"},
		{name: "a scheduler with no ready replica under a hold", deployments: made(deployment(apiServer, 2, 2, false), deployment(controllerManager, 1, 0, false), deployment(scheduler, 2, 0, false)), held: true,
			want: "False Unavailable kube-controller-manager has 0 of 1 replicas ready while Lodia holds its leader Lease; kube-scheduler has 0 of 2 replicas ready"},
	} {
		c := availability(row.deployments, "", row.held, nil)
		if got := fmt.Sprintf("%s %s %s", c.Status, c.Reason, c.Message); got != row.want {
			t.Errorf("%s: APIServerReady is %q, want %q", row.name, got, row.want)
		}
	}
}

func TestUpdatedCountsAvailableReplicasOfTheCurrentTemplate(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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

func TestNoTwoClustersGiveAPolicyOneName(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	names := etcddruid.PolicyNames(cp.Name)
	for _, p := range append(networkPolicies(cp, platformNetwork()), copyPolicy(cp, "lodia-system", platformNetwork())) {
		names = append(names, p.Name)
	}
	for _, name := range names {
		for _, other := range names {
			suffix := strings.TrimPrefix(other, cp.Name)
			if cluster, ok := strings.CutSuffix(name, suffix); ok && cluster != cp.Name {
				t.Errorf("NetworkPolicy %s is both %s's and %s's", name, cp.Name, cluster)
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

func designsAdmission() lodiav1alpha1.Admission {
	return lodiav1alpha1.Admission{
		EventRateLimit: lodiav1alpha1.EventRateLimit{Limits: []lodiav1alpha1.EventLimit{
			{Type: "Namespace", QPS: 500, Burst: 1000, CacheSize: 2000},
			{Type: "User", QPS: 500, Burst: 1000},
		}},
		PodSecurity: lodiav1alpha1.PodSecurity{
			Defaults:   &lodiav1alpha1.PodSecurityDefaults{Enforce: "baseline", EnforceVersion: "v1.38", Audit: "privileged", AuditVersion: "latest", Warn: "restricted", WarnVersion: "latest"},
			Exemptions: lodiav1alpha1.PodSecurityExemptions{Namespaces: []string{"kube-flannel"}},
		},
	}
}
