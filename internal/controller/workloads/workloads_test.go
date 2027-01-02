// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/secretcache"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/versions"
)

const (
	version     = "v1.38.1"
	revision    = "v0.0.0-test+running"
	signerImage = buildertest.SignerImage
	execImage   = buildertest.ExecImage
	lbAddress   = "203.0.113.10"
)

var (
	network   = egress.Default()
	resources = operator.DefaultConfig().Defaults.Resources
)

var (
	k8s          client.WithWatch
	apiReader    client.Reader
	managerReads *reads
	etcd         string
)

type reads struct {
	client.Client
	mu     sync.Mutex
	paused map[client.ObjectKey]*lodiav1alpha1.ControlPlane
}

func (r *reads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	cp, ok := obj.(*lodiav1alpha1.ControlPlane)
	if !ok {
		return nil
	}
	if cp.Annotations[unbuilt] != "" {
		return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), key.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	progressing := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionProgressing)
	switch paused := r.paused[key]; {
	case !ptr.Deref(cp.Spec.Paused, false):
		delete(r.paused, key)
	case paused != nil && paused.UID == cp.UID && paused.Generation == cp.Generation:
		paused.DeepCopyInto(cp)
	case progressing != nil && progressing.ObservedGeneration == cp.Generation:
		r.paused[key] = cp.DeepCopy()
	}
	return nil
}

func (r *reads) leaves(cp *lodiav1alpha1.ControlPlane) bool {
	if cp.Annotations[unbuilt] != "" {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	paused := r.paused[client.ObjectKeyFromObject(cp)]
	return paused != nil && paused.UID == cp.UID && paused.Generation == cp.Generation
}

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the workloads' tests")
	gatewayAPI, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/gateway-api").Output()
	if err != nil {
		fmt.Fprintln(os.Stderr, "find the Gateway API module:", err)
		os.Exit(1)
	}
	env := buildertest.Start(testenv.Options{
		Scheme:                 operator.Scheme(),
		CRDDirs:                []string{filepath.Join(strings.TrimSpace(string(gatewayAPI)), "config", "crd", "standard"), filepath.Join("testdata", "envoy-gateway")},
		EnforceOwnerReferences: true,
	})
	if err := flag.Set("test.parallel", "16"); err != nil {
		env.Fatal("tests at once", err)
	}
	k8s, etcd = env.Client, env.Etcd()
	if err := k8s.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: discoveryNamespace}}); err != nil {
		env.Fatal("the discovery namespace", err)
	}
	enforced, err := enforce(context.Background(), discoveryNamespace)
	if err != nil {
		env.Fatal("the discovery namespace's write policy", err)
	}
	if err := readsThePolicy(context.Background(), "lodia-controlplane"); err != nil {
		env.Fatal("the discovery policy's ClusterRole", err)
	}
	mgr := env.Manager(env.AsController("controlplane", "workloads"), true, operator.DiscoveryConfig{URL: discoveryURL, Namespace: discoveryNamespace})
	apiReader = mgr.GetAPIReader()
	served := operator.Served{GatewayAPI: true, BackendTrafficPolicy: true}
	recorded, err := testenv.Records(mgr, served)
	if err != nil {
		env.Fatal("records", err)
	}
	record, recording, reader := recorded()
	managerReads = &reads{Client: recording, paused: map[client.ObjectKey]*lodiav1alpha1.ControlPlane{}}
	secrets := secretcache.New(mgr.GetCache(), apiReader)
	built := buildertest.Builder(managerReads, reader, revision)
	built.Record = record
	built.Parts.BackendTrafficPolicy, built.Parts.DiscoveryURL, built.Parts.DiscoveryNamespace = true, discoveryURL, discoveryNamespace
	if err := built.SetupWithManager(mgr, 10); err != nil {
		env.Fatal("controller", err)
	}
	if err := druidtest.SetupWithManager(mgr, k8s); err != nil {
		env.Fatal("etcd-druid's stand-in", err)
	}
	copies := startCopies(env)
	newRehearsal = func() *workloads.RehearsalReconciler {
		return &workloads.RehearsalReconciler{
			Client: mgr.GetClient(), Reader: apiReader, Secrets: secrets, Clock: rehearsalClock, SignerImage: signerImage,
			Network: network, Resources: resources, Druid: &etcddruid.Engine{}, OperatorNamespace: operatorNamespace, MaxConcurrent: 1, Timeout: 5 * time.Second, Dial: copies.dial,
		}
	}
	startedRehearsal = func() (*workloads.RehearsalReconciler, error) {
		recorded, err := testenv.Records(mgr, served)
		if err != nil {
			return nil, err
		}
		r := newRehearsal()
		r.Record, r.Client, r.Reader = recorded()
		return r, nil
	}
	rehearses, err := startedRehearsal()
	if err != nil {
		env.Fatal("records of the rehearsal", err)
	}
	if err := rehearses.SetupWithManager(mgr, 2); err != nil {
		env.Fatal("rehearsal", err)
	}
	env.StartManager(mgr)
	time.Sleep(time.Until(enforced))
	if err := buildertest.Node(context.Background(), k8s, "node-z", "192.0.2.99"); err != nil {
		env.Fatal("the node of the nodePort endpoints", err)
	}
	code := m.Run()
	copies.Close()
	os.Exit(env.Finish(code))
}

func TestTheEndpointIsPublishedBeforeAnythingWaits(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{
		LoadBalancerClass:        "example.com/lb",
		LoadBalancerSourceRanges: []lodiav1alpha1.CIDR{"198.51.100.0/24"},
		Annotations:              map[string]string{"example.com/tier": "control-plane"},
	}})
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
	svc := getService(t, cp)
	if svc.Spec.Type != corev1.ServiceTypeLoadBalancer || *svc.Spec.LoadBalancerClass != "example.com/lb" ||
		!slices.Equal(svc.Spec.LoadBalancerSourceRanges, []string{"198.51.100.0/24"}) || svc.Annotations["example.com/tier"] != "control-plane" {
		t.Errorf("the Service is %s with class %v, ranges %v and annotations %v", svc.Spec.Type, svc.Spec.LoadBalancerClass, svc.Spec.LoadBalancerSourceRanges, svc.Annotations)
	}
	if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
		t.Errorf("status.endpoint is %+v before the load balancer has an address", e)
	}
	if err := expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet; "+ofKonnectivity+" reports no address yet"); err != nil {
		t.Error(err)
	}
	if ports := servicePorts(svc); ports != "https 443 https" {
		t.Errorf("the Service's ports are %s", ports)
	}
	konnectivity := getNamedService(t, cp, "dev-konnectivity")
	if ports := servicePorts(konnectivity); konnectivity.Spec.Type != corev1.ServiceTypeLoadBalancer || *konnectivity.Spec.LoadBalancerClass != "example.com/lb" ||
		!slices.Equal(konnectivity.Spec.LoadBalancerSourceRanges, []string{"198.51.100.0/24"}) || len(konnectivity.Annotations) != 0 || ports != "konnectivity 8132 konnectivity" {
		t.Errorf("konnectivity's Service is %s with class %v, ranges %v, annotations %v and the ports %s", konnectivity.Spec.Type, konnectivity.Spec.LoadBalancerClass, konnectivity.Spec.LoadBalancerSourceRanges, konnectivity.Annotations, ports)
	}

	setIngress(t, cp, corev1.LoadBalancerIngress{Hostname: "lb.example.com"})
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
	})
	want := lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: "lb.example.com", Port: 443},
		Konnectivity: lodiav1alpha1.HostPort{Host: "lb.example.com", Port: 8132},
		InCluster:    lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443},
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v, want %+v", e, want)
	}
	if err := expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, of+" reports lb.example.com; "+ofKonnectivity+" reports lb.example.com"); err != nil {
		t.Error(err)
	}
}

func TestAHostIsPublishedOnTheFirstPassBeforeTheServiceHasAnIngress(t *testing.T) {
	t.Parallel()
	for host, want := range map[lodiav1alpha1.EndpointHost]lodiav1alpha1.EndpointStatus{
		lbAddress: {
			APIServer:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
			Konnectivity: lodiav1alpha1.HostPort{Host: lbAddress, Port: 8132},
			InCluster:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
		},
		"api.dev.example.com": {
			APIServer:    lodiav1alpha1.HostPort{Host: "api.dev.example.com", Port: 443},
			Konnectivity: lodiav1alpha1.HostPort{Host: "api.dev.example.com", Port: 8132},
			InCluster:    lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443},
		},
	} {
		t.Run(string(host), func(t *testing.T) {
			ns := namespace(t)
			events, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(ns))
			if err != nil {
				t.Fatal(err)
			}
			defer events.Stop()
			cp := create(t, ns, loadBalancerAt(host), konnectivityAt(host))
			var first *lodiav1alpha1.ControlPlane
			for first == nil {
				select {
				case event := <-events.ResultChan():
					if fresh, ok := event.Object.(*lodiav1alpha1.ControlPlane); ok && event.Type == watch.Modified && meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady) != nil {
						first = fresh
					}
				case <-time.After(30 * time.Second):
					t.Fatal("no APIServerReady condition was written")
				}
			}
			for conditionType, reason := range map[string]string{
				lodiav1alpha1.ConditionAPIServerReady: lodiav1alpha1.ReasonWaitingForDatastore, lodiav1alpha1.ConditionLoadBalancerReady: lodiav1alpha1.ReasonWaitingForLoadBalancer,
			} {
				if c := meta.FindStatusCondition(first.Status.Conditions, conditionType); c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason {
					t.Errorf("the first %s is %+v, want False/%s", conditionType, c, reason)
				}
			}
			if e := first.Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
				t.Errorf("the first pass published %+v, want %+v", e, want)
			}

			testenv.Eventually(t, func() error {
				return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
			})
			if err := expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet; "+ofKonnectivity+" reports no address yet"); err != nil {
				t.Error(err)
			}
			if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
				t.Errorf("status.endpoint is %+v before the load balancer has an address, want %+v", e, want)
			}
			inputsReady(t, cp)
			expectFlags(t, eventuallyDeployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command,
				"--advertise-address="+want.InCluster.Host, "--service-account-issuer="+defaultIssuer)
		})
	}
}

func TestANodePortControlPlanePublishesItsNodePorts(t *testing.T) {
	createNode(t, "node-a", false, "192.0.2.10")
	createNode(t, "node-b", true, "192.0.2.11")
	createNode(t, "node-c", true, "192.0.2.12")
	cp := controlPlane(t, lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}})
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
	})
	svc := getService(t, cp)
	api, konnectivity := nodePort(svc, 443), nodePort(getNamedService(t, cp, "dev-konnectivity"), 8132)
	e := get(t, cp).Status.Endpoint
	want := lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: "192.0.2.11", Port: api},
		Konnectivity: lodiav1alpha1.HostPort{Host: "192.0.2.11", Port: konnectivity},
		InCluster:    lodiav1alpha1.HostPort{Host: "192.0.2.11", Port: api},
	}
	if svc.Spec.Type != corev1.ServiceTypeNodePort || api == 0 || konnectivity == 0 || e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Fatalf("Service %s with node ports %d and %d, status.endpoint %+v", svc.Spec.Type, api, konnectivity, e)
	}
	if ports := servicePorts(svc); ports != "https 443 https" {
		t.Errorf("the Service's ports are %s", ports)
	}
	if c := get(t, cp).Status.Conditions; meta.FindStatusCondition(c, lodiav1alpha1.ConditionLoadBalancerReady) != nil {
		t.Errorf("a nodePort ControlPlane has LoadBalancerReady: %+v", c)
	}

	inputsReady(t, cp)
	deployment := eventuallyDeployment(t, cp, "kube-apiserver")
	expectFlags(t, deployment.Spec.Template.Spec.Containers[0].Command,
		"--advertise-address=192.0.2.11", "--secure-port=6443", "--service-account-issuer="+defaultIssuer,
		"--service-account-jwks-uri="+defaultIssuer+"/openid/v1/jwks", "--api-audiences="+defaultIssuer)
	if p := deployment.Spec.Template.Spec.Containers[0].Ports; len(p) != 1 || p[0].Name != "https" || p[0].ContainerPort != 6443 {
		t.Errorf("the API server listens on %+v, want 6443", p)
	}

	pause(t, cp)
	look := func() { passOf(t, operatorAt(unpaused(), revision), cp) }
	setReady(t, "node-b", false)
	look()
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v once node-b is NotReady, want %+v", e, want)
	}
	createNode(t, "node-0", true, "192.0.2.9")
	look()
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v once node-0 sorts first, want %+v", e, want)
	}
	if err := k8s.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}}); err != nil {
		t.Fatal(err)
	}
	look()
	want.APIServer.Host, want.Konnectivity.Host, want.InCluster.Host = "192.0.2.9", "192.0.2.9", "192.0.2.9"
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v once node-b is gone, want %+v", e, want)
	}
}

func TestAControlPlaneRollsOutOnceItsInputsAreReady(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
	})
	if target := get(t, cp).Status.Target; target == nil || target.Version != version || target.OperatorRevision != revision {
		t.Errorf("status.target is %+v while the control plane waits, want %s and %s", target, version, revision)
	}
	if deployments(t, cp) != 0 {
		t.Fatal("a Deployment was created before its etcd has served")
	}

	inputsReady(t, cp)
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable) })
	if c := condition(t, cp); c.Message != "kube-apiserver has 0 of 1 replicas ready; kube-controller-manager has 0 of 1 replicas ready; kube-scheduler has 0 of 1 replicas ready" {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	if c := condition(t, cp); c.Message != "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready" {
		t.Errorf("APIServerReady says %q", c.Message)
	}

	images, _ := versions.For(version)
	api := deployment(t, cp, "kube-apiserver")
	pod := api.Spec.Template.Spec
	if len(pod.Containers) != 1 || pod.Containers[0].Image != images.APIServer || len(pod.InitContainers) != 4 || initContainer(t, pod, "konnectivity-server").Image != images.KonnectivityServer {
		t.Fatalf("the API server pod runs %+v and %+v", pod.InitContainers, pod.Containers)
	}
	if signer := initContainer(t, pod, "lodia-signer"); signer.Image != signerImage || signer.RestartPolicy == nil || *signer.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Errorf("the signer is %+v, want a native sidecar of %s", signer, signerImage)
	}
	gate := initContainer(t, pod, "konnectivity-gate")
	if gate.Image != execImage || gate.RestartPolicy != nil ||
		!slices.Equal(gate.Args, []string{"gate", "--kubeconfig=/etc/lodia/konnectivity-kubeconfig/kubeconfig", "--metrics=http://127.0.0.1:8133/metrics"}) {
		t.Errorf("the gate is %+v, want lodia-exec gate of %s, a regular init container, on konnectivity-server's kubeconfig and admin port", gate, execImage)
	}
	if gate.Resources.Requests.Cpu().String() != "10m" || gate.Resources.Requests.Memory().String() != "16Mi" ||
		!equality.Semantic.DeepEqual(gate.VolumeMounts, []corev1.VolumeMount{{Name: "konnectivity-kubeconfig", MountPath: "/etc/lodia/konnectivity-kubeconfig", ReadOnly: true}}) {
		t.Errorf("the gate requests %v and mounts %+v, want 10m and 16Mi and konnectivity-server's kubeconfig alone", gate.Resources.Requests, gate.VolumeMounts)
	}

	kcm := deployment(t, cp, "kube-controller-manager").Spec.Template.Spec.Containers[0]
	if kcm.Image != images.ControllerManager {
		t.Errorf("the controller manager runs %s", kcm.Image)
	}
}

func TestOnlyASecretThatIsReadAtAStartRollsItsComponent(t *testing.T) {
	t.Parallel()
	cp := running(t)
	generations := generationsOf(t, cp)

	for _, reloaded := range []lodiav1alpha1.Secret{lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.FrontProxyClientSecret, lodiav1alpha1.KonnectivityServerSecret, lodiav1alpha1.KonnectivityKubeconfigSecret} {
		buildertest.DeleteSecret(t, k8s, cp, reloaded.Name(cp.Name))
		reconcileNow(t, cp)
		secretOf(t, cp, reloaded)
		if after := generationsOf(t, cp); fmt.Sprint(after) != fmt.Sprint(generations) {
			t.Errorf("a renewal of the reloaded %s alone rolled: generations %v, then %v", reloaded, generations, after)
		}
	}

	for ca, component := range map[string]string{"cluster": "kube-controller-manager", "etcd": "kube-apiserver", "front-proxy": "kube-apiserver"} {
		before := generationsOf(t, cp)
		replaceCA(t, cp, ca)
		testenv.Eventually(t, func() error {
			for name, generation := range generationsOf(t, cp) {
				if (generation != before[name]) != (name == component) {
					return fmt.Errorf("%s went from generation %d to %d after a new %s CA, want %s alone to roll", name, before[name], generation, ca, component)
				}
			}
			return nil
		})
	}
}

func TestARenewalOfKonnectivitysCertificateRollsTheAPIServerOnlyWhereItCannotReload(t *testing.T) {
	t.Parallel()
	latest136, _ := versions.Latest("1.36")
	for _, c := range []struct {
		version, pin string
		rolls        bool
	}{
		{latest136, "", true},
		{latest136, "v0.37.3", false},
		{version, "", false},
		{version, "v0.37.2", true},
	} {
		t.Run(c.version+" pinned to "+cmp.Or(c.pin, "nothing"), func(t *testing.T) {
			cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.Version = c.version
				if c.pin != "" {
					spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: c.pin}}
				}
			})
			setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
			inputsReady(t, cp)
			for _, component := range componentNames {
				eventuallyDeployment(t, cp, component)
			}
			server := initContainer(t, deployment(t, cp, "kube-apiserver").Spec.Template.Spec, "konnectivity-server")
			if told := slices.Contains(server.Command, "--enable-tls-certificate-reload=true"); told == c.rolls {
				t.Errorf("%s is told to reload its certificate: %t", server.Image, told)
			}

			before, replaced := generationsOf(t, cp), secretOf(t, cp, lodiav1alpha1.KonnectivityServerSecret)
			buildertest.DeleteSecret(t, k8s, cp, replaced.Name)
			reconcileNow(t, cp)
			if renewed := secretOf(t, cp, lodiav1alpha1.KonnectivityServerSecret); renewed.UID == replaced.UID {
				t.Fatalf("Secret %s is the one of before", renewed.Name)
			}
			testenv.Eventually(t, func() error {
				if after := generationsOf(t, cp); (after["kube-apiserver"] != before["kube-apiserver"]) != c.rolls || after["kube-controller-manager"] != before["kube-controller-manager"] || after["kube-scheduler"] != before["kube-scheduler"] {
					return fmt.Errorf("a renewal took the generations from %v to %v, want the API server's to change: %t", before, after, c.rolls)
				}
				return nil
			})
		})
	}
}

func TestARenewalOfKonnectivitysCertificateUnderAHoldRollsTheAPIServerAtOnceWhereItCannotReload(t *testing.T) {
	t.Parallel()
	for pin, rolls := range map[string]bool{"v0.37.2": true, "v0.37.3": false} {
		t.Run(pin, func(t *testing.T) {
			cp := running(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: pin}}
			})
			pause(t, cp)
			held := operatorAt(unpaused(), next)
			before, replaced := restartTimesOf(t, cp), secretOf(t, cp, lodiav1alpha1.KonnectivityServerSecret)
			buildertest.DeleteSecret(t, k8s, cp, replaced.Name)
			passOf(t, held, cp)
			renewed := secretOf(t, cp, lodiav1alpha1.KonnectivityServerSecret)
			if renewed.UID == replaced.UID {
				t.Fatalf("Secret %s is the one of before", renewed.Name)
			}
			want := before
			if rolls {
				want = withTheOthers(t, cp, renewed.Annotations[lodiav1alpha1.RestartTimeAnnotation])
			}
			if got := restartTimesOf(t, cp); got != want {
				t.Errorf("a renewal under the hold took the restart times from %s to %s, want %s", before, got, want)
			}
			expectStamps(t, cp, revision)
			grant(t, cp)
			passOf(t, held, cp)
			expectStamps(t, cp, next)
			if got := restartTimesOf(t, cp); got != want {
				t.Errorf("the grant took the restart times from %s to %s", want, got)
			}
		})
	}
}

const secretTimes = "lodia.io/secret-times"

func expectSecretTimes(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[lodiav1alpha1.Secret]string {
	t.Helper()
	stamps, want := map[lodiav1alpha1.Secret]string{}, map[string][]string{}
	for _, b := range []struct {
		component, flag string
		secret          lodiav1alpha1.Secret
	}{
		{"kube-apiserver", "client-ca-file", lodiav1alpha1.ClientCASecret}, {"kube-apiserver", "etcd-cafile", lodiav1alpha1.EtcdCASecret},
		{"kube-apiserver", "keys-dir", lodiav1alpha1.ServiceAccountKeysSecret}, {"kube-apiserver", "requestheader-client-ca-file", lodiav1alpha1.FrontProxyCASecret},
		{"kube-apiserver", "tls-cert-file", lodiav1alpha1.APIServerServingSecret}, {"kube-controller-manager", "root-ca-file", lodiav1alpha1.CABundleSecret},
	} {
		s := secretOf(t, cp, b.secret)
		if stamps[b.secret] = s.Annotations[lodiav1alpha1.RestartTimeAnnotation]; stamps[b.secret] == "" {
			continue
		}
		if beside := string(s.Data["restart-time"]); beside != stamps[b.secret] {
			t.Errorf("%s holds the time %q, and its annotation %q", s.Name, beside, stamps[b.secret])
		}
		want[b.component] = append(want[b.component], b.flag+"="+stamps[b.secret])
	}
	for component, want := range want {
		if asked := deployment(t, cp, component).Spec.Template.Annotations[secretTimes]; asked != strings.Join(want, ",") {
			t.Errorf("a %s waits for %q, and the Secrets are of %q", component, asked, want)
		}
	}
	return stamps
}

func TestAPodWaitsForItsBundlesAndKeysAsOfTheirOwnTimesAlsoWhereOneGoesBackUnderAHold(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	held := operatorAt(unpaused(), next)
	for _, secret := range []lodiav1alpha1.Secret{lodiav1alpha1.ClientCASecret, lodiav1alpha1.EtcdCASecret, lodiav1alpha1.FrontProxyCASecret, lodiav1alpha1.ServiceAccountKeysSecret, lodiav1alpha1.CABundleSecret} {
		first := secretOf(t, cp, secret)
		issued := expectSecretTimes(t, cp)[secret]
		put := func(at string) {
			t.Helper()
			s := secretOf(t, cp, secret)
			s.Data, s.Annotations = maps.Clone(first.Data), maps.Clone(first.Annotations)
			s.Data["restart-time"], s.Annotations[lodiav1alpha1.RestartTimeAnnotation] = []byte(at), at
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			passOf(t, held, cp)
			if asked := expectSecretTimes(t, cp)[secret]; asked != at {
				t.Errorf("a pod waits for %s of %s, want %s", secret, asked, at)
			}
		}
		put(contract.RestartTime(first.Annotations).Add(time.Hour).UTC().Format(time.RFC3339))
		restarts := restartTimesOf(t, cp)
		put(issued)
		if after := restartTimesOf(t, cp); after != restarts {
			t.Errorf("an older copy of %s took the restart times from %s to %s", secret, restarts, after)
		}
	}
}

func TestAServingCertificateThatIsLostRestartsNobodyAndIsAsNewAsAPodAsksFor(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	var at string
	put := func(change func(*corev1.Secret)) {
		t.Helper()
		s := secretOf(t, cp, lodiav1alpha1.APIServerServingSecret)
		change(s)
		if err := k8s.Update(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	var before map[string]corev1.PodTemplateSpec
	for _, later := range []time.Duration{time.Hour, 2 * time.Hour} {
		at = time.Now().Add(later).UTC().Format(time.RFC3339)
		put(func(s *corev1.Secret) {
			metav1.SetMetaDataAnnotation(&s.ObjectMeta, lodiav1alpha1.RestartTimeAnnotation, at)
			s.Data["restart-time"] = []byte(at)
		})
		passOf(t, operatorAt(unpaused(), next), cp)
		before = templatesOf(t, cp)
		if asked := before["kube-apiserver"].Annotations[secretTimes]; !strings.HasSuffix(asked, ",tls-cert-file="+at) {
			t.Fatalf("an API server asks for %q after a restart for its certificate of %s", asked, at)
		}
	}
	for _, c := range []struct {
		name   string
		happen func()
	}{
		{"without the time beside it", func() { put(func(s *corev1.Secret) { delete(s.Data, "restart-time") }) }},
		{"lost", func() {
			buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.APIServerServingSecret.Name(cp.Name))
		}},
	} {
		c.happen()
		for range 2 {
			reconcileThrough(t, cp, unpaused())
		}
		if after := templatesOf(t, cp); !equality.Semantic.DeepEqual(after, before) {
			t.Errorf("a serving certificate %s took the pods from %v to %v", c.name, before["kube-apiserver"].Annotations, after["kube-apiserver"].Annotations)
		}
		if beside := string(secretOf(t, cp, lodiav1alpha1.APIServerServingSecret).Data["restart-time"]); beside < at {
			t.Errorf("a pod asks for the serving certificate of %s, and one %s is of %q", at, c.name, beside)
		}
	}
}

func TestAHeldTenantRestartsForItsSecretsAndTakesNothingElseOfTheRelease(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	before := templatesOf(t, cp)
	replaceCA(t, cp, "cluster")
	replaceCA(t, cp, "etcd")
	held := operatorAt(unpaused(), next)
	held.Parts.SignerImage, held.Parts.ExecImage = "registry.example/lodia-signer:next", "registry.example/lodia-exec:next"
	passOf(t, held, cp)
	expectSecretTimes(t, cp)
	for component, template := range templatesOf(t, cp) {
		was, is := before[component].Annotations[lodiav1alpha1.RestartTimeAnnotation], template.Annotations[lodiav1alpha1.RestartTimeAnnotation]
		if (is > was) != (component != "kube-scheduler") {
			t.Errorf("under a hold %s went from the restart time %q to %q after new cluster and etcd CAs", component, was, is)
		}
		for _, taken := range []string{lodiav1alpha1.RestartTimeAnnotation, secretTimes} {
			delete(before[component].Annotations, taken)
			delete(template.Annotations, taken)
		}
		if !equality.Semantic.DeepEqual(template, before[component]) {
			t.Errorf("under a hold the template of %s took more than the times: %+v, after %+v", component, template, before[component])
		}
	}
	expectStamps(t, cp, revision)
}

func TestASecretThatOnlyTheRenderAsksForRestartsNobodyBeforeTheRestOfIt(t *testing.T) {
	t.Parallel()
	pinned := func(version string) func(*lodiav1alpha1.ControlPlaneSpec) {
		return func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: version}}
		}
	}
	for name, change := range map[string]func(*testing.T, *lodiav1alpha1.ControlPlane) (wait, goOn func()){
		"a release asks for one more": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) (wait, goOn func()) {
			t.Helper()
			d := deployment(t, cp, "kube-apiserver")
			asked := strings.Split(d.Spec.Template.Annotations[secretTimes], ",")
			d.Spec.Template.Annotations[secretTimes] = strings.Join(slices.DeleteFunc(asked, func(each string) bool { return strings.HasPrefix(each, "cluster-cert=") }), ",")
			if err := k8s.Update(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			held := operatorAt(unpaused(), next)
			return func() { passOf(t, held, cp) }, func() {
				grant(t, cp)
				passOf(t, held, cp)
			}
		},
		"a pin asks for one less while a key is lost": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) (wait, goOn func()) {
			t.Helper()
			putBack := takeSecrets(t, cp, "dev-cakey-front-proxy")
			update(t, cp, pinned("v0.37.3"))
			return func() { reconcileThrough(t, cp, unpaused()) }, func() {
				putBack()
				for range 2 {
					reconcileThrough(t, cp, unpaused())
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t, pinned("v0.37.2"))
			pause(t, cp)
			wait, goOn := change(t, cp)
			before := templatesOf(t, cp)["kube-apiserver"]
			wait()
			if after := templatesOf(t, cp)["kube-apiserver"]; !equality.Semantic.DeepEqual(after, before) {
				t.Errorf("the API servers restart to ask for %s, where they asked for %s", after.Annotations[secretTimes], before.Annotations[secretTimes])
			}
			goOn()
			if after := templatesOf(t, cp)["kube-apiserver"]; after.Annotations[secretTimes] == before.Annotations[secretTimes] {
				t.Errorf("the API servers still ask for %s", after.Annotations[secretTimes])
			}
		})
	}
}

func TestTheSpecIsRendered(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{
			ExtraArgs:    []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("700"))}, {Name: "enable-admission-plugins", Value: new(lodiav1alpha1.FlagValue("PodSecurity,NodeRestriction"))}},
			FeatureGates: map[string]bool{"B": false, "A": true},
			Resources: &lodiav1alpha1.Resources{
				Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
				Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("6Gi")},
			},
		}
		spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("100"))}, {Name: "controllers", Value: new(lodiav1alpha1.FlagValue("-ttl-controller"))}}}
		spec.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: "https://issuer.example.com"}
		spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: "v0.99.99"}}
		spec.Placement = &lodiav1alpha1.Placement{
			NodeSelector:      map[string]lodiav1alpha1.LabelValue{"node-role.example.com/control-plane": ""},
			Tolerations:       []lodiav1alpha1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
			PriorityClassName: "system-cluster-critical",
		}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	api := eventuallyDeployment(t, cp, "kube-apiserver")
	pod := api.Spec.Template.Spec
	expectFlags(t, pod.Containers[0].Command, "--max-requests-inflight=700", "--feature-gates=A=true,B=false,UnknownVersionInteroperabilityProxy=false", "--service-account-issuer=https://issuer.example.com",
		"--service-account-jwks-uri=https://issuer.example.com/openid/v1/jwks", "--enable-admission-plugins=NodeRestriction,PodSecurity")
	if pod.Containers[0].Resources.Requests.Memory().String() != "1Gi" || pod.Containers[0].Resources.Limits.Memory().String() != "6Gi" {
		t.Errorf("the API server requests %v under %v", pod.Containers[0].Resources.Requests, pod.Containers[0].Resources.Limits)
	}
	if image := initContainer(t, pod, "konnectivity-server").Image; !strings.HasSuffix(image, ":v0.99.99") {
		t.Errorf("konnectivity-server runs %s, want the version spec.addons.konnectivity.version pins, v0.99.99", image)
	}
	if env := pod.Containers[0].Env; !slices.Contains(env, corev1.EnvVar{Name: "GOMEMLIMIT", Value: "5798205846"}) {
		t.Errorf("the API server under a limit of 6Gi runs with %v", env)
	}
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		pod := eventuallyDeployment(t, cp, component).Spec.Template.Spec
		if pod.PriorityClassName != "system-cluster-critical" || len(pod.Tolerations) != 3 || pod.NodeSelector["node-role.example.com/control-plane"] != "" || len(pod.NodeSelector) != 1 {
			t.Errorf("%s is placed with %v, %v and %q", component, pod.NodeSelector, pod.Tolerations, pod.PriorityClassName)
		}
	}
	expectFlags(t, deployment(t, cp, "kube-controller-manager").Spec.Template.Spec.Containers[0].Command, "--terminated-pod-gc-threshold=100",
		"--controllers=*,bootstrap-signer-controller,token-cleaner-controller,-ttl-controller")
}

func dnsPortsOf(rules []networkingv1.NetworkPolicyEgressRule) []string {
	var ports []string
	for _, rule := range rules {
		if len(rule.To) > 0 {
			continue
		}
		for _, port := range rule.Ports {
			ports = append(ports, fmt.Sprintf("%s/%s", *port.Protocol, port.Port.String()))
		}
	}
	return ports
}

func TestWhatThePlatformSetsUnderNetworkReachesThePoliciesOfATenant(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	blocked := netip.MustParsePrefix("198.51.100.0/24")
	platform := egress.Network{
		DNSPorts:           []int32{5353},
		BlockCIDRs:         []netip.Prefix{blocked},
		ManagementAPIPorts: []int32{6443},
		APIServerEgress: []networkingv1.NetworkPolicyEgressRule{{
			To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "203.0.113.0/24"}}},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(8443))}},
		}},
	}
	r := operatorAt(unpaused(), revision)
	r.Parts.Network = platform
	passOf(t, r, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		policy := &networkingv1.NetworkPolicy{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: "dev-" + component}, policy); err != nil {
			t.Fatal(err)
		}
		if got, want := dnsPortsOf(policy.Spec.Egress), dnsPortsOf(platform.DNS()); !slices.Equal(got, want) {
			t.Errorf("the NetworkPolicy of %s lets DNS through on %v, want the platform's %v", component, got, want)
		}
		if component != "kube-apiserver" {
			continue
		}
		for _, rule := range policy.Spec.Egress {
			for _, peer := range rule.To {
				if peer.IPBlock != nil && netip.MustParsePrefix(peer.IPBlock.CIDR).Overlaps(blocked) {
					t.Errorf("the NetworkPolicy of %s admits %s, which the platform blocks", component, peer.IPBlock.CIDR)
				}
			}
		}
		if !slices.ContainsFunc(policy.Spec.Egress, func(rule networkingv1.NetworkPolicyEgressRule) bool {
			return equality.Semantic.DeepEqual(rule, platform.APIServerEgress[0])
		}) {
			t.Errorf("the NetworkPolicy of %s lacks the rule to 203.0.113.0/24 on 8443 that the platform adds for the API server", component)
		}
	}
}

func TestEveryFlagLodiaRendersIsRefusedMergedOrOverridden(t *testing.T) {
	t.Parallel()
	cp := running(t)
	merged := map[string]bool{"enable-admission-plugins": true, "controllers": true, "api-audiences": true}
	overridden := map[string]bool{"cluster-signing-duration": true}
	const (
		sets     = "Lodia sets --%s itself"
		defaults = "Lodia relies on the default of --%s"
		conflict = "--%s conflicts with a flag that Lodia sets"
		ignored  = "kube-scheduler ignores --%s beside the configuration file that Lodia passes"
	)
	components := map[string]struct {
		alsoRefused map[string]string
		set         func(*lodiav1alpha1.ControlPlaneSpec, []lodiav1alpha1.Arg)
	}{
		"kube-apiserver": {map[string]string{"anonymous-auth": conflict, "bind-address": defaults, "feature-gates": sets, "goaway-chance": sets,
			"service-account-key-file": conflict, "service-account-signing-key-file": conflict, "shutdown-send-retry-after": defaults},
			func(spec *lodiav1alpha1.ControlPlaneSpec, args []lodiav1alpha1.Arg) {
				spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: args}
			}},
		"kube-controller-manager": {map[string]string{"cluster-signing-cert-file": conflict, "cluster-signing-key-file": conflict, "feature-gates": sets,
			"service-account-private-key-file": conflict, "secure-port": defaults},
			func(spec *lodiav1alpha1.ControlPlaneSpec, args []lodiav1alpha1.Arg) {
				spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: args}
			}},
		"kube-scheduler": {map[string]string{"feature-gates": sets, "secure-port": defaults,
			"kubeconfig": ignored, "profiling": ignored, "contention-profiling": ignored, "kube-api-qps": ignored, "kube-api-burst": ignored, "kube-api-content-type": ignored},
			func(spec *lodiav1alpha1.ControlPlaneSpec, args []lodiav1alpha1.Arg) {
				spec.Scheduler = &lodiav1alpha1.Scheduler{ExtraArgs: args}
			}},
	}
	for component, c := range components {
		flags := maps.Clone(c.alsoRefused)
		command := deployment(t, cp, component).Spec.Template.Spec.Containers[0].Command
		for _, arg := range command[slices.Index(command, component)+1:] {
			if name, _, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "="); !merged[name] && !overridden[name] {
				flags[name] = sets
			}
		}
		for flag, want := range flags {
			want = fmt.Sprintf(want, flag)
			spec := cp.Spec.DeepCopy()
			c.set(spec, []lodiav1alpha1.Arg{{Name: flag, Value: new(lodiav1alpha1.FlagValue("set by the tenant"))}})
			tenant := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "flags", Namespace: cp.Namespace}, Spec: *spec}
			if err := k8s.Create(t.Context(), tenant, client.DryRunAll); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), want) {
				t.Errorf("the extra arguments of %s take --%s, want %q: %v", component, flag, want, err)
			}
		}
	}
}

func TestHighAvailabilitySpreadsEveryComponentAndBudgetsItsDisruptions(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		d := eventuallyDeployment(t, cp, component)
		if *d.Spec.Replicas != 2 {
			t.Errorf("%s runs %d replicas, want 2", component, *d.Spec.Replicas)
		}
		expectSpread(t, d, map[string]int32{"kubernetes.io/hostname": 2, "topology.kubernetes.io/zone": 2})
		b := eventuallyBudget(t, cp, component)
		if !metav1.IsControlledBy(b, cp) || b.Spec.MaxUnavailable.String() != "1" || b.Spec.MinAvailable != nil ||
			ptr.Deref(b.Spec.UnhealthyPodEvictionPolicy, "") != policyv1.AlwaysAllow || fmt.Sprint(b.Spec.Selector.MatchLabels) != fmt.Sprint(d.Spec.Selector.MatchLabels) {
			t.Errorf("the PodDisruptionBudget of %s is %+v, controlled by %v", component, b.Spec, metav1.GetControllerOf(b))
		}
		markAvailable(t, d)
	}
	api := deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0]
	expectFlags(t, api.Command, "--goaway-chance=0.001")
	if got := describeProbe(api.ReadinessProbe) + ", " + describeProbe(api.LivenessProbe); got != "HTTPS /readyz?exclude=etcd https 0/15/5/2, HTTPS /livez https 10/15/8/10" {
		t.Errorf("the API server's readiness and liveness probes are %s", got)
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	expectComponents(t, cp, "2/2/2 2/2/2 2/2/2")

	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 1, 1 })
	testenv.Eventually(t, func() error {
		if c := condition(t, cp); c.Message != "kube-apiserver has 1 of 2 replicas ready" {
			return fmt.Errorf("APIServerReady says %q", c.Message)
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
	expectComponents(t, cp, "2/1/1 2/2/2 2/2/2")
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable) })
	if c := condition(t, cp); c.Message != "kube-apiserver has 0 of 2 replicas ready" {
		t.Errorf("APIServerReady says %q", c.Message)
	}

	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{Replicas: 3}
	})
	testenv.Eventually(t, func() error {
		if d := deployment(t, cp, "kube-apiserver"); *d.Spec.Replicas != 3 {
			return fmt.Errorf("the API server runs %d replicas", *d.Spec.Replicas)
		}
		return nil
	})
	expectSpread(t, deployment(t, cp, "kube-apiserver"), map[string]int32{"kubernetes.io/hostname": 3, "topology.kubernetes.io/zone": 3})

	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability, spec.APIServer = lodiav1alpha1.HighAvailability{}, nil
	})
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		testenv.Eventually(t, func() error {
			if b := budgetOrNil(t, cp, component); b != nil {
				return fmt.Errorf("the PodDisruptionBudget of %s is still there", component)
			}
			d := deployment(t, cp, component)
			if *d.Spec.Replicas != 1 || len(d.Spec.Template.Spec.TopologySpreadConstraints) != 0 {
				return fmt.Errorf("%s runs %d replicas, spread by %+v", component, *d.Spec.Replicas, d.Spec.Template.Spec.TopologySpreadConstraints)
			}
			return nil
		})
	}
	api = deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0]
	for _, flag := range api.Command {
		if strings.HasPrefix(flag, "--goaway-chance") {
			t.Errorf("one API server runs with %s", flag)
		}
	}
	if got := describeProbe(api.ReadinessProbe) + ", " + describeProbe(api.LivenessProbe); got != "HTTPS /readyz?exclude=etcd https 0/15/3/1, HTTPS /livez https 10/15/8/10" {
		t.Errorf("the single API server's readiness and liveness probes are %s", got)
	}
}

func TestNodeToleranceSpreadsByHostnameAlone(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		expectSpread(t, eventuallyDeployment(t, cp, component), map[string]int32{"kubernetes.io/hostname": 2})
	}
}

func TestAnOrphanPodDisruptionBudgetIsAdopted(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	orphan := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-apiserver", Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}},
		Spec:       policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(2)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "orphan"}}},
	}
	if err := k8s.Create(t.Context(), orphan); err != nil {
		t.Fatal(err)
	}
	cp := create(t, ns, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error {
		b := budgetOrNil(t, cp, "kube-apiserver")
		if b == nil || !metav1.IsControlledBy(b, cp) || b.Spec.MaxUnavailable.String() != "1" || b.Spec.MinAvailable != nil ||
			fmt.Sprint(b.Spec.Selector.MatchLabels) != fmt.Sprint(map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev", lodiav1alpha1.ComponentLabel: "kube-apiserver"}) {
			return fmt.Errorf("the PodDisruptionBudget is %+v, controlled by %v", b, metav1.GetControllerOf(b))
		}
		return nil
	})
}

func TestForeignPodDisruptionBudgetsSurviveTheRemovalOfHighAvailability(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		eventuallyBudget(t, cp, component)
	}
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.HighAvailability = lodiav1alpha1.HighAvailability{} })
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		testenv.Eventually(t, func() error {
			if b := budgetOrNil(t, cp, component); b != nil {
				return fmt.Errorf("the PodDisruptionBudget of %s is still there", component)
			}
			return nil
		})
	}

	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "foreign"}}
	foreign := []*policyv1.PodDisruptionBudget{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "dev-kube-scheduler", Namespace: cp.Namespace, Labels: labels,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "prod", UID: types.UID("6b0d3c1e-2f4a-4e8b-9c7d-1a5e3f9b2c40"), Controller: new(true),
				}},
			},
			Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: selector},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-apiserver", Namespace: cp.Namespace, Labels: labels},
			Spec:       policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: selector},
		},
	}
	for _, b := range foreign {
		if err := k8s.Create(t.Context(), b); err != nil {
			t.Fatal(err)
		}
	}
	reconcileNow(t, cp)
	reconcileNow(t, cp)
	for _, b := range foreign {
		fresh := &policyv1.PodDisruptionBudget{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(b), fresh); err != nil || !fresh.DeletionTimestamp.IsZero() || fresh.ResourceVersion != b.ResourceVersion {
			t.Errorf("PodDisruptionBudget %s, which this ControlPlane does not control, is %+v after passes without highAvailability: %v", b.Name, fresh, err)
		}
	}
}

func TestOrphansUnderLodiasNamesAreAdopted(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}
	scheduler := map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev", "app.kubernetes.io/name": "kube-scheduler"}
	orphans := []client.Object{
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-apiserver", Namespace: ns, Labels: labels},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "https", Port: 443}}},
		},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "dev-egress-selector", Namespace: ns, Labels: labels}},
		&networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-scheduler", Namespace: ns, Labels: labels},
			Spec:       networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: scheduler}},
		},
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-scheduler", Namespace: ns, Labels: labels},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: scheduler},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: scheduler},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "kube-scheduler", Image: "registry.example/orphan"}}},
				},
			},
		},
	}
	for _, orphan := range orphans {
		if err := k8s.Create(t.Context(), orphan); err != nil {
			t.Fatal(err)
		}
	}
	cp := create(t, ns, loadBalancer())
	testenv.Eventually(t, func() error {
		if svc := getService(t, cp); !metav1.IsControlledBy(svc, cp) || svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
			return fmt.Errorf("the Service is %s, controlled by %v; APIServerReady %+v", svc.Spec.Type, metav1.GetControllerOf(svc), condition(t, cp))
		}
		return nil
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable) })
	for _, orphan := range orphans {
		fresh := orphan.DeepCopyObject().(client.Object)
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(orphan), fresh); err != nil {
			t.Fatal(err)
		}
		if !metav1.IsControlledBy(fresh, cp) {
			t.Errorf("%T %s is controlled by %v", orphan, orphan.GetName(), metav1.GetControllerOf(fresh))
		}
	}
}

func TestConditionsFromState(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	events, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(ns))
	if err != nil {
		t.Fatal(err)
	}
	defer events.Stop()
	cp := create(t, ns, loadBalancer())
	var first *metav1.Condition
	for first == nil {
		select {
		case event := <-events.ResultChan():
			if fresh, ok := event.Object.(*lodiav1alpha1.ControlPlane); ok && event.Type == watch.Modified {
				first = meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("no APIServerReady condition was written")
		}
	}
	if first.Status != metav1.ConditionFalse || first.Reason != lodiav1alpha1.ReasonWaitingForEndpoint {
		t.Errorf("the first APIServerReady is %s/%s %q, want False/%s", first.Status, first.Reason, first.Message, lodiav1alpha1.ReasonWaitingForEndpoint)
	}

	pause(t, cp)
	passOf(t, operatorAt(unpaused(), revision), cp)
	injected := errors.New("injected: the API server did not answer")
	failing := noControlPlaneWrite(t, interceptor.NewClient(unpaused(), interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			return injected
		},
	}))
	if _, err := reconcile(t, operatorAt(failing, revision), cp); !errors.Is(err, injected) {
		t.Fatalf("a pass whose Service apply fails returned %v, want the apply's error", err)
	}
}

func TestAPassThatChangesNothingWritesNothing(t *testing.T) {
	t.Parallel()
	cp := running(t)
	settle(t, cp)
	versionsOf := func() map[string]string {
		return resourceVersions(t, cp.Namespace, &appsv1.DeploymentList{}, &corev1.ServiceList{}, &corev1.ConfigMapList{}, &networkingv1.NetworkPolicyList{})
	}
	before := versionsOf()
	reconcileThrough(t, cp, noControlPlaneWrite(t, k8s))
	if after := versionsOf(); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("a pass over an unchanged ControlPlane wrote:\n%v\nthen\n%v", before, after)
	}
}

func objectsIn(sent []string) []string {
	return slices.DeleteFunc(sent, func(request string) bool { return strings.Contains(request, " ControlPlane ") })
}

func TestAPassThatFindsEverythingAsItLeftItSendsNothingAndReportsTheSame(t *testing.T) {
	t.Parallel()
	const issuer = "https://issuer.example.com/dev"
	sourceRanges := func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.LoadBalancerSourceRanges = []lodiav1alpha1.CIDR{"198.51.100.0/24"}
	}
	newIssuer := func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	}
	noChange := func(*lodiav1alpha1.ControlPlaneSpec) {}
	for _, row := range []struct {
		name  string
		start func(*testing.T, ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane
		edit  func(*lodiav1alpha1.ControlPlaneSpec)
		sends []string
		rests []string
		reads []string
	}{
		{"loadBalancer", running, noChange, nil, []string{"Service", "ConfigMap", "NetworkPolicy", "Deployment"}, nil},
		{"gateway", gatewayRunning, noChange, nil, []string{"Service", "ConfigMap", "NetworkPolicy", "Deployment", "BackendTrafficPolicy", "TLSRoute"}, nil},
		{"nodePort", runningOnNodePort, noChange, nil, []string{"Service", "ConfigMap", "NetworkPolicy", "Deployment"}, nil},
		{"after an edit of a Service", running, sourceRanges, []string{"apply Service dev-kube-apiserver"}, []string{"ConfigMap", "NetworkPolicy", "Deployment"}, nil},
		{"during the step of an issuer", running, newIssuer, []string{"apply Deployment dev-kube-apiserver"}, []string{"Service", "NetworkPolicy"}, []string{"list SecretList", "list SecretList"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := row.start(t)
			pause(t, cp)
			if err := k8s.Create(t.Context(), &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-dev-etcd-0", Namespace: cp.Namespace},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
				},
			}); err != nil {
				t.Fatal(err)
			}
			r := operatorAt(unpaused(), revision)
			passOf(t, r, cp)

			var writes, live testenv.Requests
			r.Client, r.Reader = writes.Writes(unpaused()), live.Server(k8s)
			buildertest.Drive(r)
			update(t, cp, row.edit)
			passOf(t, r, cp)
			sent := objectsIn(writes.Take())
			for _, want := range row.sends {
				if !slices.Contains(sent, want) {
					t.Errorf("the pass after the edit sent %q, not %q", sent, want)
				}
			}
			for _, kind := range row.rests {
				if slices.ContainsFunc(sent, func(request string) bool { return strings.Contains(request, kind) }) {
					t.Errorf("the pass after the edit sent %q, want nothing of a %s, which the edit does not change", sent, kind)
				}
			}
			reported := get(t, cp)
			if b := meta.FindStatusCondition(reported.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); b != nil && b.ObservedGeneration != reported.Generation {
				t.Errorf("LoadBalancerReady is %+v after a pass at generation %d", b, reported.Generation)
			}

			live.Take()
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
				t.Fatal(err)
			}
			if sent, read := writes.Take(), live.Take(); len(sent) > 0 || !slices.Equal(read, row.reads) {
				t.Errorf("the pass after it sent %q and read %q live, want nothing sent and %q read", sent, read, row.reads)
			}
			if after := get(t, cp); after.ResourceVersion != reported.ResourceVersion {
				t.Errorf("the pass after it reports\n%+v, want\n%+v", after.Status, reported.Status)
			}
		})
	}
}

func TestAPredecessorsServiceIsNotWrittenOver(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	predecessor := types.UID("5d1e8a52-5f0e-4bd3-a1a8-0f3c0e6a8b11")
	held := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      lodiav1alpha1.APIServerServiceName("dev"),
			Namespace: ns,
			Labels:    map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: predecessor, Controller: new(true),
			}},
		},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "https", Port: 443}}},
	}
	if err := k8s.Create(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	cp := create(t, ns, loadBalancer())
	testenv.Eventually(t, func() error {
		c := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonObjectsControlledElsewhere ||
			!strings.Contains(c.Message, "Service dev-kube-apiserver is controlled by ControlPlane dev (UID "+string(predecessor)+")") {
			return fmt.Errorf("LoadBalancerReady is %+v, want the predecessor named", c)
		}
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
	if svc := getService(t, cp); svc.ResourceVersion != held.ResourceVersion {
		t.Error("the predecessor's Service was written")
	}
	if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
		t.Errorf("status.endpoint is %+v, from the predecessor's Service", e)
	}
	if result := reconcileNow(t, cp); result.RequeueAfter != time.Minute {
		t.Errorf("requeue after %s, want a minute while a predecessor keeps the Service", result.RequeueAfter)
	}

	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet; "+ofKonnectivity+" reports no address yet")
	})
	if svc := getService(t, cp); !metav1.IsControlledBy(svc, cp) || svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
		t.Errorf("the Service is %s, controlled by %v", svc.Spec.Type, metav1.GetControllerOf(svc))
	}
}

func TestOutsideGatewayModeAHeldOrRefusedServiceKeepsThePublishedEndpoint(t *testing.T) {
	t.Parallel()
	withHost := func(host lodiav1alpha1.EndpointHost) func(*lodiav1alpha1.ControlPlaneSpec) {
		return func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Endpoint.LoadBalancer.Host = host }
	}
	for mode, cp := range map[string]*lodiav1alpha1.ControlPlane{
		"loadBalancer": running(t), "loadBalancer at an IP": running(t, withHost(lbAddress)), "loadBalancer at a name": running(t, withHost("api.dev.example.com")),
		"nodePort": runningOnNodePort(t),
	} {
		published := get(t, cp).Status.Endpoint
		if published == (lodiav1alpha1.EndpointStatus{}) {
			t.Fatalf("%s: no endpoint is published", mode)
		}
		for exit, c := range map[string]struct {
			funcs  interceptor.Funcs
			status metav1.ConditionStatus
			reason string
		}{
			"another owner's": {interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if svc, ok := obj.(*corev1.Service); ok {
					svc.OwnerReferences = []metav1.OwnerReference{foreignController()}
				}
				return nil
			}}, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere},
			"refused": {interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if kindOf(t, obj) == "Service" && keyOf(t, obj).Name == lodiav1alpha1.APIServerServiceName(cp.Name) {
					return apierrors.NewForbidden(corev1.Resource("services"), lodiav1alpha1.APIServerServiceName(cp.Name), errors.New("denied by a policy"))
				}
				return c.Apply(ctx, obj, opts...)
			}}, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused},
		} {
			t.Run(mode+"/"+exit, func(t *testing.T) {
				var left *lodiav1alpha1.ControlPlane
				exits := interceptor.NewClient(k8s, c.funcs)
				r := operatorAt(leaving(exits, &left), revision)
				r.Reader = exits
				if _, err := reconcile(t, buildertest.Drive(r), cp); err != nil && !apistatus.Refused(err) {
					t.Fatal(err)
				}
				if left == nil {
					t.Fatal("the pass wrote no status")
				}
				a := meta.FindStatusCondition(left.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
				reports := a
				if cp.Spec.Endpoint.LoadBalancer != nil {
					reports = meta.FindStatusCondition(left.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
					if a == nil || a.Status != metav1.ConditionTrue || a.Reason != lodiav1alpha1.ReasonReady {
						t.Errorf("APIServerReady is %+v beside the load balancer's Service, want True Ready", a)
					}
				}
				if reports == nil || reports.Status != c.status || reports.Reason != c.reason {
					t.Errorf("the condition of the Services is %+v, want %s %s", reports, c.status, c.reason)
				}
				if !equality.Semantic.DeepEqual(left.Status.Endpoint, published) {
					t.Errorf("the pass left the endpoint %+v, want the published %+v", left.Status.Endpoint, published)
				}
			})
		}
	}
}

func TestOutsideGatewayModeAPassReadsNothingOfTheGatewayAPI(t *testing.T) {
	t.Parallel()
	for mode, cp := range map[string]*lodiav1alpha1.ControlPlane{"loadBalancer": running(t), "nodePort": runningOnNodePort(t)} {
		t.Run(mode, func(t *testing.T) {
			var requests testenv.Requests
			server := requests.Server(k8s)
			r := operatorAt(server, revision)
			r.Reader = server
			passOf(t, buildertest.Drive(r), cp)
			for _, request := range requests.Take() {
				if strings.Contains(request, "Gateway") || strings.Contains(request, "TLSRoute") {
					t.Errorf("the pass sent %q", request)
				}
			}
			if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAPassWhoseStatusWritesConflictComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	r := operatorAt(testenv.Overtaken(unpaused()), revision)
	if result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Errorf("a pass whose status writes conflict returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
}

func TestAnObjectAnotherControlPlaneKeepsIsLeftAloneAndEveryOtherIsWritten(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	other := types.UID("8f0c6f2e-0d6e-4f4e-9e44-0d6a7c1b5a21")
	pod := map[string]string{"app": "held"}
	held := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dev-kube-scheduler",
			Namespace: ns,
			Labels:    map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "prod", UID: other, Controller: new(true),
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: pod},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: pod},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "held", Image: "registry.example/held"}}},
			},
		},
	}
	if err := k8s.Create(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	cp := create(t, ns, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere)
	})
	if c := condition(t, cp); !strings.Contains(c.Message, "Deployment dev-kube-scheduler is controlled by ControlPlane prod (UID "+string(other)+")") {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	testenv.Eventually(t, func() error {
		if result := reconcileNow(t, cp); result.RequeueAfter != time.Minute {
			return fmt.Errorf("requeue after %s, want a minute while another ControlPlane keeps a Deployment", result.RequeueAfter)
		}
		return nil
	})
	if fresh := deployment(t, cp, "kube-scheduler"); fresh.ResourceVersion != held.ResourceVersion {
		t.Errorf("the other ControlPlane's Deployment went from resourceVersion %s to %s", held.ResourceVersion, fresh.ResourceVersion)
	}
	for _, component := range []string{"kube-apiserver", "kube-controller-manager"} {
		if d := deployment(t, cp, component); !metav1.IsControlledBy(d, cp) {
			t.Errorf("%s is controlled by %v", d.Name, metav1.GetControllerOf(d))
		}
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e.APIServer.Host != lbAddress {
		t.Errorf("status.endpoint is %+v, want it published from the ControlPlane's own Service", e)
	}
	if c := get(t, cp).Status.Components; c != nil && c.Scheduler != (lodiav1alpha1.ComponentStatus{}) {
		t.Errorf("status.components.scheduler is %+v, from a Deployment another ControlPlane controls", c.Scheduler)
	}

	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	reconcileNow(t, cp)
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable) })
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		if d := deployment(t, cp, component); !metav1.IsControlledBy(d, cp) {
			t.Errorf("%s is controlled by %v", d.Name, metav1.GetControllerOf(d))
		}
	}
}

func TestAWebhookOfTheManagementClusterThatFailsOrDeniesRefusesTheService(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		hook func(*testing.T) testenv.Hook
		said string
	}{
		{func(*testing.T) testenv.Hook { return testenv.Uncallable() }, `Internal error occurred: failed calling webhook "` + testenv.Webhook + `": failed to call webhook: Post "https://127.0.0.1:1/validate": dial tcp 127.0.0.1:1: connect: connection refused`},
		{func(t *testing.T) testenv.Hook { return testenv.Denying(t, http.StatusInternalServerError) }, `admission webhook "` + testenv.Webhook + `" denied the request: kept out by the tenant's policy`},
	} {
		cp := running(t)
		taken := get(t, cp).Generation
		pause(t, cp)
		configuration := testenv.RefusingWebhook(c.hook(t), admissionregistrationv1.RuleWithOperations{
			Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
			Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"services"}},
		}, &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: cp.Namespace}})
		if err := k8s.Create(t.Context(), configuration); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = k8s.Delete(context.Background(), configuration) })
		testenv.Eventually(t, func() error {
			probe := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: cp.Namespace}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 443}}}}
			if err := k8s.Create(t.Context(), probe, client.DryRunAll); err == nil {
				return errors.New("the webhook does not refuse a Service yet")
			}
			return nil
		})
		testenv.Eventually(t, func() error {
			if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
				return fmt.Errorf("a pass whose Service the webhook refuses returned %w", err)
			}
			return expectConditionAt(cp, lodiav1alpha1.ConditionLoadBalancerReady, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
				bothReport+"; the API server refuses Service dev-konnectivity, Service dev-kube-apiserver: "+c.said)
		})
	}
}

func TestANewTenantWaitsForItsEndpointAgainOnceARefusalIsOver(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer())
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
	pause(t, cp)
	for _, leader := range []string{"the same operator", "a new one"} {
		var requests testenv.Requests
		requests.Answer = func(request string) error {
			if request == "apply NetworkPolicy dev-kube-apiserver" {
				return apierrors.NewForbidden(networkingv1.Resource("networkpolicies"), "dev-kube-apiserver", errors.New("denied by a policy"))
			}
			return nil
		}
		b := operatorAt(requests.Writes(unpaused()), revision)
		if _, err := reconcile(t, b, cp); !apistatus.Refused(err) {
			t.Fatalf("a pass whose NetworkPolicy is refused returned %v", err)
		}
		if err := expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused); err != nil {
			t.Error(err)
		}
		requests.Answer = nil
		if leader == "a new one" {
			b = operatorAt(unpaused(), revision)
		}
		passOf(t, b, cp)
		if err := expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint); err != nil {
			t.Errorf("once the refusal is over, by %s: %v", leader, err)
		}
	}
}

func TestAPolicyThatRefusesADeploymentIsSaid(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	binding := refuseScheduler(t, ns)
	cp := create(t, ns, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused) })
	if c := condition(t, cp); c.Message != "the API server refuses Deployment dev-kube-scheduler: "+schedulerDenial(ns) {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e.APIServer.Host != lbAddress {
		t.Errorf("status.endpoint is %+v while the scheduler is refused", e)
	}

	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	admits := operatorAt(k8s, revision)
	testenv.Eventually(t, func() error {
		if _, err := reconcile(t, admits, cp); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	})
}

func TestAWaitOverWhatIsNotThereSaysSoAtTheObjectsGeneration(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	predecessor := types.UID("3e7b9c14-6a2d-4f80-b5c1-9d0e2a4f6b38")
	pod := map[string]string{"app": "predecessor"}
	held := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dev-kube-apiserver",
			Namespace: ns,
			Labels:    map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev", lodiav1alpha1.ComponentLabel: "kube-apiserver"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: predecessor, Controller: new(true),
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: pod},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: pod},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "kube-apiserver", Image: "registry.example/predecessor"}}},
			},
		},
	}
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: lodiav1alpha1.CABundleSecret.Name("dev"), Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"},
		OwnerReferences: []metav1.OwnerReference{foreignController()},
	}}
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	cp := create(t, ns, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	testenv.Eventually(t, func() error {
		return expectAt(cp, 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady is not True for generation 1")
	})

	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("700"))}}}
	})
	for _, step := range []struct {
		name, reason, message string
		change                func()
	}{
		{"the spec change", lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady is not True for generation 2", func() {}},
		{"a target that this Lodia does not run", lodiav1alpha1.ReasonWaitingForTarget, "status.target.version v1.34.1 is not a version Lodia runs",
			func() { setTargetVersion(t, cp, "v1.34.1") }},
		{"a target that this Lodia runs", lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady is not True for generation 2", func() { setTargetVersion(t, cp, version) }},
	} {
		step.change()
		testenv.Eventually(t, func() error {
			if err := expectAt(cp, 2, metav1.ConditionFalse, step.reason, step.message); err != nil {
				return fmt.Errorf("after %s: %w", step.name, err)
			}
			return nil
		})
	}
	if err := k8s.Create(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	markAvailable(t, held)
	testenv.Eventually(t, func() error {
		return expectAt(cp, 2, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			"Deployment dev-kube-apiserver is controlled by ControlPlane dev (UID "+string(predecessor)+")"+untilItIsGone)
	})
	if c := get(t, cp).Status.Components; c != nil {
		t.Errorf("status.components is %+v from the predecessor's Deployment", c)
	}
}

func TestAWaitKeepsTheEndpointAndItsRequeue(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}})
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
	})
	published := get(t, cp).Status.Endpoint
	check := func(step string, generation int64, status metav1.ConditionStatus, reason string) {
		t.Helper()
		result := reconcileNow(t, cp)
		fresh := get(t, cp)
		if e := fresh.Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != published {
			t.Errorf("%s: status.endpoint is %+v, want %+v", step, e, published)
		}
		if result.RequeueAfter != time.Minute {
			t.Errorf("%s: requeue after %s, want a minute", step, result.RequeueAfter)
		}
		if c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); c == nil || c.ObservedGeneration != generation || c.Status != status || c.Reason != reason {
			t.Errorf("%s: APIServerReady is %+v, want %s %s at generation %d", step, c, status, reason, generation)
		}
	}
	inflight := func(requests lodiav1alpha1.FlagValue) func(*lodiav1alpha1.ControlPlaneSpec) {
		return func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(requests)}}}
		}
	}

	check("a wait at its generation", 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)

	update(t, cp, inflight("700"))
	check("a wait at the next generation", 2, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)

	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	stopCertificates(t, cp)
	update(t, cp, inflight("800"))
	check("a counted wait", 2, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
}

func TestAPassThatCannotReadItsDeploymentsKeepsWhatTheyReported(t *testing.T) {
	t.Parallel()
	cp := running(t)
	stopCertificates(t, cp)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("700"))}}}
	})
	reconcileNow(t, cp)
	const all = "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"
	if err := expectAt(cp, 1, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, all); err != nil {
		t.Fatal(err)
	}
	settle(t, cp)
	before := get(t, cp).Status

	injected := errors.New("injected: the API server did not answer")
	var read atomic.Int32
	deployments := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok && read.Add(1) > int32(len(componentNames)) {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := operatorAt(deployments, revision).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, injected) {
		t.Fatalf("a pass that cannot read its Deployments returned %v, want the read's error", err)
	}
	if after := get(t, cp).Status; !equality.Semantic.DeepEqual(after, before) {
		t.Errorf("the pass left the status\n%+v, want\n%+v", after, before)
	}
}

func TestAPassWhoseObjectGetsNoAnswerWritesTheOthersReportsThemAndReturnsTheError(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	taken := get(t, cp).Generation
	passOf(t, operatorAt(unpaused(), revision), cp)
	const all = "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, all); err != nil {
		t.Fatal(err)
	}
	unavailable := apierrors.NewServiceUnavailable("injected")
	unread := interceptor.NewClient(unpaused(), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*networkingv1.NetworkPolicy); ok {
			return unavailable
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	undeleted := interceptor.NewClient(unpaused(), interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if _, ok := obj.(*policyv1.PodDisruptionBudget); ok {
			return unavailable
		}
		return c.Delete(ctx, obj, opts...)
	}})
	unsent := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "Service" {
			return unavailable
		}
		return c.Apply(ctx, obj, opts...)
	}})
	failsAt := func(limit string, failing client.WithWatch, reportedBy string) {
		t.Helper()
		before := meta.FindStatusCondition(get(t, cp).Status.Conditions, reportedBy).ObservedGeneration
		update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue(limit))}}}
		})
		if _, err := reconcile(t, operatorAt(failing, revision), cp); !apierrors.IsServiceUnavailable(err) {
			t.Errorf("the pass returned %v, want the injected error", err)
		}
		expectFlags(t, deployment(t, cp, "kube-controller-manager").Spec.Template.Spec.Containers[0].Command, "--terminated-pod-gc-threshold="+limit)
		generation := get(t, cp).Generation
		for conditionType, message := range map[string]string{lodiav1alpha1.ConditionAPIServerReady: all, lodiav1alpha1.ConditionLoadBalancerReady: bothReport} {
			want := generation
			if conditionType == reportedBy {
				want = before
			}
			if err := expectConditionAt(cp, conditionType, want, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, message); err != nil {
				t.Errorf("a pass whose object of %s got no answer: %v", reportedBy, err)
			}
		}
	}

	failsAt("700", unread, lodiav1alpha1.ConditionAPIServerReady)
	budget := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: cp.Name + "-kube-apiserver", Namespace: cp.Namespace, OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(get(t, cp), lodiav1alpha1.GroupVersion.WithKind("ControlPlane")),
		}},
		Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "leftover"}}},
	}
	if err := k8s.Create(t.Context(), budget); err != nil {
		t.Fatal(err)
	}
	failsAt("701", undeleted, lodiav1alpha1.ConditionAPIServerReady)
	if b := budgetOrNil(t, cp, "kube-apiserver"); b == nil {
		t.Error("the PodDisruptionBudget that could not be deleted is gone")
	}
	failsAt("702", unsent, lodiav1alpha1.ConditionLoadBalancerReady)
}

func schedulerDenial(ns string) string {
	return denialOf("deployments.apps", "dev-kube-scheduler", "refuse-schedulers-in-"+ns, "no scheduler in "+ns)
}

func refuseScheduler(t *testing.T, ns string) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	t.Helper()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "refuse-schedulers-in-" + ns},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{"apps"}, APIVersions: []string{"v1"}, Resources: []string{"deployments"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "object.metadata.namespace != '" + ns + "' || object.metadata.name != 'dev-kube-scheduler'",
				Message:    "no scheduler in " + ns,
			}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := k8s.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(k8s.Delete(context.Background(), obj)); err != nil {
				t.Error(err)
			}
		})
	}
	pod := map[string]string{"app": "probe"}
	testenv.Eventually(t, func() error {
		probe := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-scheduler", Namespace: ns},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: pod},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: pod},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "probe", Image: "registry.example/probe"}}},
				},
			},
		}
		if err := k8s.Create(t.Context(), probe, client.DryRunAll); err == nil || !strings.Contains(err.Error(), "no scheduler in "+ns) {
			return fmt.Errorf("the policy does not refuse the scheduler yet: %w", err)
		}
		return nil
	})
	return binding
}

func loadBalancer() lodiav1alpha1.Endpoint {
	return lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}}
}

func namespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "workloads-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}

func controlPlane(t *testing.T, endpoint lodiav1alpha1.Endpoint, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return create(t, namespace(t), endpoint, change...)
}

func create(t *testing.T, ns string, endpoint lodiav1alpha1.Endpoint, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return createWith(t, metav1.ObjectMeta{Namespace: ns}, endpoint, change...)
}

func createWith(t *testing.T, object metav1.ObjectMeta, endpoint lodiav1alpha1.Endpoint, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	object.Name = cmp.Or(object.Name, "dev")
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: object,
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:     version,
			Endpoint:    endpoint,
			Networking:  lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			Maintenance: buildertest.ClosedWindow(),
		},
	}
	for _, c := range change {
		c(&cp.Spec)
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	leftWhilePaused(t, cp)
	return cp
}

func atAnyTime(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Maintenance = nil }

func running(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := controlPlane(t, loadBalancer(), change...)
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	rolledOut(t, cp)
	return cp
}

func rolledOut(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	buildertest.TakeUp(t, k8s, cp, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading)
	buildertest.SetAddons(t, k8s, cp, version, revision)
	for _, component := range componentNames {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error {
		if ran := get(t, cp).Status.OperatorRevision; ran != revision {
			return fmt.Errorf("status.operatorRevision is %q, want %s", ran, revision)
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
}

func runningOnNodePort(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := controlPlane(t, lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, change...)
	inputsReady(t, cp)
	rolledOut(t, cp)
	return cp
}

func inputsReady(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	buildertest.SetDatastore(t, k8s, cp, revision)
}

func reconcile(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) (result ctrl.Result, err error) {
	t.Helper()
	testenv.Eventually(t, func() error {
		buildertest.Decide(t, b, cp)
		result, err = b.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err == nil && result.RequeueAfter == consistency.Stale {
			return errors.New("another write came before the pass's")
		}
		return nil
	})
	return result, err
}

func reconcileNow(t *testing.T, cp *lodiav1alpha1.ControlPlane) ctrl.Result {
	t.Helper()
	return reconcileThrough(t, cp, k8s)
}

func reconcileThrough(t *testing.T, cp *lodiav1alpha1.ControlPlane, c client.WithWatch) ctrl.Result {
	t.Helper()
	result, err := reconcile(t, operatorAt(c, revision), cp)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func get(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func isControlPlane(obj client.Object) bool {
	_, typed := obj.(*lodiav1alpha1.ControlPlane)
	return typed || obj.GetObjectKind().GroupVersionKind().Kind == "ControlPlane"
}

func noControlPlaneWrite(t *testing.T, c client.WithWatch) client.WithWatch {
	t.Helper()
	return interceptor.NewClient(c, interceptor.Funcs{
		SubResource: func(c client.WithWatch, name string) client.SubResourceClient {
			t.Errorf("the pass wrote the ControlPlane's %s", name)
			return c.SubResource(name)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if kindOf(t, obj) == "ControlPlane" {
				t.Error("the pass applied a ControlPlane")
			}
			return c.Apply(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if isControlPlane(obj) {
				t.Errorf("the pass updated ControlPlane %s", obj.GetName())
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if isControlPlane(obj) {
				t.Errorf("the pass patched ControlPlane %s", obj.GetName())
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
}

func condition(t *testing.T, cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	t.Helper()
	return meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
}

func expectCondition(cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason string) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	if c == nil || c.Status != status || c.Reason != reason || c.ObservedGeneration != fresh.Generation {
		return fmt.Errorf("APIServerReady is %+v, want %s %s at generation %d", c, status, reason, fresh.Generation)
	}
	return nil
}

func applyStatus(t *testing.T, cp *lodiav1alpha1.ControlPlane, owner string, status map[string]any) {
	t.Helper()
	buildertest.Report(t, k8s, cp, owner, status)
}

func setTrue(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType, reason string) {
	t.Helper()
	buildertest.SetCondition(t, k8s, cp, conditionType, metav1.ConditionTrue, reason, "set by the test")
}

const frontProxyKey = "dev-cakey-front-proxy"

var clusterCASecrets = []string{"dev-cakey-cluster", "dev-ca-bundle"}

func secretOf(t *testing.T, cp *lodiav1alpha1.ControlPlane, s lodiav1alpha1.Secret) *corev1.Secret {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: s.Name(cp.Name)}, secret); err != nil {
		t.Fatal(err)
	}
	return secret
}

func takeSecrets(t *testing.T, cp *lodiav1alpha1.ControlPlane, names ...string) (putBack func()) {
	t.Helper()
	var taken []*corev1.Secret
	for _, name := range names {
		s := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, s); err != nil {
			t.Fatal(err)
		}
		if err := k8s.Delete(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		taken = append(taken, s)
	}
	return func() {
		t.Helper()
		for _, s := range taken {
			back := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace, Labels: s.Labels, OwnerReferences: s.OwnerReferences},
				Type:       s.Type, Data: s.Data,
			}
			if err := k8s.Create(t.Context(), back); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func stopCertificates(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	takeSecrets(t, cp, frontProxyKey)
	testenv.Eventually(t, func() error {
		if c := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionCertificatesReady); c == nil || c.Status != metav1.ConditionFalse {
			return fmt.Errorf("CertificatesReady is %+v without %s, want False", c, frontProxyKey)
		}
		return nil
	})
}

func replaceCA(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string) {
	t.Helper()
	ca, err := certs.NewCA(name+"-ca@"+cp.Name, time.Now(), 10*365*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	stored := secretOf(t, cp, lodiav1alpha1.Secret("cakey-"+name))
	stored.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: cert, lodiav1alpha1.TLSPrivateKeyKey: key}
	if err := k8s.Update(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
}

func setIngress(t *testing.T, cp *lodiav1alpha1.ControlPlane, ingress corev1.LoadBalancerIngress) {
	t.Helper()
	setIngresses(t, cp, ingress)
}

func servicePorts(svc *corev1.Service) string {
	var ports []string
	for _, p := range svc.Spec.Ports {
		ports = append(ports, fmt.Sprintf("%s %d %s", p.Name, p.Port, p.TargetPort.String()))
	}
	return strings.Join(ports, ", ")
}

func expectBalancer(cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason, message string) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
	if c == nil || c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != fresh.Generation {
		return fmt.Errorf("LoadBalancerReady is %+v, want %s %s %q at generation %d", c, status, reason, message, fresh.Generation)
	}
	return nil
}

func loadBalancerAt(host lodiav1alpha1.EndpointHost) lodiav1alpha1.Endpoint {
	return lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: host}}
}

func setIngresses(t *testing.T, cp *lodiav1alpha1.ControlPlane, ingress ...corev1.LoadBalancerIngress) {
	t.Helper()
	setServiceIngresses(t, cp, lodiav1alpha1.APIServerServiceName(cp.Name), ingress...)
	setServiceIngresses(t, cp, lodiav1alpha1.KonnectivityServiceName(cp.Name), ingress...)
}

func setServiceIngresses(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, ingress ...corev1.LoadBalancerIngress) {
	t.Helper()
	testenv.Eventually(t, func() error {
		svc := getNamedServiceOrNil(t, cp, name)
		if svc == nil {
			return errors.New("no Service " + name + " yet")
		}
		svc.Status.LoadBalancer.Ingress = slices.Clone(ingress)
		for i := range svc.Status.LoadBalancer.Ingress {
			if svc.Status.LoadBalancer.Ingress[i].IP != "" {
				svc.Status.LoadBalancer.Ingress[i].IPMode = new(corev1.LoadBalancerIPModeVIP)
			}
		}
		return k8s.Status().Update(t.Context(), svc)
	})
}

func initContainer(t *testing.T, pod corev1.PodSpec, name string) corev1.Container {
	t.Helper()
	i := slices.IndexFunc(pod.InitContainers, func(c corev1.Container) bool { return c.Name == name })
	if i < 0 {
		t.Fatalf("the pod has no init container %s: %+v", name, pod.InitContainers)
	}
	return pod.InitContainers[i]
}

func getService(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	t.Helper()
	return getNamedService(t, cp, lodiav1alpha1.APIServerServiceName(cp.Name))
}

func getNamedService(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string) *corev1.Service {
	t.Helper()
	svc := getNamedServiceOrNil(t, cp, name)
	if svc == nil {
		t.Fatal("no Service " + name)
	}
	return svc
}

func getServiceOrNil(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	t.Helper()
	return getNamedServiceOrNil(t, cp, lodiav1alpha1.APIServerServiceName(cp.Name))
}

func getNamedServiceOrNil(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string) *corev1.Service {
	t.Helper()
	svc := &corev1.Service{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, svc); err != nil {
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		return nil
	}
	return svc
}

func nodePort(svc *corev1.Service, port int32) int32 {
	for _, p := range svc.Spec.Ports {
		if p.Port == port {
			return p.NodePort
		}
	}
	return 0
}

func setReady(t *testing.T, name string, ready bool) {
	t.Helper()
	node := &corev1.Node{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: name}, node); err != nil {
		t.Fatal(err)
	}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}
	if err := k8s.Status().Update(t.Context(), node); err != nil {
		t.Fatal(err)
	}
}

func createNode(t *testing.T, name string, ready bool, address string) {
	t.Helper()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k8s.Create(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(k8s.Delete(context.Background(), node)); err != nil {
			t.Error(err)
		}
	})
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}
	node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeHostName, Address: name}, {Type: corev1.NodeInternalIP, Address: address}}
	if err := k8s.Status().Update(t.Context(), node); err != nil {
		t.Fatal(err)
	}
}

func deployment(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) *appsv1.Deployment {
	t.Helper()
	d := &appsv1.Deployment{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component}, d); err != nil {
		t.Fatal(err)
	}
	return d
}

func eventuallyDeployment(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) *appsv1.Deployment {
	t.Helper()
	d := &appsv1.Deployment{}
	testenv.Eventually(t, func() error {
		return k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component}, d)
	})
	return d
}

func deployments(t *testing.T, cp *lodiav1alpha1.ControlPlane) int {
	t.Helper()
	list := &appsv1.DeploymentList{}
	if err := k8s.List(t.Context(), list, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	return len(list.Items)
}

func markAvailable(t *testing.T, d *appsv1.Deployment) {
	t.Helper()
	buildertest.Available(t, k8s, client.ObjectKeyFromObject(d))
}

func generationsOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		out[component] = deployment(t, cp, component).Generation
	}
	return out
}

func hashes(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		out[component] = deployment(t, cp, component).Spec.Template.Annotations["lodia.io/restart-hash"]
	}
	return out
}

func expectFlags(t *testing.T, command []string, flags ...string) {
	t.Helper()
	for _, flag := range flags {
		if !slices.Contains(command, flag) {
			t.Errorf("%s is not in %v", flag, command)
		}
	}
}

func update(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*lodiav1alpha1.ControlPlaneSpec)) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := get(t, cp)
		change(&fresh.Spec)
		return k8s.Update(t.Context(), fresh)
	})
	leftWhilePaused(t, cp)
}

func leftWhilePaused(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if fresh := get(t, cp); ptr.Deref(fresh.Spec.Paused, false) && !managerReads.leaves(fresh) {
			return fmt.Errorf("the suite's manager has yet to say that the ControlPlane is paused at generation %d", fresh.Generation)
		}
		return nil
	})
}

func expectAt(cp *lodiav1alpha1.ControlPlane, generation int64, status metav1.ConditionStatus, reason, message string) error {
	return expectConditionAt(cp, lodiav1alpha1.ConditionAPIServerReady, generation, status, reason, message)
}

func expectConditionAt(cp *lodiav1alpha1.ControlPlane, conditionType string, generation int64, status metav1.ConditionStatus, reason, message string) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, conditionType)
	if c == nil || c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != generation {
		return fmt.Errorf("%s is %+v, want %s %s %q at generation %d", conditionType, c, status, reason, message, generation)
	}
	return nil
}

func resourceVersions(t *testing.T, ns string, lists ...client.ObjectList) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, list := range lists {
		if err := k8s.List(t.Context(), list, client.InNamespace(ns)); err != nil {
			t.Fatal(err)
		}
		items, err := meta.ExtractList(list)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range items {
			o := item.(client.Object)
			out[fmt.Sprintf("%T/%s", o, o.GetName())] = o.GetResourceVersion()
		}
	}
	return out
}

func setDeploymentStatus(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string, change func(*appsv1.DeploymentStatus)) {
	t.Helper()
	testenv.Eventually(t, func() error {
		d := deployment(t, cp, component)
		change(&d.Status)
		return k8s.Status().Update(t.Context(), d)
	})
}

func expectSpread(t *testing.T, d *appsv1.Deployment, domains map[string]int32) {
	t.Helper()
	got := map[string]int32{}
	for _, c := range d.Spec.Template.Spec.TopologySpreadConstraints {
		if c.MaxSkew != 1 || c.WhenUnsatisfiable != corev1.DoNotSchedule || ptr.Deref(c.NodeTaintsPolicy, "") != corev1.NodeInclusionPolicyHonor ||
			!slices.Equal(c.MatchLabelKeys, []string{"pod-template-hash"}) || fmt.Sprint(c.LabelSelector.MatchLabels) != fmt.Sprint(d.Spec.Selector.MatchLabels) {
			t.Errorf("%s spreads by %+v", d.Name, c)
		}
		got[c.TopologyKey] = ptr.Deref(c.MinDomains, 0)
	}
	if fmt.Sprint(got) != fmt.Sprint(domains) {
		t.Errorf("%s spreads over the domains %v, want %v", d.Name, got, domains)
	}
}

func expectComponents(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		c := get(t, cp).Status.Components
		if c == nil {
			return errors.New("status.components is absent")
		}
		var got []string
		for _, s := range []lodiav1alpha1.ComponentStatus{c.APIServer, c.ControllerManager, c.Scheduler} {
			if s == (lodiav1alpha1.ComponentStatus{}) {
				got = append(got, "absent")
				continue
			}
			updated := "absent"
			if s.UpdatedReplicas != nil {
				updated = strconv.Itoa(int(*s.UpdatedReplicas))
			}
			got = append(got, fmt.Sprintf("%d/%d/%s", ptr.Deref(s.DesiredReplicas, -1), ptr.Deref(s.ReadyReplicas, -1), updated))
		}
		if strings.Join(got, " ") != want {
			return fmt.Errorf("status.components counts total/ready/updated %s, want %s", strings.Join(got, " "), want)
		}
		return nil
	})
}

func eventuallyBudget(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) *policyv1.PodDisruptionBudget {
	t.Helper()
	var b *policyv1.PodDisruptionBudget
	testenv.Eventually(t, func() error {
		if b = budgetOrNil(t, cp, component); b == nil {
			return errors.New("no PodDisruptionBudget for " + component)
		}
		return nil
	})
	return b
}

func budgetOrNil(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) *policyv1.PodDisruptionBudget {
	t.Helper()
	b := &policyv1.PodDisruptionBudget{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component}, b); err != nil {
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		return nil
	}
	return b
}

func describeProbe(p *corev1.Probe) string {
	if p == nil {
		return "none"
	}
	return fmt.Sprintf("%s %s %s %d/%d/%d/%d", p.HTTPGet.Scheme, p.HTTPGet.Path, p.HTTPGet.Port.String(), p.InitialDelaySeconds, p.TimeoutSeconds, p.FailureThreshold, p.PeriodSeconds)
}
