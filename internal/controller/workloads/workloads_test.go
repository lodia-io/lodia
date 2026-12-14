// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"errors"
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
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
	version     = "v1.37.1"
	revision    = "v0.0.0-test+running"
	signerImage = "registry.example/lodia-signer:test"
	tunnelImage = "registry.example/lodia-tunnel:test"
	lbAddress   = "203.0.113.10"
)

var restartOnlySecrets = []lodiav1alpha1.Secret{
	lodiav1alpha1.CABundleSecret, lodiav1alpha1.EtcdCASecret, lodiav1alpha1.KonnectivityServerSecret,
}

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
	mu         sync.Mutex
	paused     map[client.ObjectKey]int64
	targets    map[client.ObjectKey]*lodiav1alpha1.Target
	conditions map[client.ObjectKey][]metav1.Condition
	dataHashes map[client.ObjectKey]string
	datastores map[client.ObjectKey][]lodiav1alpha1.HostPort
}

func (r *reads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if secret, ok := obj.(*metav1.PartialObjectMetadata); ok && secret.Kind == "Secret" {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.dataHashes[key] = secret.Annotations[lodiav1alpha1.DataHashAnnotation]
		return nil
	}
	cp, ok := obj.(*lodiav1alpha1.ControlPlane)
	if !ok {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if ptr.Deref(cp.Spec.Paused, false) {
		r.paused[key] = max(r.paused[key], cp.Generation)
	}
	r.targets[key] = cp.Status.Target.DeepCopy()
	r.conditions[key] = slices.Clone(cp.Status.Conditions)
	r.datastores[key] = slices.Clone(cp.Status.Datastore.EtcdServers)
	return nil
}

func (r *reads) pausedAt(key client.ObjectKey) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.paused[key]
}

func (r *reads) targetOf(key client.ObjectKey) *lodiav1alpha1.Target {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.targets[key]
}

func (r *reads) conditionOf(key client.ObjectKey, conditionType string) *metav1.Condition {
	r.mu.Lock()
	defer r.mu.Unlock()
	return meta.FindStatusCondition(r.conditions[key], conditionType)
}

func (r *reads) dataHashOf(key client.ObjectKey) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	hash, ok := r.dataHashes[key]
	return hash, ok
}

func (r *reads) datastoreOf(key client.ObjectKey) ([]lodiav1alpha1.HostPort, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	endpoints, ok := r.datastores[key]
	return endpoints, ok
}

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the workloads controller tests")
	gatewayAPI, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/gateway-api").Output()
	if err != nil {
		fmt.Fprintln(os.Stderr, "find the Gateway API module:", err)
		os.Exit(1)
	}
	druid, err := druidtest.CRDs()
	if err != nil {
		fmt.Fprintln(os.Stderr, "etcd-druid's CRDs:", err)
		os.Exit(1)
	}
	env := testenv.Start(testenv.Options{
		Scheme:                 operator.Scheme(),
		CRDDirs:                []string{filepath.Join(strings.TrimSpace(string(gatewayAPI)), "config", "crd", "standard"), filepath.Join("testdata", "envoy-gateway")},
		CRDs:                   druid,
		EnforceOwnerReferences: true,
	})
	k8s, etcd = env.Client, env.Etcd()
	if err := k8s.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: discoveryNamespace}}); err != nil {
		env.Fatal("the discovery namespace", err)
	}
	enforced, err := enforce(context.Background(), discoveryNamespace)
	if err != nil {
		env.Fatal("the discovery namespace's write policy", err)
	}
	if err := readsThePolicy(context.Background(), "lodia-workloads"); err != nil {
		env.Fatal("the discovery policy's ClusterRole", err)
	}
	mgr := env.Manager(env.AsController("workloads"), true, operator.DiscoveryConfig{URL: discoveryURL, Namespace: discoveryNamespace})
	apiReader = mgr.GetAPIReader()
	managerReads = &reads{
		Client: mgr.GetClient(), paused: map[client.ObjectKey]int64{}, targets: map[client.ObjectKey]*lodiav1alpha1.Target{},
		conditions: map[client.ObjectKey][]metav1.Condition{}, dataHashes: map[client.ObjectKey]string{}, datastores: map[client.ObjectKey][]lodiav1alpha1.HostPort{},
	}
	secrets := secretcache.New(mgr.GetCache(), apiReader)
	reconciler := &workloads.Reconciler{
		Client: managerReads, Reader: apiReader, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, BackendTrafficPolicy: true,
		Network: network, Resources: resources, Revision: revision, DiscoveryURL: discoveryURL, DiscoveryNamespace: discoveryNamespace, Secrets: secrets,
	}
	if err := reconciler.SetupWithManager(mgr, 1); err != nil {
		env.Fatal("controller", err)
	}
	copies := startCopies(env)
	newRehearsal = func() *workloads.RehearsalReconciler {
		return &workloads.RehearsalReconciler{
			Client: mgr.GetClient(), Reader: apiReader, Secrets: secrets, Clock: rehearsalClock, SignerImage: signerImage,
			Network: network, Resources: resources, Druid: &etcddruid.Engine{}, OperatorNamespace: operatorNamespace, MaxConcurrent: 1, Timeout: 5 * time.Second, Dial: copies.dial,
		}
	}
	if err := newRehearsal().SetupWithManager(mgr, 2); err != nil {
		env.Fatal("rehearsal", err)
	}
	env.StartManager(mgr)
	time.Sleep(time.Until(enforced))
	code := m.Run()
	copies.Close()
	os.Exit(env.Finish(code))
}

func TestTheEndpointIsPublishedBeforeAnythingWaits(t *testing.T) {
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
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget) })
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
			for _, conditionType := range []string{lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ConditionLoadBalancerReady} {
				if c := meta.FindStatusCondition(first.Status.Conditions, conditionType); c == nil || c.Status != metav1.ConditionUnknown || c.Reason != lodiav1alpha1.ReasonReconciling {
					t.Errorf("the first %s is %+v, want Unknown/%s", conditionType, c, lodiav1alpha1.ReasonReconciling)
				}
			}
			if e := first.Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
				t.Errorf("the first pass published %+v, want %+v", e, want)
			}

			testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget) })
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
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget) })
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

	setReady(t, "node-b", false)
	reconcileNow(t, cp)
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v once node-b is NotReady, want %+v", e, want)
	}
	createNode(t, "node-0", true, "192.0.2.9")
	reconcileNow(t, cp)
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v once node-0 sorts first, want %+v", e, want)
	}
	if err := k8s.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}}); err != nil {
		t.Fatal(err)
	}
	reconcileNow(t, cp)
	want.APIServer.Host, want.Konnectivity.Host, want.InCluster.Host = "192.0.2.9", "192.0.2.9", "192.0.2.9"
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v once node-b is gone, want %+v", e, want)
	}
}

func TestAControlPlaneRollsOutOnceItsInputsAreReady(t *testing.T) {
	cp := controlPlane(t, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget) })

	setTarget(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	})
	setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
	})
	setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
	testenv.Eventually(t, func() error {
		c := condition(t, cp)
		if c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore || !strings.Contains(c.Message, "status.datastore.etcdServers") {
			return fmt.Errorf("APIServerReady is %+v, want status.datastore.etcdServers awaited", c)
		}
		return nil
	})
	setDatastore(t, cp, lodiav1alpha1.HostPort{Host: "etcd-0.dev.example", Port: 2379}, lodiav1alpha1.HostPort{Host: "2001:db8::5", Port: 12379})
	unhashed := "dev-ca-bundle, dev-etcd-ca, dev-konnectivity-server"
	testenv.Eventually(t, func() error {
		c := condition(t, cp)
		if c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForCertificates || !strings.HasSuffix(c.Message, ": "+unhashed) {
			return fmt.Errorf("APIServerReady is %+v, want the restart-only Secrets named", c)
		}
		return nil
	})
	createSecrets(t, cp, "")
	reconcileNow(t, cp)
	if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonWaitingForCertificates || !strings.HasSuffix(c.Message, ": "+unhashed) {
		t.Errorf("APIServerReady is %s %q while no Secret carries its data hash", c.Reason, c.Message)
	}
	if deployments(t, cp) != 0 {
		t.Fatal("a Deployment was created before PKI wrote the Secrets it reads once with their data hash")
	}

	createSecrets(t, cp, "one")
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
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Error("the API server pod mounts a ServiceAccount token of the management cluster")
	}
	if len(pod.Containers) != 1 || pod.Containers[0].Image != images.APIServer || len(pod.InitContainers) != 3 || initContainer(t, pod, "konnectivity-server").Image != images.KonnectivityServer {
		t.Fatalf("the API server pod runs %+v and %+v", pod.InitContainers, pod.Containers)
	}
	expectFlags(t, pod.Containers[0].Command,
		"--advertise-address=240.0.0.1",
		"--secure-port=6443",
		"--etcd-servers=https://etcd-0.dev.example:2379,https://[2001:db8::5]:12379",
		"--service-account-signing-endpoint=/run/signer/signer.sock",
		"--service-account-issuer="+defaultIssuer,
		"--service-account-jwks-uri="+defaultIssuer+"/openid/v1/jwks",
		"--api-audiences="+defaultIssuer,
		"--client-ca-file=/etc/lodia/client-ca/ca.crt",
		"--enable-bootstrap-token-auth=true",
		"--authentication-config=/etc/lodia/authentication/authentication-config.yaml",
		"--egress-selector-config-file=/etc/lodia/egress/egress-selector.yaml",
	)
	for _, flag := range pod.Containers[0].Command {
		if strings.HasPrefix(flag, "--service-account-key-file") || strings.HasPrefix(flag, "--anonymous-auth") {
			t.Errorf("the API server runs with %s, which the signer endpoint and the authentication configuration exclude", flag)
		}
	}
	expectFlags(t, initContainer(t, pod, "konnectivity-server").Command, "--kubeconfig=/etc/lodia/konnectivity-kubeconfig/kubeconfig", "--uds-name=/run/konnectivity/konnectivity-server.socket", "--agent-port=8132", "--admin-port=8133")
	if signer := initContainer(t, pod, "lodia-signer"); signer.Image != signerImage || signer.RestartPolicy == nil || *signer.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Errorf("the signer is %+v, want a native sidecar of %s", signer, signerImage)
	}
	gate := initContainer(t, pod, "konnectivity-gate")
	if gate.Image != tunnelImage || gate.RestartPolicy != nil ||
		!slices.Equal(gate.Args, []string{"gate", "--kubeconfig=/etc/lodia/konnectivity-kubeconfig/kubeconfig", "--metrics=http://127.0.0.1:8133/metrics"}) {
		t.Errorf("the gate is %+v, want lodia-tunnel gate of %s, a regular init container, on konnectivity-server's kubeconfig and admin port", gate, tunnelImage)
	}
	if gate.Resources.Requests.Cpu().String() != "10m" || gate.Resources.Requests.Memory().String() != "16Mi" ||
		!equality.Semantic.DeepEqual(gate.VolumeMounts, []corev1.VolumeMount{{Name: "konnectivity-kubeconfig", MountPath: "/etc/lodia/konnectivity-kubeconfig", ReadOnly: true}}) {
		t.Errorf("the gate requests %v and mounts %+v, want 10m and 16Mi and konnectivity-server's kubeconfig alone", gate.Resources.Requests, gate.VolumeMounts)
	}

	kcm := deployment(t, cp, "kube-controller-manager").Spec.Template.Spec.Containers[0]
	if kcm.Image != images.ControllerManager {
		t.Errorf("the controller manager runs %s", kcm.Image)
	}
	expectFlags(t, kcm.Command,
		"--cluster-signing-kubelet-client-cert-file=/etc/lodia/kubelet-signer/tls.crt",
		"--cluster-signing-duration=720h0m0s",
		"--controllers=*,bootstrap-signer-controller,token-cleaner-controller",
		"--root-ca-file=/etc/lodia/ca-bundle/ca.crt",
		"--cluster-cidr=10.244.0.0/16",
		"--service-cluster-ip-range=10.96.0.0/16",
		"--leader-elect=true",
		"--leader-elect-lease-duration=15s",
		"--leader-elect-renew-deadline=10s",
		"--leader-elect-retry-period=2s",
		"--leader-elect-resource-lock=leases",
		"--leader-elect-resource-name=kube-controller-manager",
		"--leader-elect-resource-namespace=kube-system",
		"--node-monitor-grace-period=60s",
		"--node-monitor-period=5s",
	)
	expectFlags(t, deployment(t, cp, "kube-scheduler").Spec.Template.Spec.Containers[0].Command, "--config=/etc/lodia/config/scheduler-config.json",
		"--leader-elect=true", "--leader-elect-resource-lock=leases", "--leader-elect-resource-name=kube-scheduler", "--leader-elect-resource-namespace=kube-system")

	authn := &corev1.ConfigMap{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: "dev-authentication-config"}, authn); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(authn.Data["authentication-config.yaml"], `"path":"/api/v1/namespaces/kube-public/configmaps/cluster-info"`) {
		t.Errorf("the authentication configuration does not let kubeadm join read cluster-info:\n%s", authn.Data["authentication-config.yaml"])
	}

	policies := &networkingv1.NetworkPolicyList{}
	if err := k8s.List(t.Context(), policies, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	ports := func(policyPorts []networkingv1.NetworkPolicyPort) []string {
		var ports []string
		for _, port := range policyPorts {
			ports = append(ports, port.Port.String())
		}
		return ports
	}
	got := map[string]string{}
	for _, p := range policies.Items {
		var ingress, egress []string
		for _, rule := range p.Spec.Ingress {
			ingress = append(ingress, fmt.Sprintf("from %d peers to %v", len(rule.From), ports(rule.Ports)))
		}
		for _, rule := range p.Spec.Egress {
			egress = append(egress, fmt.Sprintf("to %d peers on %v", len(rule.To), ports(rule.Ports)))
		}
		selected := p.Spec.PodSelector.MatchLabels
		got[p.Name] = fmt.Sprintf("%s/%s %v %v %v", selected[lodiav1alpha1.ControlPlaneLabel], selected["app.kubernetes.io/name"], p.Spec.PolicyTypes, ingress, egress)
	}
	want := map[string]string{
		"dev-kube-apiserver":          "dev/kube-apiserver [Ingress Egress] [from 0 peers to [https 8132]] [to 0 peers on [53 53] to 1 peers on [6443] to 1 peers on [2379] to 197 peers on []]",
		"dev-kube-controller-manager": "dev/kube-controller-manager [Ingress Egress] [] [to 0 peers on [53 53] to 1 peers on [6443]]",
		"dev-kube-scheduler":          "dev/kube-scheduler [Ingress Egress] [] [to 0 peers on [53 53] to 1 peers on [6443]]",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("the NetworkPolicies are %v, want %v", got, want)
	}
}

func TestOnlyARestartOnlyInputRollsItsComponent(t *testing.T) {
	cp := running(t)
	before := hashes(t, cp)
	if before["kube-apiserver"] == "" || before["kube-controller-manager"] == "" || before["kube-scheduler"] == "" {
		t.Fatalf("restart hashes %v", before)
	}
	generations := generationsOf(t, cp)

	for _, reloaded := range []lodiav1alpha1.Secret{lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.FrontProxyClientSecret, lodiav1alpha1.KonnectivityKubeconfigSecret} {
		setSecret(t, cp, reloaded, "renewed")
		reconcileNow(t, cp)
		if after := generationsOf(t, cp); fmt.Sprint(after) != fmt.Sprint(generations) {
			t.Errorf("a renewal of the reloaded %s alone rolled: generations %v, then %v", reloaded, generations, after)
		}
	}

	setSecret(t, cp, lodiav1alpha1.KonnectivityServerSecret, "renewed")
	testenv.Eventually(t, func() error {
		if after := hashes(t, cp); after["kube-apiserver"] == before["kube-apiserver"] || after["kube-controller-manager"] != before["kube-controller-manager"] || after["kube-scheduler"] != before["kube-scheduler"] {
			return fmt.Errorf("restart hashes %v, then %v: want the API server's alone to change", before, after)
		}
		return nil
	})

	middle := hashes(t, cp)
	setSecret(t, cp, lodiav1alpha1.CABundleSecret, "renewed")
	testenv.Eventually(t, func() error {
		if after := hashes(t, cp); after["kube-controller-manager"] == middle["kube-controller-manager"] || after["kube-apiserver"] != middle["kube-apiserver"] || after["kube-scheduler"] != middle["kube-scheduler"] {
			return fmt.Errorf("restart hashes %v, then %v: want the controller manager's alone to change", middle, after)
		}
		return nil
	})
}

func TestTheSpecIsRendered(t *testing.T) {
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
	expectFlags(t, pod.Containers[0].Command, "--max-requests-inflight=700", "--feature-gates=A=true,B=false", "--service-account-issuer=https://issuer.example.com",
		"--service-account-jwks-uri=https://issuer.example.com/openid/v1/jwks", "--enable-admission-plugins=NodeRestriction,PodSecurity")
	if pod.Containers[0].Resources.Requests.Memory().String() != "1Gi" || pod.Containers[0].Resources.Limits.Memory().String() != "6Gi" {
		t.Errorf("the API server requests %v under %v", pod.Containers[0].Resources.Requests, pod.Containers[0].Resources.Limits)
	}
	if image := initContainer(t, pod, "konnectivity-server").Image; !strings.HasSuffix(image, ":v0.99.99") {
		t.Errorf("konnectivity-server runs %s, want the version spec.addons.konnectivity.version pins, v0.99.99", image)
	}
	if env := pod.Containers[0].Env; !slices.Equal(env, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "5798205846"}, {Name: "GOGC", Value: "50"}}) {
		t.Errorf("the API server under a limit of 6Gi runs with %v", env)
	}
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		pod := eventuallyDeployment(t, cp, component).Spec.Template.Spec
		if pod.PriorityClassName != "system-cluster-critical" || len(pod.Tolerations) != 1 || pod.NodeSelector["node-role.example.com/control-plane"] != "" || len(pod.NodeSelector) != 1 {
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
	r.Network = platform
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
	cp := running(t)
	merged := map[string]bool{"enable-admission-plugins": true, "controllers": true, "api-audiences": true}
	overridden := map[string]bool{"cluster-signing-duration": true}
	const (
		sets     = "Lodia sets this flag"
		defaults = "Lodia relies on this flag's default"
		conflict = "this flag conflicts with one Lodia sets"
		ignored  = "kube-scheduler ignores this flag beside the configuration file Lodia passes"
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
		for _, arg := range deployment(t, cp, component).Spec.Template.Spec.Containers[0].Command[1:] {
			if name, _, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "="); !merged[name] && !overridden[name] {
				flags[name] = sets
			}
		}
		for flag, want := range flags {
			spec := cp.Spec.DeepCopy()
			c.set(spec, []lodiav1alpha1.Arg{{Name: flag, Value: new(lodiav1alpha1.FlagValue("set by the tenant"))}})
			tenant := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "flags", Namespace: cp.Namespace}, Spec: *spec}
			if err := k8s.Create(t.Context(), tenant, client.DryRunAll); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), want) {
				t.Errorf("the extra arguments of %s take --%s, want %q: %v", component, flag, want, err)
			}
		}
	}
}

func TestTheProbesAreKubeadms(t *testing.T) {
	cp := running(t)
	for component, want := range map[string][3]string{
		"kube-apiserver":          {"HTTPS /livez https 10/15/8/10", "HTTPS /readyz https 0/15/3/1", "HTTPS /livez https 10/15/24/10"},
		"kube-controller-manager": {"HTTPS /healthz 10257 10/15/8/10", "none", "HTTPS /healthz 10257 10/15/24/10"},
		"kube-scheduler":          {"HTTPS /livez 10259 10/15/8/10", "HTTPS /readyz 10259 0/15/3/1", "HTTPS /livez 10259 10/15/24/10"},
	} {
		c := deployment(t, cp, component).Spec.Template.Spec.Containers[0]
		if got := [3]string{describeProbe(c.LivenessProbe), describeProbe(c.ReadinessProbe), describeProbe(c.StartupProbe)}; got != want {
			t.Errorf("%s probes liveness, readiness and startup with %q, want kubeadm's %q", component, got, want)
		}
	}
}

func TestARolloutSurgesAndTheOldAPIServerDrains(t *testing.T) {
	cp := running(t)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		d := deployment(t, cp, component)
		s := d.Spec.Strategy
		if s.Type != appsv1.RollingUpdateDeploymentStrategyType || s.RollingUpdate == nil || s.RollingUpdate.MaxSurge.String() != "100%" || s.RollingUpdate.MaxUnavailable.String() != "0" {
			t.Errorf("%s rolls with %+v, want a surge of 100%% and none unavailable", component, s)
		}
	}
	api := deployment(t, cp, "kube-apiserver").Spec.Template.Spec
	expectFlags(t, api.Containers[0].Command, "--endpoint-reconciler-type=none", "--shutdown-delay-duration=0s", "--shutdown-watch-termination-grace-period=10s")
	if l := api.Containers[0].Lifecycle; l == nil || l.PreStop == nil || l.PreStop.Sleep == nil || l.PreStop.Sleep.Seconds != 15 {
		t.Errorf("the API server's lifecycle is %+v, want a preStop sleep of 15 seconds", l)
	}
	if grace := api.TerminationGracePeriodSeconds; grace == nil || *grace != 90 {
		t.Errorf("the API server pod has a termination grace period of %v, want 90", grace)
	}
	if d := api.DNSConfig; d == nil || len(d.Options) != 2 || d.Options[0].Name != "timeout" || *d.Options[0].Value != "1" || d.Options[1].Name != "attempts" || *d.Options[1].Value != "3" {
		t.Errorf("the API server pod's DNS options are %+v, want a timeout of 1 second and 3 attempts", d)
	}
	var sidecars []string
	for _, c := range api.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars = append(sidecars, c.Name)
		}
	}
	if !slices.Equal(sidecars, []string{"konnectivity-server", "lodia-signer"}) || len(api.InitContainers) != 3 || api.InitContainers[2].Name != "konnectivity-gate" {
		t.Fatalf("the API server pod starts %+v, want konnectivity-server and then the signer as native sidecars, then the gate", api.InitContainers)
	}
	konnectivity := initContainer(t, api, "konnectivity-server")
	expectFlags(t, konnectivity.Command, "--graceful-shutdown-timeout=10s", "--keepalive-time=30s", "--health-port=8134")
	if p := konnectivity.StartupProbe; p == nil || p.HTTPGet == nil || p.HTTPGet.Path != "/healthz" || p.HTTPGet.Port.IntValue() != 8134 {
		t.Errorf("konnectivity-server's startup probe is %+v, want /healthz on its health port", p)
	}
}

func TestHighAvailabilitySpreadsEveryComponentAndBudgetsItsDisruptions(t *testing.T) {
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
	if got := describeProbe(api.ReadinessProbe) + ", " + describeProbe(api.LivenessProbe); got != "HTTPS /readyz https 0/15/5/2, HTTPS /livez?exclude=etcd https 10/15/8/10" {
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
	if got := describeProbe(api.ReadinessProbe) + ", " + describeProbe(api.LivenessProbe); got != "HTTPS /readyz https 0/15/3/1, HTTPS /livez https 10/15/8/10" {
		t.Errorf("the single API server's readiness and liveness probes are %s", got)
	}
}

func TestOneReplicaHasNoSpreadNoBudgetAndNoGoaway(t *testing.T) {
	cp := running(t)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		d := deployment(t, cp, component)
		if *d.Spec.Replicas != 1 || len(d.Spec.Template.Spec.TopologySpreadConstraints) != 0 || budgetOrNil(t, cp, component) != nil {
			t.Errorf("%s runs %d replicas, spread by %+v, with a PodDisruptionBudget %t", component, *d.Spec.Replicas, d.Spec.Template.Spec.TopologySpreadConstraints, budgetOrNil(t, cp, component) != nil)
		}
	}
	for _, flag := range deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command {
		if strings.HasPrefix(flag, "--goaway-chance") {
			t.Errorf("one API server runs with %s", flag)
		}
	}
	expectComponents(t, cp, "1/1/1 1/1/1 1/1/1")
}

func TestNodeToleranceSpreadsByHostnameAlone(t *testing.T) {
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		expectSpread(t, eventuallyDeployment(t, cp, component), map[string]int32{"kubernetes.io/hostname": 2})
	}
}

func TestAPodDisruptionBudgetOfAnotherOwnerHoldsEveryWorkload(t *testing.T) {
	ns := namespace(t)
	other := types.UID("1c9e4b2a-7d3f-4a51-9b8e-2f6d0a4c7e13")
	held := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dev-kube-scheduler",
			Namespace: ns,
			Labels:    map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "prod", UID: other, Controller: new(true),
			}},
		},
		Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "held"}}},
	}
	if err := k8s.Create(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	cp := create(t, ns, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere)
	})
	if c := condition(t, cp); !strings.Contains(c.Message, "PodDisruptionBudget dev-kube-scheduler by ControlPlane prod (UID "+string(other)+")") {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	deployments := &appsv1.DeploymentList{}
	if err := k8s.List(t.Context(), deployments, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if fresh := budgetOrNil(t, cp, "kube-scheduler"); len(deployments.Items) != 0 || fresh == nil || fresh.ResourceVersion != held.ResourceVersion {
		t.Errorf("%d Deployments written, the held PodDisruptionBudget %+v: want none written and it unchanged", len(deployments.Items), fresh)
	}
}

func TestAnOrphanPodDisruptionBudgetIsAdopted(t *testing.T) {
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

func TestOrphansUnderWorkloadsNamesAreAdopted(t *testing.T) {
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
	setTarget(t, cp)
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
	if first.Status != metav1.ConditionUnknown || first.Reason != lodiav1alpha1.ReasonReconciling {
		t.Errorf("the first APIServerReady is %s/%s %q, want Unknown/%s", first.Status, first.Reason, first.Message, lodiav1alpha1.ReasonReconciling)
	}
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
	setTarget(t, cp)

	injected := errors.New("injected: the API server did not answer")
	failing := noControlPlaneWrite(t, interceptor.NewClient(k8s, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			return injected
		},
	}))
	reconciler := &workloads.Reconciler{Client: failing, Reader: failing, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: cp.Namespace, Name: cp.Name}}); !errors.Is(err, injected) {
		t.Fatalf("a pass whose Service apply fails returned %v, want the apply's error", err)
	}
}

func TestAPassThatChangesNothingWritesNothing(t *testing.T) {
	cp := running(t)
	versionsOf := func() map[string]string {
		return resourceVersions(t, cp.Namespace, &appsv1.DeploymentList{}, &corev1.ServiceList{}, &corev1.ConfigMapList{}, &networkingv1.NetworkPolicyList{})
	}
	before := versionsOf()
	reconcileThrough(t, cp, noControlPlaneWrite(t, k8s))
	if after := versionsOf(); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("a pass over an unchanged ControlPlane wrote:\n%v\nthen\n%v", before, after)
	}
}

func TestAPredecessorsServiceIsNotWrittenOver(t *testing.T) {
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
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere)
	})
	if c := condition(t, cp); !strings.Contains(c.Message, "Service dev-kube-apiserver by ControlPlane dev (UID "+string(predecessor)+")") {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	if svc := getService(t, cp); svc.ResourceVersion != held.ResourceVersion {
		t.Error("the predecessor's Service was written")
	}
	if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
		t.Errorf("status.endpoint is %+v, from the predecessor's Service", e)
	}
	if result := reconcileNow(t, cp); result.RequeueAfter != 10*time.Second {
		t.Errorf("requeue after %s, want 10s while the garbage collector deletes a predecessor's Service", result.RequeueAfter)
	}

	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
	if svc := getService(t, cp); !metav1.IsControlledBy(svc, cp) || svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
		t.Errorf("the Service is %s, controlled by %v", svc.Spec.Type, metav1.GetControllerOf(svc))
	}
}

func TestOutsideGatewayModeAHeldOrRefusedServiceKeepsThePublishedEndpoint(t *testing.T) {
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
			reason string
		}{
			"held": {interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if svc, ok := obj.(*corev1.Service); ok {
					svc.OwnerReferences = []metav1.OwnerReference{foreignController()}
				}
				return nil
			}}, lodiav1alpha1.ReasonObjectsControlledElsewhere},
			"refused": {interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if kindOf(t, obj) == "Service" && keyOf(t, obj).Name == lodiav1alpha1.APIServerServiceName(cp.Name) {
					return apierrors.NewForbidden(corev1.Resource("services"), lodiav1alpha1.APIServerServiceName(cp.Name), errors.New("denied by a policy"))
				}
				return c.Apply(ctx, obj, opts...)
			}}, lodiav1alpha1.ReasonRefused},
		} {
			t.Run(mode+"/"+exit, func(t *testing.T) {
				var applied *lodiav1alpha1.ControlPlane
				c.funcs.SubResourceApply = func(ctx context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
					applied = decoded(t, obj)
					return nil
				}
				exits := interceptor.NewClient(k8s, c.funcs)
				r := &workloads.Reconciler{Client: exits, Reader: exits, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: revision}
				if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil && !apistatus.Refused(err) {
					t.Fatal(err)
				}
				if applied == nil {
					t.Fatal("the pass applied no status")
				}
				a := meta.FindStatusCondition(applied.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
				if a == nil || a.Status != metav1.ConditionTrue || a.Reason != c.reason || !strings.HasPrefix(a.Message, allReady) {
					t.Fatalf("APIServerReady is %+v, want True %s over the count", a, c.reason)
				}
				refusal := strings.TrimPrefix(a.Message, allReady)
				b := meta.FindStatusCondition(applied.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
				switch {
				case cp.Spec.Endpoint.LoadBalancer == nil && b != nil:
					t.Errorf("a nodePort pass applied LoadBalancerReady %+v", b)
				case cp.Spec.Endpoint.LoadBalancer == nil:
				case c.reason == lodiav1alpha1.ReasonObjectsControlledElsewhere && (b == nil || b.Status != metav1.ConditionFalse || b.Reason != c.reason || b.Message != refusal):
					t.Errorf("LoadBalancerReady is %+v, want False %s %q: another owner's load balancer is not this ControlPlane's", b, c.reason, refusal)
				case c.reason == lodiav1alpha1.ReasonRefused && (b == nil || b.Status != metav1.ConditionTrue || b.Reason != c.reason || !strings.HasSuffix(b.Message, "; "+refusal)):
					t.Errorf("LoadBalancerReady is %+v, want True %s over the stored Service's load balancer, ending with %q", b, c.reason, refusal)
				}
				if !equality.Semantic.DeepEqual(applied.Status.Endpoint, published) {
					t.Errorf("the pass applied the endpoint %+v, want the published %+v", applied.Status.Endpoint, published)
				}
			})
		}
	}
}

func TestOutsideGatewayModeAPassReadsTheControlPlaneLiveOnceAndNothingOfTheGatewayAPI(t *testing.T) {
	for mode, cp := range map[string]*lodiav1alpha1.ControlPlane{"loadBalancer": running(t), "nodePort": runningOnNodePort(t)} {
		t.Run(mode, func(t *testing.T) {
			var live, gatewayAPI atomic.Int32
			read := func(obj runtime.Object) {
				switch obj.(type) {
				case *gatewayv1.Gateway, *gatewayv1.GatewayList, *gatewayv1.TLSRoute, *gatewayv1.TLSRouteList:
					gatewayAPI.Add(1)
				}
			}
			counting := func(reader bool) client.WithWatch {
				return interceptor.NewClient(k8s, interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && reader {
							live.Add(1)
						}
						read(obj)
						return c.Get(ctx, key, obj, opts...)
					},
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						read(list)
						return c.List(ctx, list, opts...)
					},
				})
			}
			r := &workloads.Reconciler{Client: counting(false), Reader: counting(true), SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: revision}
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
				t.Fatal(err)
			}
			if live.Load() != 1 || gatewayAPI.Load() != 0 {
				t.Errorf("the pass read the ControlPlane live %d times and the Gateway API %d times, want once and never", live.Load(), gatewayAPI.Load())
			}
			if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAnObjectAnotherControlPlaneKeepsHoldsEveryWorkload(t *testing.T) {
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
	if c := condition(t, cp); !strings.Contains(c.Message, "Deployment dev-kube-scheduler by ControlPlane prod (UID "+string(other)+")") {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	if result := reconcileNow(t, cp); result.RequeueAfter != time.Minute {
		t.Errorf("requeue after %s, want a minute while another ControlPlane keeps a Deployment", result.RequeueAfter)
	}
	written := 0
	for _, list := range []client.ObjectList{&appsv1.DeploymentList{}, &corev1.ConfigMapList{}, &networkingv1.NetworkPolicyList{}} {
		if err := k8s.List(t.Context(), list, client.InNamespace(ns)); err != nil {
			t.Fatal(err)
		}
		written += meta.LenList(list)
	}
	if fresh := deployment(t, cp, "kube-scheduler"); written != 1 || fresh.ResourceVersion != held.ResourceVersion {
		t.Errorf("%d objects in the namespace, the held Deployment at resourceVersion %s: want the held one alone, unchanged", written, fresh.ResourceVersion)
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e.APIServer.Host != lbAddress {
		t.Errorf("status.endpoint is %+v, want it published from the ControlPlane's own Service", e)
	}
	if c := get(t, cp).Status.Components; c != nil {
		t.Errorf("status.components is %+v, from a Deployment another ControlPlane controls", c)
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

func TestAQuotaThatRefusesTheServiceIsSaid(t *testing.T) {
	ns := namespace(t)
	quota := refuseLoadBalancers(t, ns)

	cp := create(t, ns, loadBalancer())
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused) })
	if c := condition(t, cp); c.Message != "the API server refuses Service dev-kube-apiserver, Service dev-konnectivity; the reason is in Lodia's log" {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	reconciler := &workloads.Reconciler{Client: k8s, Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
		t.Errorf("a pass whose Service is refused returned %v, want the refusal for the backoff", err)
	}

	if err := k8s.Delete(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
}

// A management webhook that fails closed, or that denies with 500, refuses the Service, over which APIServerReady keeps the tenant that serves.
func TestAWebhookOfTheManagementClusterThatFailsOrDeniesRefusesTheService(t *testing.T) {
	for _, hook := range []func(*testing.T) testenv.Hook{
		func(*testing.T) testenv.Hook { return testenv.Uncallable() },
		func(t *testing.T) testenv.Hook { return testenv.Denying(t, http.StatusInternalServerError) },
	} {
		cp := running(t)
		taken := get(t, cp).Generation
		configuration := testenv.RefusingWebhook(hook(t), admissionregistrationv1.RuleWithOperations{
			Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
			Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"services"}},
		}, &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: cp.Namespace}})
		if err := k8s.Create(t.Context(), configuration); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = k8s.Delete(context.Background(), configuration) })
		testenv.Eventually(t, func() error {
			if _, err := operatorAt(k8s, revision).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
				return fmt.Errorf("a pass whose Service the webhook refuses returned %w", err)
			}
			return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+"the API server refuses Service dev-kube-apiserver, Service dev-konnectivity; the reason is in Lodia's log")
		})
	}
}

func TestAPolicyThatRefusesADeploymentIsSaid(t *testing.T) {
	ns := namespace(t)
	binding := refuseScheduler(t, ns)
	cp := create(t, ns, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused) })
	if c := condition(t, cp); c.Message != "the API server refuses Deployment dev-kube-scheduler; the reason is in Lodia's log" {
		t.Errorf("APIServerReady says %q", c.Message)
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e.APIServer.Host != lbAddress {
		t.Errorf("status.endpoint is %+v while the scheduler is refused", e)
	}

	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	reconciler := &workloads.Reconciler{Client: k8s, Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision}
	testenv.Eventually(t, func() error {
		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	})
}

func TestAWaitCountsTheDeploymentsWorkloadsControls(t *testing.T) {
	auditArgs := func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("700"))}}}
	}
	for name, input := range map[string]struct {
		lag, catchUp func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		"CertificatesReady at an older generation": {
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				changeSpec(t, cp, auditArgs)
				setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
				conditionSeen(t, cp, lodiav1alpha1.ConditionDatastoreReady)
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
			},
		},
		"DatastoreReady at an older generation": {
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				changeSpec(t, cp, auditArgs)
				setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
				conditionSeen(t, cp, lodiav1alpha1.ConditionCertificatesReady)
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
			},
		},
		"no status.datastore.etcdServers": {
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				applyStatus(t, cp, "test/datastore", map[string]any{})
				datastoreSeen(t, cp)
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setDatastore(t, cp, lodiav1alpha1.HostPort{Host: "dev-etcd-client." + cp.Namespace + ".svc", Port: 2379})
			},
		},
		"a Secret read once without its data hash": {
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setSecretSeen(t, cp, lodiav1alpha1.KonnectivityServerSecret, "")
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setSecret(t, cp, lodiav1alpha1.KonnectivityServerSecret, "two")
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
			})
			kept := get(t, cp).Generation
			objects := []client.ObjectList{&appsv1.DeploymentList{}, &corev1.ConfigMapList{}, &networkingv1.NetworkPolicyList{}}
			before := resourceVersions(t, cp.Namespace, objects...)
			input.lag(t, cp)
			reconcileNow(t, cp)
			if err := expectAt(cp, kept, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"); err != nil {
				t.Fatal(err)
			}
			if after := resourceVersions(t, cp.Namespace, objects...); fmt.Sprint(after) != fmt.Sprint(before) {
				t.Errorf("a pass that waits wrote:\n%v\nthen\n%v", before, after)
			}

			setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 1, 1 })
			testenv.Eventually(t, func() error {
				return expectAt(cp, kept, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "kube-apiserver has 1 of 2 replicas ready")
			})
			setDeploymentStatus(t, cp, "kube-controller-manager", func(s *appsv1.DeploymentStatus) {
				s.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}
			})
			testenv.Eventually(t, func() error {
				return expectAt(cp, kept, metav1.ConditionTrue, lodiav1alpha1.ReasonProgressDeadlineExceeded,
					"the rollout of Deployment dev-kube-controller-manager passed its progress deadline; kube-apiserver has 1 of 2 replicas ready")
			})
			setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
			testenv.Eventually(t, func() error {
				return expectAt(cp, kept, metav1.ConditionFalse, lodiav1alpha1.ReasonProgressDeadlineExceeded,
					"the rollout of Deployment dev-kube-controller-manager passed its progress deadline; kube-apiserver has 0 of 2 replicas ready")
			})
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-scheduler")); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				return expectAt(cp, kept, metav1.ConditionFalse, lodiav1alpha1.ReasonProgressDeadlineExceeded,
					"the rollout of Deployment dev-kube-controller-manager passed its progress deadline; kube-apiserver has 0 of 2 replicas ready; kube-scheduler has no Deployment")
			})
			expectComponents(t, cp, "2/0/0 2/2/2 0/0/absent")
			expectVersions(t, cp, "v1.37.1 v1.37.1 v1.37.1")
			if n := deployments(t, cp); n != 2 {
				t.Errorf("%d Deployments while Workloads waits, want the two it kept", n)
			}
			for _, component := range []string{"kube-apiserver", "kube-controller-manager"} {
				if err := k8s.Delete(t.Context(), deployment(t, cp, component)); err != nil {
					t.Fatal(err)
				}
			}
			testenv.Eventually(t, func() error {
				return expectAt(cp, kept, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable,
					"kube-apiserver has no Deployment; kube-controller-manager has no Deployment; kube-scheduler has no Deployment")
			})
			expectComponents(t, cp, "0/0/absent 0/0/absent 0/0/absent")
			expectVersions(t, cp, "v1.37.1 v1.37.1 v1.37.1")

			input.catchUp(t, cp)
			for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
				markAvailable(t, eventuallyDeployment(t, cp, component))
			}
			testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
		})
	}
}

func TestWithoutADeploymentOfItsOwnAWaitKeepsItsGeneration(t *testing.T) {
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
	if err := k8s.Create(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	markAvailable(t, held)
	cp := create(t, ns, loadBalancer())
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	setTarget(t, cp)
	testenv.Eventually(t, func() error {
		return expectAt(cp, 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady is not True for generation 1")
	})
	setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
	setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
	endpoints := "waiting for the Datastore controller to publish status.datastore.etcdServers"
	testenv.Eventually(t, func() error {
		return expectAt(cp, 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, endpoints)
	})

	changeSpec(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("700"))}}}
	})
	for _, step := range []struct {
		name   string
		change func()
	}{
		{"the spec change", func() {}},
		{"CertificatesReady at the new generation", func() { setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued") }},
		{"DatastoreReady at the new generation", func() { setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready") }},
		{"status.datastore.etcdServers, the Secrets unhashed", func() {
			setDatastore(t, cp, lodiav1alpha1.HostPort{Host: "dev-etcd-client." + ns + ".svc", Port: 2379})
		}},
	} {
		step.change()
		reconcileNow(t, cp)
		if err := expectAt(cp, 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, endpoints); err != nil {
			t.Fatalf("after %s: %v", step.name, err)
		}
	}
	if c := get(t, cp).Status.Components; c != nil {
		t.Errorf("status.components is %+v from the predecessor's Deployment", c)
	}

	createSecrets(t, cp, "one")
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere)
	})
	if c := condition(t, cp); !strings.Contains(c.Message, "Deployment dev-kube-apiserver by ControlPlane dev (UID "+string(predecessor)+")") {
		t.Errorf("APIServerReady says %q", c.Message)
	}
}

// A refusal over a tenant that serves keeps APIServerReady True with the refusal at the generation taken up, through a wait and a later edit, and a lost replica during the wait, which sends nothing, turns it Unavailable alone.
func TestARefusalOverATenantThatServesKeepsItsAvailability(t *testing.T) {
	inflight := func(requests lodiav1alpha1.FlagValue) func(*lodiav1alpha1.ControlPlaneSpec) {
		return func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(requests)}}}
		}
	}
	const refusal = "the API server refuses Deployment dev-kube-scheduler; the reason is in Lodia's log"
	for name, change := range map[string]func(*testing.T, *lodiav1alpha1.ControlPlane){
		"status.datastore.etcdServers dropped": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			applyStatus(t, cp, "test/datastore", map[string]any{})
		},
		"another spec change": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { changeSpec(t, cp, inflight("800")) },
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			refuseScheduler(t, cp.Namespace)
			update(t, cp, inflight("700"))
			testenv.Eventually(t, func() error {
				return expectAt(cp, 1, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready; "+refusal)
			})

			change(t, cp)
			reconcileNow(t, cp)
			if err := expectAt(cp, 1, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready; "+refusal); err != nil {
				t.Error(err)
			}
			setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
			reconcileNow(t, cp)
			if err := expectAt(cp, 1, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready"); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAWaitComparesItsWriteWithTheServer(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionDatastoreReady, map[string]any{"conditions": []any{map[string]any{
		"type": lodiav1alpha1.ConditionDatastoreReady, "status": string(metav1.ConditionFalse), "reason": lodiav1alpha1.ReasonUnavailable,
		"message": "set by the test", "observedGeneration": get(t, cp).Generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}}})
	stale := get(t, cp)
	kept := *meta.FindStatusCondition(stale.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	applyStatus(t, cp, workloads.FieldManager, map[string]any{"conditions": []any{map[string]any{
		"type": lodiav1alpha1.ConditionAPIServerReady, "status": string(metav1.ConditionFalse), "reason": lodiav1alpha1.ReasonUnavailable,
		"message": "kube-apiserver has 0 of 1 replicas ready", "observedGeneration": kept.ObservedGeneration, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}}})
	held := stale.DeepCopy()
	held.Spec.Paused = new(false)
	cached := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				held.DeepCopyInto(plane)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := (&workloads.Reconciler{Client: cached, Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if err := expectAt(cp, kept.ObservedGeneration, kept.Status, kept.Reason, kept.Message); err != nil {
		t.Error(err)
	}
}

func TestAWaitKeepsTheEndpointAndItsRequeue(t *testing.T) {
	createNode(t, "waiting-node", true, "192.0.2.50")
	cp := controlPlane(t, lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}})
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget) })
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

	setTarget(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	})
	check("a wait at its generation", 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)

	changeSpec(t, cp, inflight("700"))
	check("a kept wait", 1, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)

	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	changeSpec(t, cp, inflight("800"))
	check("a counted wait", 2, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
}

func TestAWaitThatCannotReadWritesNothing(t *testing.T) {
	cp := running(t)
	changeSpec(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "max-requests-inflight", Value: new(lodiav1alpha1.FlagValue("700"))}}}
	})
	reconcileNow(t, cp)
	if err := expectAt(cp, 1, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"); err != nil {
		t.Fatal(err)
	}

	injected := errors.New("injected: the API server did not answer")
	failing := func(fails func(client.Object) bool) client.WithWatch {
		return interceptor.NewClient(k8s, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if fails(obj) {
					return injected
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
	}
	var failed atomic.Bool
	deployments := failing(func(obj client.Object) bool { _, ok := obj.(*appsv1.Deployment); return ok && !failed.Swap(true) })
	controlPlanes := failing(func(obj client.Object) bool { _, ok := obj.(*lodiav1alpha1.ControlPlane); return ok })
	for name, reconciler := range map[string]*workloads.Reconciler{
		"its Deployments":                {Client: noControlPlaneWrite(t, deployments), Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision},
		"APIServerReady from the server": {Client: noControlPlaneWrite(t, k8s), Reader: controlPlanes, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision},
	} {
		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, injected) {
			t.Fatalf("a pass that cannot read %s returned %v, want the read's error", name, err)
		}
	}
}

func TestAFailureAmongTheObjectsEndsThePassInAnErrorAndWritesNoStatus(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	held := get(t, cp)
	held.Spec.Paused = new(false)
	budget := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: cp.Name + "-kube-apiserver", Namespace: cp.Namespace, OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(held, lodiav1alpha1.GroupVersion.WithKind("ControlPlane")),
		}},
		Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "leftover"}}},
	}
	if err := k8s.Create(t.Context(), budget); err != nil {
		t.Fatal(err)
	}
	unavailable := apierrors.NewServiceUnavailable("injected")
	for name, row := range map[string]struct{ read, remove bool }{
		"a NetworkPolicy's read":         {read: true},
		"a PodDisruptionBudget's delete": {remove: true},
	} {
		t.Run(name, func(t *testing.T) {
			failing := interceptor.NewClient(k8s, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					switch o := obj.(type) {
					case *lodiav1alpha1.ControlPlane:
						held.DeepCopyInto(o)
						return nil
					case *networkingv1.NetworkPolicy:
						if row.read {
							return unavailable
						}
					}
					return c.Get(ctx, key, obj, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if _, ok := obj.(*policyv1.PodDisruptionBudget); ok && row.remove {
						return unavailable
					}
					return c.Delete(ctx, obj, opts...)
				},
			})
			r := &workloads.Reconciler{Client: noControlPlaneWrite(t, failing), Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision}
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apierrors.IsServiceUnavailable(err) {
				t.Errorf("the pass returned %v, want the injected error", err)
			}
		})
	}
	if b := budgetOrNil(t, cp, "kube-apiserver"); b == nil {
		t.Error("the PodDisruptionBudget that could not be deleted is gone")
	}
}

func TestAWaitOnAStaleReadKeepsTheGenerationItsConditionNames(t *testing.T) {
	cp := running(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{Replicas: 2}
	})
	pause(t, cp)
	read := get(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionDatastoreReady, map[string]any{"conditions": []any{map[string]any{
		"type":               lodiav1alpha1.ConditionDatastoreReady,
		"status":             string(metav1.ConditionFalse),
		"reason":             lodiav1alpha1.ReasonUnavailable,
		"message":            "set by the test",
		"observedGeneration": read.Generation,
		"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}}})
	stale := get(t, cp)
	pass := func(at *lodiav1alpha1.ControlPlane) {
		t.Helper()
		held := at.DeepCopy()
		held.Spec.Paused = new(false)
		cached := interceptor.NewClient(k8s, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
					held.DeepCopyInto(plane)
					return nil
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		if _, err := (&workloads.Reconciler{Client: cached, Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, Network: network, Resources: resources, Revision: revision}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			t.Fatal(err)
		}
	}

	pass(read)
	if err := expectAt(cp, read.Generation, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"); err != nil {
		t.Fatal(err)
	}
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 1, 1 })
	pass(stale)
	if err := expectAt(cp, read.Generation, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "kube-apiserver has 1 of 2 replicas ready"); err != nil {
		t.Errorf("a wait on a read without APIServerReady at generation %d: %v", read.Generation, err)
	}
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

func refuseLoadBalancers(t *testing.T, ns string) *corev1.ResourceQuota {
	t.Helper()
	none := corev1.ResourceList{corev1.ResourceServicesLoadBalancers: resource.MustParse("0")}
	quota := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: "no-load-balancers", Namespace: ns}, Spec: corev1.ResourceQuotaSpec{Hard: none}}
	if err := k8s.Create(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	quota.Status = corev1.ResourceQuotaStatus{Hard: none, Used: none}
	if err := k8s.Status().Update(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		probe := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns},
			Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, Ports: []corev1.ServicePort{{Port: 443}}},
		}
		if err := k8s.Create(t.Context(), probe, client.DryRunAll); !apistatus.Refused(err) || !strings.Contains(err.Error(), "exceeded quota") {
			return fmt.Errorf("the quota does not refuse a load balancer yet: %w", err)
		}
		return nil
	})
	return quota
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
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    version,
			Endpoint:   endpoint,
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	for _, c := range change {
		c(&cp.Spec)
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

// running brings a ControlPlane to APIServerReady=True.
func running(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := controlPlane(t, loadBalancer(), change...)
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	return cp
}

func runningOnNodePort(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "node-z"}, &corev1.Node{}); apierrors.IsNotFound(err) {
		createNode(t, "node-z", true, "192.0.2.99")
	}
	cp := controlPlane(t, lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, change...)
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	return cp
}

func inputsReady(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	setTarget(t, cp)
	inputsReadyBesidesTheTarget(t, cp)
}

func inputsReadyBesidesTheTarget(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
	setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
	setDatastore(t, cp, lodiav1alpha1.HostPort{Host: "dev-etcd-client." + cp.Namespace + ".svc", Port: 2379})
	createSecrets(t, cp, "one")
	setSecret(t, cp, lodiav1alpha1.APIServerServingSecret, "one")
	setSecret(t, cp, lodiav1alpha1.FrontProxyClientSecret, "one")
}

func reconcileNow(t *testing.T, cp *lodiav1alpha1.ControlPlane) ctrl.Result {
	t.Helper()
	return reconcileThrough(t, cp, k8s)
}

func reconcileThrough(t *testing.T, cp *lodiav1alpha1.ControlPlane, c client.WithWatch) ctrl.Result {
	t.Helper()
	reconciler := &workloads.Reconciler{Client: c, Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: revision}
	result, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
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

func setTarget(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	setTargetAt(t, cp, version, revision)
}

func setTargetAt(t *testing.T, cp *lodiav1alpha1.ControlPlane, version, revision string) {
	t.Helper()
	target := map[string]any{"version": version}
	if revision != "" {
		target["operatorRevision"] = revision
	}
	applyStatus(t, cp, "test/target", map[string]any{"target": target})
	set := get(t, cp).Status.Target
	testenv.Eventually(t, func() error {
		if read := managerReads.targetOf(client.ObjectKeyFromObject(cp)); !equality.Semantic.DeepEqual(read, set) {
			return fmt.Errorf("the suite's manager last read the target %+v, want %+v", read, set)
		}
		return nil
	})
}

func setDatastore(t *testing.T, cp *lodiav1alpha1.ControlPlane, endpoints ...lodiav1alpha1.HostPort) {
	t.Helper()
	var list []any
	for _, e := range endpoints {
		list = append(list, map[string]any{"host": e.Host, "port": int64(e.Port)})
	}
	applyStatus(t, cp, "test/datastore", map[string]any{"datastore": map[string]any{
		"etcdServers":     list,
		"desiredReplicas": int64(1), "readyReplicas": int64(1),
	}})
	members := resources[contract.EtcdResources]
	if err := druidtest.Etcd(t.Context(), k8s, cp.Namespace, cp.Name, nil, (*lodiav1alpha1.Resources)(nil).Requirements(members)); err != nil {
		t.Fatal(err)
	}
}

func datastoreSeen(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	set := get(t, cp).Status.Datastore.EtcdServers
	testenv.Eventually(t, func() error {
		if read, ok := managerReads.datastoreOf(client.ObjectKeyFromObject(cp)); !ok || !equality.Semantic.DeepEqual(read, set) {
			return fmt.Errorf("the suite's manager last read status.datastore.etcdServers %+v, want %+v", read, set)
		}
		return nil
	})
}

func conditionSeen(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType string) {
	t.Helper()
	set := meta.FindStatusCondition(get(t, cp).Status.Conditions, conditionType)
	testenv.Eventually(t, func() error {
		if read := managerReads.conditionOf(client.ObjectKeyFromObject(cp), conditionType); !equality.Semantic.DeepEqual(read, set) {
			return fmt.Errorf("the suite's manager last read %s %+v, want %+v", conditionType, read, set)
		}
		return nil
	})
}

func setTrue(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType, reason string) {
	t.Helper()
	applyStatus(t, cp, "test/"+conditionType, map[string]any{"conditions": []any{map[string]any{
		"type":               conditionType,
		"status":             string(metav1.ConditionTrue),
		"reason":             reason,
		"message":            "set by the test",
		"observedGeneration": get(t, cp).Generation,
		"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}}})
}

func createSecrets(t *testing.T, cp *lodiav1alpha1.ControlPlane, hash string) {
	t.Helper()
	for _, s := range restartOnlySecrets {
		setSecret(t, cp, s, hash)
	}
}

func setSecret(t *testing.T, cp *lodiav1alpha1.ControlPlane, s lodiav1alpha1.Secret, hash string) {
	t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: s.Name(cp.Name), Namespace: cp.Namespace}}
	err := k8s.Get(t.Context(), client.ObjectKeyFromObject(secret), secret)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	secret.Labels = map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	secret.Annotations = map[string]string{lodiav1alpha1.DataHashAnnotation: hash}
	if hash == "" {
		secret.Annotations = nil
	}
	secret.Data = map[string][]byte{"content": []byte("the same data at every hash")}
	if err == nil {
		err = k8s.Update(t.Context(), secret)
	} else {
		err = k8s.Create(t.Context(), secret)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func setSecretSeen(t *testing.T, cp *lodiav1alpha1.ControlPlane, s lodiav1alpha1.Secret, hash string) {
	t.Helper()
	setSecret(t, cp, s, hash)
	key := client.ObjectKey{Namespace: cp.Namespace, Name: s.Name(cp.Name)}
	testenv.Eventually(t, func() error {
		if read, ok := managerReads.dataHashOf(key); !ok || read != hash {
			return fmt.Errorf("the suite's manager last read Secret %s with the data hash %q, want %q", key.Name, read, hash)
		}
		return nil
	})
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
	testenv.Eventually(t, func() error {
		fresh := &appsv1.Deployment{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(d), fresh); err != nil {
			return err
		}
		replicas := *fresh.Spec.Replicas
		fresh.Status = appsv1.DeploymentStatus{ObservedGeneration: fresh.Generation, Replicas: replicas, UpdatedReplicas: replicas, ReadyReplicas: replicas, AvailableReplicas: replicas}
		return k8s.Status().Update(t.Context(), fresh)
	})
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
	changeSpec(t, cp, change)
	setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
	setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
}

func changeSpec(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*lodiav1alpha1.ControlPlaneSpec)) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := get(t, cp)
		change(&fresh.Spec)
		return k8s.Update(t.Context(), fresh)
	})
}

func expectAt(cp *lodiav1alpha1.ControlPlane, generation int64, status metav1.ConditionStatus, reason, message string) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	if c == nil || c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != generation {
		return fmt.Errorf("APIServerReady is %+v, want %s %s %q at generation %d", c, status, reason, message, generation)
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
		for _, s := range []lodiav1alpha1.ComponentStatus{c.APIServer.ComponentStatus, c.ControllerManager, c.Scheduler} {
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
