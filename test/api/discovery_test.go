// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"go.lodia.io/lodia/internal/admissionpolicy"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/discoveryserver"
	"go.lodia.io/lodia/internal/sakeys"
)

const discoveryURL = "https://oidc.lodia.test/tenants"

func renderChart(t *testing.T, release, namespace string, set ...string) ([]*unstructured.Unstructured, error) {
	t.Helper()
	chart := filepath.Join(t.TempDir(), "lodia")
	if err := os.CopyFS(chart, os.DirFS(filepath.Join("..", "..", "charts", "lodia"))); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(chart, "charts")); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(chart, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := yaml.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	delete(meta, "dependencies")
	if raw, err = yaml.Marshal(meta); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chart, "Chart.yaml"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"template", release, chart, "--namespace", namespace}
	for _, s := range set {
		args = append(args, "--set", s)
	}
	var stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), "helm", args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, errors.New(stderr.String())
	}
	var objects []*unstructured.Unstructured
	docs := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(out)))
	for {
		doc, err := docs.Read()
		if errors.Is(err, io.EOF) {
			return objects, nil
		}
		if err != nil {
			t.Fatal(err)
		}
		obj := decode(t, string(doc))
		if obj.Object != nil {
			objects = append(objects, obj)
		}
	}
}

func discoveryObjects(t *testing.T, release, namespace string, set ...string) map[string]*unstructured.Unstructured {
	t.Helper()
	objects, err := renderChart(t, release, namespace, append([]string{"discovery.url=" + discoveryURL}, set...)...)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*unstructured.Unstructured{}
	for _, obj := range objects {
		if obj.GetLabels()["app.kubernetes.io/name"] == "lodia-discovery" {
			out[obj.GetKind()+" "+obj.GetNamespace()+"/"+obj.GetName()] = obj
		}
	}
	return out
}

func typed[T any](t *testing.T, objects map[string]*unstructured.Unstructured, key string) *T {
	t.Helper()
	obj, ok := objects[key]
	if !ok {
		t.Fatalf("the chart renders no %s; it renders %v", key, slices.Sorted(maps.Keys(objects)))
	}
	out := new(T)
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestTheChartRendersTheDiscoveryServerOnlyWithAURL(t *testing.T) {
	objects, err := renderChart(t, "lodia", "lodia-system")
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range objects {
		if obj.GetLabels()["app.kubernetes.io/name"] == "lodia-discovery" || strings.Contains(obj.GetName(), "discovery") || obj.GetKind() == "Namespace" || obj.GetKind() == "NetworkPolicy" {
			t.Errorf("without discovery.url the chart renders the %s %s", obj.GetKind(), obj.GetName())
		}
	}

	policy := discovery.PolicyName("lodia-discovery")
	want := []string{
		"ClusterRole /lodia-discovery-policy",
		"ClusterRoleBinding /lodia-discovery-policy",
		"Deployment lodia-discovery/lodia-discovery",
		"Namespace /lodia-discovery",
		"NetworkPolicy lodia-discovery/lodia-discovery",
		"PodDisruptionBudget lodia-discovery/lodia-discovery",
		"Role lodia-discovery/lodia-discovery",
		"RoleBinding lodia-discovery/lodia-discovery",
		"Service lodia-discovery/lodia-discovery",
		"ServiceAccount lodia-discovery/lodia-discovery",
		"ValidatingAdmissionPolicy /" + policy,
		"ValidatingAdmissionPolicyBinding /" + policy,
	}
	if got := slices.Sorted(maps.Keys(discoveryObjects(t, "lodia", "lodia-system"))); !slices.Equal(got, want) {
		t.Fatalf("with discovery.url the chart renders\n%v\nwant\n%v", got, want)
	}
}

func TestTheChartRendersTheDiscoveryServer(t *testing.T) {
	const ns = "oidc"
	objects := discoveryObjects(t, "edge", "platform",
		"discovery.namespace="+ns,
		"discovery.namespaceLabels.elbv2\\.k8s\\.aws/pod-readiness-gate-inject=enabled",
		"discovery.namespaceLabels.pod-security\\.kubernetes\\.io/enforce=privileged",
		"discovery.service.annotations.cloud\\.google\\.com/backend-config=oidc",
		"discovery.resources.requests.cpu=20m",
		"discovery.goMemLimit=96MiB",
		"tunnelImage.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	)
	policy := discovery.PolicyName(ns)
	selector := map[string]string{"app.kubernetes.io/name": "lodia-discovery", "app.kubernetes.io/instance": "edge"}

	namespace := typed[corev1.Namespace](t, objects, "Namespace /"+ns)
	for key, value := range map[string]string{"pod-security.kubernetes.io/enforce": "restricted", "elbv2.k8s.aws/pod-readiness-gate-inject": "enabled"} {
		if namespace.Labels[key] != value {
			t.Errorf("the namespace's label %s is %q, want %q", key, namespace.Labels[key], value)
		}
	}

	deployment := typed[appsv1.Deployment](t, objects, "Deployment "+ns+"/edge-discovery")
	pod := deployment.Spec.Template.Spec
	if *deployment.Spec.Replicas != 2 || pod.PriorityClassName != "" || pod.ServiceAccountName != "edge-discovery" || !maps.Equal(deployment.Spec.Template.Labels, selector) {
		t.Errorf("the Deployment: %d replicas, priority class %q, ServiceAccount %q, labels %v", *deployment.Spec.Replicas, pod.PriorityClassName, pod.ServiceAccountName, deployment.Spec.Template.Labels)
	}
	if len(pod.TopologySpreadConstraints) != 1 || pod.TopologySpreadConstraints[0].TopologyKey != "kubernetes.io/hostname" || !maps.Equal(pod.TopologySpreadConstraints[0].LabelSelector.MatchLabels, selector) {
		t.Errorf("the Deployment spreads by %+v", pod.TopologySpreadConstraints)
	}
	if len(pod.Containers) != 1 {
		t.Fatalf("the Deployment runs %d containers", len(pod.Containers))
	}
	c := pod.Containers[0]
	wantArgs := []string{"discovery", "--url=" + discoveryURL, "--namespace=" + ns, "--policy=" + policy, "--listen=:8080", "--probe-listen=:8081"}
	if !slices.Equal(c.Args, wantArgs) || c.Image != "ghcr.io/lodia-io/lodia-tunnel@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" {
		t.Errorf("the container runs %s %v", c.Image, c.Args)
	}
	if c.ReadinessProbe.HTTPGet.Path != "/readyz" || c.ReadinessProbe.HTTPGet.Port.String() != "probes" || c.LivenessProbe.HTTPGet.Path != "/healthz" || c.LivenessProbe.HTTPGet.Port.String() != "probes" {
		t.Errorf("the probes are %+v and %+v", c.ReadinessProbe.HTTPGet, c.LivenessProbe.HTTPGet)
	}
	ports := map[string]int32{}
	for _, p := range c.Ports {
		ports[p.Name] = p.ContainerPort
	}
	if !maps.Equal(ports, map[string]int32{"http": 8080, "probes": 8081}) {
		t.Errorf("the container's ports are %v", ports)
	}
	if len(c.Env) != 1 || c.Env[0].Name != "GOMEMLIMIT" || c.Env[0].Value != "96MiB" {
		t.Errorf("the container's environment is %v", c.Env)
	}
	if c.Resources.Requests.Cpu().String() != "20m" || c.Resources.Requests.Memory().String() != "32Mi" || c.Resources.Limits.Memory().String() != "64Mi" {
		t.Errorf("the container's resources are %v", c.Resources)
	}
	if c.SecurityContext == nil || c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem ||
		pod.SecurityContext == nil || pod.SecurityContext.RunAsNonRoot == nil || !*pod.SecurityContext.RunAsNonRoot {
		t.Errorf("the pod runs with %+v and %+v", pod.SecurityContext, c.SecurityContext)
	}

	service := typed[corev1.Service](t, objects, "Service "+ns+"/edge-discovery")
	if service.Spec.Type != corev1.ServiceTypeClusterIP || !maps.Equal(service.Spec.Selector, selector) ||
		len(service.Spec.Ports) != 1 || service.Spec.Ports[0].TargetPort.String() != "http" || service.Annotations["cloud.google.com/backend-config"] != "oidc" {
		t.Errorf("the Service is %+v with annotations %v", service.Spec, service.Annotations)
	}

	budget := typed[policyv1.PodDisruptionBudget](t, objects, "PodDisruptionBudget "+ns+"/edge-discovery")
	if budget.Spec.MaxUnavailable.IntValue() != 1 || *budget.Spec.UnhealthyPodEvictionPolicy != policyv1.AlwaysAllow || !maps.Equal(budget.Spec.Selector.MatchLabels, selector) {
		t.Errorf("the PodDisruptionBudget is %+v", budget.Spec)
	}

	role := typed[rbacv1.Role](t, objects, "Role "+ns+"/edge-discovery")
	if len(role.Rules) != 1 || !slices.Equal(role.Rules[0].Resources, []string{"configmaps"}) || !slices.Equal(role.Rules[0].Verbs, []string{"list", "watch"}) {
		t.Errorf("the Role grants %+v", role.Rules)
	}
	roleBinding := typed[rbacv1.RoleBinding](t, objects, "RoleBinding "+ns+"/edge-discovery")
	if roleBinding.RoleRef.Name != "edge-discovery" || len(roleBinding.Subjects) != 1 || roleBinding.Subjects[0].Name != "edge-discovery" || roleBinding.Subjects[0].Namespace != ns {
		t.Errorf("the RoleBinding is %+v %+v", roleBinding.RoleRef, roleBinding.Subjects)
	}
	clusterRole := typed[rbacv1.ClusterRole](t, objects, "ClusterRole /edge-discovery-policy")
	if len(clusterRole.Rules) != 1 || !slices.Equal(clusterRole.Rules[0].ResourceNames, []string{policy}) || !slices.Equal(clusterRole.Rules[0].Verbs, []string{"get", "list", "watch"}) ||
		!slices.Equal(clusterRole.Rules[0].Resources, []string{"validatingadmissionpolicies", "validatingadmissionpolicybindings"}) {
		t.Errorf("the ClusterRole grants %+v", clusterRole.Rules)
	}
	clusterRoleBinding := typed[rbacv1.ClusterRoleBinding](t, objects, "ClusterRoleBinding /edge-discovery-policy")
	subjects := []string{}
	for _, s := range clusterRoleBinding.Subjects {
		subjects = append(subjects, s.Kind+" "+s.Namespace+"/"+s.Name)
	}
	if clusterRoleBinding.RoleRef.Name != "edge-discovery-policy" || !slices.Equal(subjects, []string{"ServiceAccount " + ns + "/edge-discovery", "ServiceAccount platform/edge"}) {
		t.Errorf("the ClusterRoleBinding binds %v to %s", subjects, clusterRoleBinding.RoleRef.Name)
	}

	vap := typed[admissionregistrationv1.ValidatingAdmissionPolicy](t, objects, "ValidatingAdmissionPolicy /"+policy)
	if *vap.Spec.FailurePolicy != admissionregistrationv1.Fail || !maps.Equal(vap.Spec.MatchConstraints.NamespaceSelector.MatchLabels, map[string]string{"kubernetes.io/metadata.name": ns}) ||
		!strings.Contains(vap.Spec.Validations[0].Expression, "'system:serviceaccount:platform:edge'") {
		t.Errorf("the write policy is %+v", vap.Spec)
	}
	vapb := typed[admissionregistrationv1.ValidatingAdmissionPolicyBinding](t, objects, "ValidatingAdmissionPolicyBinding /"+policy)
	if why := admissionpolicy.Unenforced(vap, vapb); why != "" {
		t.Errorf("the rendered write policy is not in place: %s", why)
	}
}

func TestTheDiscoveryNetworkPolicyAdmitsItsPortsFromAnywhereAndDialsTheManagementAPIAndDNS(t *testing.T) {
	for _, c := range []struct {
		name   string
		set    []string
		egress []string
	}{
		{"by default", nil, []string{"TCP/443 TCP/6443", "UDP/53 TCP/53"}},
		{"other ports", []string{"network.managementAPIPorts={6443}", "network.dnsPorts={53,5353}"}, []string{"TCP/6443", "UDP/53 TCP/53 UDP/5353 TCP/5353"}},
		{"no management API port", []string{"network.managementAPIPorts=null"}, []string{"UDP/53 TCP/53"}},
		{"no DNS port", []string{"network.dnsPorts=null"}, []string{"TCP/443 TCP/6443"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			np := typed[networkingv1.NetworkPolicy](t, discoveryObjects(t, "lodia", "lodia-system", c.set...), "NetworkPolicy lodia-discovery/lodia-discovery")
			if !maps.Equal(np.Spec.PodSelector.MatchLabels, map[string]string{"app.kubernetes.io/name": "lodia-discovery", "app.kubernetes.io/instance": "lodia"}) ||
				!slices.Equal(np.Spec.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}) {
				t.Fatalf("the NetworkPolicy selects %v for %v", np.Spec.PodSelector, np.Spec.PolicyTypes)
			}
			var ingress []string
			for _, rule := range np.Spec.Ingress {
				if len(rule.From) != 0 {
					t.Errorf("an ingress rule admits only %+v", rule.From)
				}
				ingress = append(ingress, rulePorts(rule.Ports))
			}
			if !slices.Equal(ingress, []string{"TCP/8080", "TCP/8081"}) {
				t.Errorf("the ingress rules admit %v", ingress)
			}
			var egress []string
			for _, rule := range np.Spec.Egress {
				if len(rule.To) != 0 || len(rule.Ports) == 0 {
					t.Errorf("an egress rule reaches %+v on %v", rule.To, rule.Ports)
				}
				egress = append(egress, rulePorts(rule.Ports))
			}
			if !slices.Equal(egress, c.egress) {
				t.Errorf("the egress rules admit %v, want %v", egress, c.egress)
			}
		})
	}
}

func rulePorts(ports []networkingv1.NetworkPolicyPort) string {
	var out []string
	for _, p := range ports {
		out = append(out, string(*p.Protocol)+"/"+p.Port.String())
	}
	return strings.Join(out, " ")
}

func TestTheDiscoveryNamespaceIsOneOfItsOwn(t *testing.T) {
	for _, c := range []struct {
		name string
		set  []string
		want string
	}{
		{"the release's", []string{"discovery.namespace=lodia-system"}, "not the release's"},
		{"etcd-druid's apart", []string{"discovery.namespace=druid", "etcdDruid.enabled=false", "etcdDruidNamespace=druid", "etcdDruidVersion=v0.39.2", "etcdDruidDeployment=etcd-druid", "etcdDruidStatusSyncPeriod=15s"}, "not etcd-druid's"},
		{"none", []string{"discovery.namespace="}, "discovery.namespace must name"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := renderChart(t, "lodia", "lodia-system", append([]string{"discovery.url=" + discoveryURL}, c.set...)...)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want a failure naming %q, got %v", c.want, err)
			}
		})
	}
	if _, err := renderChart(t, "lodia", "lodia-system", "discovery.url="+discoveryURL, "discovery.namespace=lodia-system-discovery", "etcdDruid.enabled=false", "etcdDruidNamespace=druid",
		"etcdDruidVersion=v0.39.2", "etcdDruidDeployment=etcd-druid", "etcdDruidStatusSyncPeriod=15s"); err != nil {
		t.Fatalf("a namespace of its own: %v", err)
	}
}

func installDiscovery(t *testing.T, namespace string, kinds ...string) map[string]*unstructured.Unstructured {
	t.Helper()
	objects := discoveryObjects(t, "lodia", "lodia-system", "discovery.namespace="+namespace)
	ctx := context.Background()
	var created []*unstructured.Unstructured
	for _, kind := range kinds {
		for key, obj := range objects {
			if strings.HasPrefix(key, kind+" ") {
				if err := k8s.Create(ctx, obj.DeepCopy()); err != nil {
					t.Fatalf("create the %s: %v", key, err)
				}
				created = append(created, obj)
			}
		}
	}
	t.Cleanup(func() {
		for _, obj := range slices.Backward(created) {
			if obj.GetKind() == "Namespace" {
				continue
			}
			if err := k8s.Delete(context.Background(), obj.DeepCopy()); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		}
	})
	return objects
}

func configMap(namespace, name string, labelled bool) *corev1.ConfigMap {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}, Data: map[string]string{"k": "v"}}
	if labelled {
		cm.Labels = map[string]string{discovery.ControlPlaneLabel: "tenant"}
	}
	return cm
}

func TestTheDiscoveryWritePolicyLeavesTheDocumentsToTheOperator(t *testing.T) {
	needsEnvtest(t)
	const ns, elsewhere = "discovery-policy", "discovery-elsewhere"
	ensureNamespaces(t, elsewhere)
	ctx := context.Background()
	clients := map[string]client.Client{}
	for name, username := range map[string]string{"operator": "system:serviceaccount:lodia-system:lodia", "other": "mallory"} {
		user, err := env.AddUser(envtest.User{Name: username, Groups: []string{"system:masters"}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if clients[name], err = client.New(user.Config(), client.Options{}); err != nil {
			t.Fatal(err)
		}
	}
	operator, other := clients["operator"], clients["other"]

	installDiscovery(t, ns, "Namespace")
	planted := configMap(ns, "planted", true)
	planted.Immutable = new(true)
	planted.Finalizers = []string{"example.com/hold"}
	if err := k8s.Create(ctx, planted); err != nil {
		t.Fatal(err)
	}
	plantedByOther := configMap(ns, "planted-other", false)
	plantedByOther.Immutable = new(true)
	plantedByOther.Finalizers = []string{"example.com/hold"}
	if err := k8s.Create(ctx, plantedByOther); err != nil {
		t.Fatal(err)
	}
	installDiscovery(t, ns, "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding")
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsForbidden(other.Create(ctx, configMap(ns, "probe", true), client.DryRunAll)), nil
	})
	if err != nil {
		t.Fatalf("the write policy never refused another writer: %v", err)
	}

	admitted := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("want admitted, got %v", err)
		}
	}
	refused := func(t *testing.T, err error, want string) {
		t.Helper()
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), want) {
			t.Fatalf("want Forbidden with %q, got %v", want, err)
		}
	}
	const onlyOperator = "only system:serviceaccount:lodia-system:lodia writes a ConfigMap labelled lodia.io/control-plane here"
	const neverImmutable = "no ConfigMap here is made immutable"
	updated := func(c client.Client, name string, change func(*corev1.ConfigMap)) error {
		cm := &corev1.ConfigMap{}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, cm); err != nil {
			t.Fatal(err)
		}
		change(cm)
		return c.Update(ctx, cm)
	}

	t.Run("the operator writes a document", func(t *testing.T) {
		admitted(t, operator.Create(ctx, configMap(ns, "document", true)))
		admitted(t, updated(operator, "document", func(cm *corev1.ConfigMap) { cm.Data["k"] = "w" }))
		admitted(t, updated(operator, "document", func(cm *corev1.ConfigMap) { cm.BinaryData = map[string][]byte{"b": {1}} }))
		admitted(t, updated(operator, "document", func(cm *corev1.ConfigMap) { cm.Labels["extra"] = "x" }))
	})
	t.Run("another writer", func(t *testing.T) {
		refused(t, other.Create(ctx, configMap(ns, "forged", true)), onlyOperator)
		refused(t, updated(other, "document", func(cm *corev1.ConfigMap) { cm.Data["k"] = "forged" }), onlyOperator)
		refused(t, updated(other, "document", func(cm *corev1.ConfigMap) { cm.BinaryData = map[string][]byte{"b": {2}} }), onlyOperator)
		refused(t, updated(other, "document", func(cm *corev1.ConfigMap) { cm.Labels["extra"] = "y" }), onlyOperator)
		refused(t, updated(other, "document", func(cm *corev1.ConfigMap) { delete(cm.Labels, discovery.ControlPlaneLabel) }), onlyOperator)
		admitted(t, other.Create(ctx, configMap(ns, "unlabelled", false)))
		admitted(t, updated(other, "unlabelled", func(cm *corev1.ConfigMap) { cm.Data["k"] = "w" }))
		refused(t, updated(other, "unlabelled", func(cm *corev1.ConfigMap) { cm.Labels = map[string]string{discovery.ControlPlaneLabel: "tenant"} }), onlyOperator)
		admitted(t, updated(other, "document", func(cm *corev1.ConfigMap) { cm.Annotations = map[string]string{"example.com/note": "x"} }))
		admitted(t, updated(other, "document", func(cm *corev1.ConfigMap) { cm.Finalizers = []string{"example.com/hold"} }))
		admitted(t, updated(other, "document", func(cm *corev1.ConfigMap) { cm.Finalizers = nil }))
		admitted(t, other.Delete(ctx, configMap(ns, "document", true)))
		admitted(t, other.Create(ctx, configMap(elsewhere, "labelled", true)))
	})
	t.Run("immutable", func(t *testing.T) {
		immutable := configMap(ns, "immutable", false)
		immutable.Immutable = new(true)
		refused(t, other.Create(ctx, immutable), neverImmutable)
		immutableDocument := configMap(ns, "immutable-document", true)
		immutableDocument.Immutable = new(true)
		refused(t, operator.Create(ctx, immutableDocument), neverImmutable)
		refused(t, updated(other, "unlabelled", func(cm *corev1.ConfigMap) { cm.Immutable = new(true) }), neverImmutable)
		admitted(t, operator.Create(ctx, configMap(ns, "mutable-document", true)))
		refused(t, updated(operator, "mutable-document", func(cm *corev1.ConfigMap) { cm.Immutable = new(true) }), neverImmutable)
		admitted(t, updated(other, "unlabelled", func(cm *corev1.ConfigMap) { cm.Immutable = new(false) }))
		elsewhereImmutable := configMap(elsewhere, "immutable", false)
		elsewhereImmutable.Immutable = new(true)
		admitted(t, other.Create(ctx, elsewhereImmutable))
	})
	t.Run("a finalizer leaves a ConfigMap made immutable before the policy", func(t *testing.T) {
		admitted(t, updated(other, "planted-other", func(cm *corev1.ConfigMap) { cm.Finalizers = nil }))
		admitted(t, other.Delete(ctx, configMap(ns, "planted", true)))
		admitted(t, updated(operator, "planted", func(cm *corev1.ConfigMap) { cm.Finalizers = nil }))
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: "planted"}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the planted document without its finalizer: %v", err)
		}
	})
}

func TestTheDiscoveryServerServesUnderItsRenderedRoles(t *testing.T) {
	needsEnvtest(t)
	const ns = "discovery-roles"
	objects := installDiscovery(t, ns, "Namespace", "ServiceAccount", "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding", "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding")
	policy := typed[admissionregistrationv1.ValidatingAdmissionPolicy](t, objects, "ValidatingAdmissionPolicy /"+discovery.PolicyName(ns))
	ctx := context.Background()

	user := func(name string, groups ...string) *envtest.AuthenticatedUser {
		t.Helper()
		u, err := env.AddUser(envtest.User{Name: name, Groups: groups}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	operatorUser := user("system:serviceaccount:lodia-system:lodia", "system:serviceaccounts", "system:serviceaccounts:lodia-system", "system:authenticated")
	operatorReads, err := client.New(operatorUser.Config(), client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	read := &admissionregistrationv1.ValidatingAdmissionPolicyList{}
	if err := operatorReads.List(ctx, read, client.MatchingFields{"metadata.name": policy.Name}); err != nil || len(read.Items) != 1 {
		t.Fatalf("the operator lists the write policy by name: %d, %v", len(read.Items), err)
	}
	if err := operatorReads.List(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyList{}); !apierrors.IsForbidden(err) {
		t.Fatalf("the operator lists every policy: %v", err)
	}
	writer, err := client.New(user("system:serviceaccount:lodia-system:lodia", "system:masters").Config(), client.Options{})
	if err != nil {
		t.Fatal(err)
	}

	stored := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	if err := k8s.Get(ctx, client.ObjectKey{Name: policy.Name}, stored); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(stored.CreationTimestamp.Add(discovery.PolicyGrace + time.Second)))
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	set, err := sakeys.Load(map[string][]byte{"signing.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})})
	if err != nil {
		t.Fatal(err)
	}
	uid := string(uuid.NewUUID())
	data, err := discovery.Render(discovery.Issuer(discoveryURL, uid), set)
	if err != nil {
		t.Fatal(err)
	}
	document := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: uid, Namespace: ns, Labels: map[string]string{
			discovery.ControlPlaneLabel: "tenant", discovery.ControlPlaneUIDLabel: uid, discovery.ControlPlaneNamespaceLabel: "team-a",
		}},
		Data: data,
	}
	if err := writer.Create(ctx, document); err != nil {
		t.Fatal(err)
	}

	server := user("system:serviceaccount:"+ns+":lodia-discovery", "system:serviceaccounts", "system:serviceaccounts:"+ns, "system:authenticated")
	s, err := discoveryserver.New(server.Config(), discoveryserver.Options{URL: discoveryURL, Namespace: ns, Policy: discovery.PolicyName(ns), Log: slog.New(slog.NewTextHandler(t.Output(), nil))})
	if err != nil {
		t.Fatal(err)
	}
	public, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	probes, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.Serve(serveCtx, public, probes) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	get := func(url string) (int, string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err.Error()
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
		ready, _ := get("http://" + probes.Addr().String() + "/readyz")
		status, body := get("http://" + public.Addr().String() + "/tenants/" + uid + discovery.JWKSPath)
		return ready == http.StatusOK && status == http.StatusOK && body == data[discovery.JWKSKey], nil
	})
	if err != nil {
		t.Fatalf("the server under its rendered roles never served the document: %v", err)
	}
}
