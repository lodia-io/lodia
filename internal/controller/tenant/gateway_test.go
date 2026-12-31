// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	execImage    = "registry.example/lodia-exec:test"
	clientSecret = "apiserver-proxy-client"
)

func gatewayMode(cp *lodiav1alpha1.ControlPlane) {
	cp.Spec.Endpoint = lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
		ParentRef: lodiav1alpha1.ParentReference{Name: "edge", Namespace: "gateways", SectionName: "tls"},
		Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.test", Konnectivity: "konnectivity.dev.example.test", Tunnel: "tunnel.dev.example.test"},
	}}
}

func publishGateway(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	setTarget(t, cp, version, revision)
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": "api.dev.example.test", "port": int64(443)},
		"konnectivity": map[string]any{"host": "konnectivity.dev.example.test", "port": int64(443)},
		"inCluster":    map[string]any{"host": lodiav1alpha1.DefaultAdvertiseAddress, "port": int64(6443)},
		"tunnel":       map[string]any{"host": "tunnel.dev.example.test", "port": int64(443)},
	}})
}

func gatewayIssuer() *pki.Part {
	const year = 365 * 24 * time.Hour
	r := issuer()
	r.LeafLifetime, r.CALifetime = year, 30*year
	return r
}

func gatewayTenantWithoutAccess(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *tenantClient) {
	t.Helper()
	cp := controlPlane(t, namespace, gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, admin.host)
	return cp, admin
}

func gatewayTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *tenantClient) {
	t.Helper()
	cp, admin := gatewayTenantWithoutAccess(t, namespace)
	setAPIServerReady(t, cp)
	return cp, admin
}

func TestAGatewayTenantGetsApiserverProxy(t *testing.T) {
	ctx := t.Context()
	cp, admin := gatewayTenant(t, "tenant-gateway-objects")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})

	pair := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-tunnel-client")
	delivered := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
	if delivered.Type != corev1.SecretTypeTLS || !equality.Semantic.DeepEqual(delivered.Data, map[string][]byte{"tls.crt": pair.Data["tls.crt"], "tls.key": pair.Data["tls.key"]}) {
		t.Errorf("the tenant's Secret is of type %s, with %d keys, and not the pair", delivered.Type, len(delivered.Data))
	}
	agents := get(t, admin, &appsv1.DaemonSet{}, "kube-system", "konnectivity-agent").Spec.Template.Spec
	if agents.DNSPolicy != corev1.DNSDefault || !slices.Contains(agents.Containers[0].Command, "--kubeconfig=/etc/konnectivity-agent/kubeconfig") {
		t.Errorf("the agents resolve with %s and run %v", agents.DNSPolicy, agents.Containers[0].Command)
	}
	if kubeconfig := get(t, admin, &corev1.ConfigMap{}, "kube-system", "konnectivity-agent-kubeconfig").Data["kubeconfig"]; !strings.Contains(kubeconfig, `server: "https://api.dev.example.test:443"`) {
		t.Errorf("the agents' kubeconfig is %q", kubeconfig)
	}

	gatewayOnly := []string{"DaemonSet kube-system/apiserver-proxy", "Secret kube-system/" + clientSecret, "ConfigMap kube-system/konnectivity-agent-kubeconfig"}
	inventory := inventoryOf(t, admin)
	for _, entry := range gatewayOnly {
		if !slices.Contains(inventory, entry) {
			t.Errorf("the inventory does not list %s: %v", entry, inventory)
		}
		obj := objectOf(t, admin, entry)
		if obj.GetLabels()[lodiav1alpha1.ManagedByLabel] != lodiav1alpha1.ManagedBy || !slices.ContainsFunc(obj.GetManagedFields(), func(f metav1.ManagedFieldsEntry) bool {
			return f.Manager == tenant.FieldManager && f.Operation == metav1.ManagedFieldsOperationApply
		}) {
			t.Errorf("%s is not applied as %s with the managed-by label", entry, tenant.FieldManager)
		}
	}

	for _, name := range []string{"kube-proxy", "konnectivity-agent"} {
		other := get(t, admin, &appsv1.DaemonSet{}, "kube-system", name)
		other.Status = appsv1.DaemonSetStatus{ObservedGeneration: other.Generation}
		if err := admin.Status().Update(ctx, other); err != nil {
			t.Fatal(err)
		}
	}
	coredns := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns")
	coredns.Status = appsv1.DeploymentStatus{ObservedGeneration: coredns.Generation, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
	if err := admin.Status().Update(ctx, coredns); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending); err != nil {
			return err
		}
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable); c.Message != "apiserver-proxy 0 of 0 available" {
			return fmt.Errorf("AddonsAvailable says %q", c.Message)
		}
		return nil
	})
	ds := get(t, admin, &appsv1.DaemonSet{}, "kube-system", "apiserver-proxy")
	ds.Status = appsv1.DaemonSetStatus{ObservedGeneration: ds.Generation, DesiredNumberScheduled: 2, UpdatedNumberScheduled: 2, NumberAvailable: 1, NumberMisscheduled: 0}
	if err := admin.Status().Update(ctx, ds); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable); c.Message != "apiserver-proxy 1 of 2 available" {
			return fmt.Errorf("AddonsAvailable says %q", c.Message)
		}
		return nil
	})
	ds = get(t, admin, &appsv1.DaemonSet{}, "kube-system", "apiserver-proxy")
	ds.Status.NumberAvailable = 2
	if err := admin.Status().Update(ctx, ds); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable); err != nil {
			return err
		}
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable); !strings.Contains(c.Message, "apiserver-proxy") {
			return fmt.Errorf("AddonsAvailable says %q", c.Message)
		}
		return nil
	})

	pause(t, cp)
	setAPIServerReady(t, cp)
	refresh(t, cp)
	left := cp.DeepCopy()
	left.Spec.Endpoint = lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: endpointHost}}
	left.Status.Endpoint = lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: endpointHost, Port: apiServerPort},
		Konnectivity: lodiav1alpha1.HostPort{Host: endpointHost, Port: konnectivityPort},
		InCluster:    lodiav1alpha1.HostPort{Host: endpointHost, Port: inClusterPort},
	}
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: left}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: *dial.Load()}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	inventory = inventoryOf(t, admin)
	for _, entry := range gatewayOnly {
		if slices.Contains(inventory, entry) {
			t.Errorf("the inventory still lists %s, which left the render", entry)
		}
		if exists(t, admin, entry) {
			t.Errorf("%s survived leaving the render", entry)
		}
	}
}

type failingSecret struct {
	client.Reader
	name  string
	reads atomic.Int32
}

func (r *failingSecret) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); ok && key.Name == r.name {
		r.reads.Add(1)
		return errReadFailed
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestOnlyGatewayModeReadsTheTunnelsClient(t *testing.T) {
	for _, c := range []struct {
		namespace string
		mode      func(*lodiav1alpha1.ControlPlane)
		published func(*testing.T, *lodiav1alpha1.ControlPlane)
		reads     bool
	}{
		{"tenant-reads-load-balancer", func(*lodiav1alpha1.ControlPlane) {}, publish, false},
		{"tenant-reads-node-port", func(cp *lodiav1alpha1.ControlPlane) {
			cp.Spec.Endpoint = lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}
		}, publish, false},
		{"tenant-reads-name-host", nameHostMode, publishNameHost, false},
		{"tenant-reads-no-host", noHostMode, publishNameHost, false},
		{"tenant-reads-gateway", gatewayMode, publishGateway, true},
	} {
		cp := controlPlane(t, c.namespace, c.mode)
		c.published(t, cp)
		writeCertificates(t, gatewayIssuer(), cp)
		pause(t, cp)
		refresh(t, cp)
		applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
			conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
		}})
		refresh(t, cp)
		reader := &failingSecret{Reader: k8s, name: "dev-tunnel-client"}
		r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: reader, Secrets: reader, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: unreachable}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			t.Errorf("%s: a pass waiting for access returned %v", c.namespace, err)
		}
		setAPIServerReady(t, cp)
		refresh(t, cp)
		r.Client = snapshot{Client: k8s, cp: cp.DeepCopy()}
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if got := errors.Is(err, errReadFailed); got != c.reads {
			t.Errorf("%s: a pass whose read of the tunnel's client fails returned %v, want the read's error: %t", c.namespace, err, c.reads)
		}
		if got := reader.reads.Load() > 0; got != c.reads {
			t.Errorf("%s: %d reads of the tunnel's client, want some: %t", c.namespace, reader.reads.Load(), c.reads)
		}
	}
}

func renew(t *testing.T, cp *lodiav1alpha1.ControlPlane, pair string) {
	t.Helper()
	secret := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-tunnel-client")
	secret.Data["tls.crt"], secret.Data["tls.key"] = []byte(pair+" certificate"), []byte(pair+" key")
	if err := k8s.Update(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
}

func holds(t *testing.T, admin *tenantClient, pair string) error {
	t.Helper()
	secret := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
	if string(secret.Data["tls.crt"]) != pair+" certificate" || string(secret.Data["tls.key"]) != pair+" key" {
		return fmt.Errorf("the tenant's Secret holds %q, want %q", secret.Data["tls.crt"], pair)
	}
	return nil
}

func applied(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
}

func TestARenewalReachesTheTenantWhateverTheConditionsSay(t *testing.T) {
	cp, admin := gatewayTenant(t, "tenant-delivery")
	applied(t, cp)
	arrives := func(pair string) {
		t.Helper()
		renew(t, cp, pair)
		testenv.Eventually(t, func() error { return holds(t, admin, pair) })
	}

	setReplicas(t, cp, 3)
	edited := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
	edited.Data["tls.crt"] = []byte("another manager's edit")
	if err := admin.Update(t.Context(), edited); err != nil {
		t.Fatal(err)
	}
	arrives("while the generation is stuck")
	if ready := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); ready.ObservedGeneration == cp.Generation {
		t.Errorf("APIServerReady describes generation %d, which is not stuck", ready.ObservedGeneration)
	}
	if replicas := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns").Spec.Replicas; replicas == nil || *replicas == 3 {
		t.Errorf("the ordinary apply ran while the generation is stuck: CoreDNS has %v replicas", replicas)
	}

	setAPIServerReady(t, cp)
	applied(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, cp.Generation),
	}})
	arrives("with APIServerReady False, Refused")
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer); err != nil {
			return err
		}
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	})

	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch"}},
		{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"patch"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Resource: "configmaps", Verb: "patch", Namespace: "kube-system"})
	setReplicas(t, cp, 4)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused)
	})
	arrives("while another object is refused")
	if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused); err != nil {
		t.Error(err)
	}
}

func TestAnotherOwnersSecretUnderThatNameIsLeftAlone(t *testing.T) {
	cp, admin := gatewayTenantWithoutAccess(t, "tenant-delivery-foreign")
	theirs := map[string][]byte{"tls.crt": []byte("the owner's certificate"), "tls.key": []byte("the owner's key")}
	if err := admin.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: clientSecret, Labels: map[string]string{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy}},
		Type:       corev1.SecretTypeTLS,
		Data:       theirs,
	}, client.FieldOwner("kubectl-create")); err != nil {
		t.Fatal(err)
	}
	before := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret).ResourceVersion
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere); err != nil {
			return err
		}
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); c.Message != "Secret kube-system/"+clientSecret+" exists and is not Lodia's: its field managers are kubectl-create; delete it" {
			return fmt.Errorf("AddonsApplied says %q", c.Message)
		}
		return nil
	})
	renew(t, cp, "renewed")
	pause(t, cp)
	setAPIServerReady(t, cp)
	refresh(t, cp)
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	after := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
	if after.ResourceVersion != before || !equality.Semantic.DeepEqual(after.Data, theirs) {
		t.Errorf("the owner's Secret went from resourceVersion %s to %s, holding %q", before, after.ResourceVersion, after.Data)
	}
	if slices.ContainsFunc(after.ManagedFields, func(f metav1.ManagedFieldsEntry) bool { return f.Manager == tenant.FieldManager }) {
		t.Errorf("Lodia wrote the owner's Secret: %+v", after.ManagedFields)
	}
	if inventory := inventoryOf(t, admin); slices.Contains(inventory, "Secret kube-system/"+clientSecret) {
		t.Errorf("the inventory lists the owner's Secret: %v", inventory)
	}
}

func TestARenewalReachesATenantWhoseEndpointIsGone(t *testing.T) {
	cp, admin := gatewayTenant(t, "tenant-delivery-no-endpoint")
	applied(t, cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	applyStatus(t, cp, "test/endpoint", map[string]any{})
	refresh(t, cp)
	if cp.Status.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
		t.Fatalf("status.endpoint is still %+v", cp.Status.Endpoint)
	}
	renew(t, cp, "without an endpoint")
	before := *condition(t, cp, lodiav1alpha1.ConditionAddonsApplied)
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	expectSame(t, cp, before)
	if err := holds(t, admin, "without an endpoint"); err != nil {
		t.Error(err)
	}
}

func TestTheFirstWriteIsTheInventorys(t *testing.T) {
	ctx := t.Context()
	cp, admin := gatewayTenantWithoutAccess(t, "tenant-delivery-first")
	if err := admin.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "lodia:operator"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: "lodia:operator"}},
	}); err != nil {
		t.Fatal(err)
	}
	r := &tenant.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	if exists(t, admin, "Secret kube-system/"+clientSecret) {
		t.Error("delivery wrote a Secret that did not exist")
	}
	if exists(t, admin, "ConfigMap kube-system/lodia-inventory") {
		t.Error("a pass waiting for access wrote the inventory")
	}

	setAPIServerReady(t, cp)
	applied(t, cp)
	if !slices.Contains(inventoryOf(t, admin), "Secret kube-system/"+clientSecret) {
		t.Error("the inventory does not list the Secret it wrote")
	}
	pair := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-tunnel-client")
	if delivered := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret); !equality.Semantic.DeepEqual(delivered.Data["tls.crt"], pair.Data["tls.crt"]) {
		t.Error("the Secret does not hold the pair")
	}
}

func TestAnUnchangedPairMovesNoResourceVersion(t *testing.T) {
	cp, admin := gatewayTenant(t, "tenant-delivery-unchanged")
	applied(t, cp)
	pause(t, cp)
	before := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
	for name, access := range map[string]bool{"a pass that applies": true, "a pass that waits": false} {
		if access {
			setAPIServerReady(t, cp)
		} else {
			refresh(t, cp)
			applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
				conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
			}})
		}
		r := &tenant.Reconciler{Client: unpaused{k8s}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
		for range 3 {
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		after := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
		if after.ResourceVersion != before.ResourceVersion || !equality.Semantic.DeepEqual(after.ManagedFields, before.ManagedFields) {
			t.Errorf("%s moved the Secret: resourceVersion %s, then %s; managed fields %+v, then %+v", name, before.ResourceVersion, after.ResourceVersion, before.ManagedFields, after.ManagedFields)
		}
	}
}

func TestABlockingDialCostsDeliveryItsTimeoutAndThePassReports(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-delivery-blocked", gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	pause(t, cp)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, cp.Generation),
	}})
	var dials atomic.Int32
	dropsPackets := func(ctx context.Context, _, _ string) (net.Conn, error) {
		dials.Add(1)
		timeout, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		<-timeout.Done()
		return nil, timeout.Err()
	}
	pass := func() (time.Duration, error) {
		t.Helper()
		refresh(t, cp)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: dropsPackets}
		start := time.Now()
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		return time.Since(start), err
	}

	elapsed, err := pass()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("a pass that waits for access took %s", elapsed)
	if elapsed < 9*time.Second || elapsed > 15*time.Second {
		t.Errorf("a pass that waits for access took %s, want the delivery's 10 s", elapsed)
	}
	if dials.Load() == 0 {
		t.Error("nothing dialled the tenant")
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)

	setAPIServerReady(t, cp)
	elapsed, err = pass()
	if err == nil {
		t.Error("a pass that could not reach the tenant succeeded")
	}
	t.Logf("a pass that binds took %s", elapsed)
	if elapsed < 19*time.Second || elapsed > 25*time.Second {
		t.Errorf("a pass that binds took %s, want the delivery's 10 s and the bindings' 10 s", elapsed)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
}

func TestWhatStopsDelivery(t *testing.T) {
	ctx := t.Context()
	cp := controlPlane(t, "tenant-delivery-stops", gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	var dials atomic.Int32
	counting := func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("connection refused")
	}
	r := &tenant.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: counting}
	pass := func() ctrl.Result {
		t.Helper()
		dials.Store(0)
		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	if result := pass(); dials.Load() == 0 || result.RequeueAfter != time.Hour {
		t.Fatalf("a pass waiting for access dialled %d times and requeues after %s, want a delivery and the apply period", dials.Load(), result.RequeueAfter)
	}

	for _, name := range []string{"dev-tunnel-client", "dev-lodia-kubeconfig"} {
		secret := get(t, k8s, &corev1.Secret{}, cp.Namespace, name)
		own := secret.OwnerReferences
		secret.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: "predecessor", Controller: new(true),
		}}
		if err := k8s.Update(ctx, secret); err != nil {
			t.Fatal(err)
		}
		if pass(); dials.Load() != 0 {
			t.Errorf("a pass dialled the tenant while another owner keeps %s", name)
		}
		secret.OwnerReferences = own
		if err := k8s.Update(ctx, secret); err != nil {
			t.Fatal(err)
		}

		if err := k8s.Delete(ctx, secret); err != nil {
			t.Fatal(err)
		}
		if pass(); dials.Load() != 0 {
			t.Errorf("a pass dialled the tenant without %s", name)
		}
		writeCertificates(t, gatewayIssuer(), cp)
	}

	pause(t, cp)
	if result := pass(); dials.Load() != 0 || result.RequeueAfter != 0 {
		t.Errorf("a paused pass dialled %d times and requeues after %s", dials.Load(), result.RequeueAfter)
	}
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.Paused = new(false)
		cp.Finalizers = append(cp.Finalizers, "test.lodia.io/hold")
	})
	if err := k8s.Delete(ctx, cp); err != nil {
		t.Fatal(err)
	}
	if result := pass(); dials.Load() != 0 || result.RequeueAfter != 0 {
		t.Errorf("a pass over a deleted ControlPlane dialled %d times and requeues after %s", dials.Load(), result.RequeueAfter)
	}
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = nil })

	other := controlPlane(t, "tenant-delivery-other-mode")
	publish(t, other)
	writeCertificates(t, gatewayIssuer(), other)
	dials.Store(0)
	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(other)})
	if err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 0 || result.RequeueAfter != 0 {
		t.Errorf("a loadBalancer pass waiting for access dialled %d times and requeues after %s", dials.Load(), result.RequeueAfter)
	}
}

func TestAFailedDeliveryStopsNothing(t *testing.T) {
	var logged []string
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) {
		if said, _, _ := strings.Cut(args, ` "error"=`); strings.Contains(said, "the tunnel's client certificate") {
			logged = append(logged, said)
		}
	}, funcr.Options{}))
	cp, admin := gatewayTenant(t, "tenant-delivery-fails")
	applied(t, cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	refresh(t, cp)
	renew(t, cp, "through the ordinary apply")
	reaches := *dial.Load()
	var dials atomic.Int32
	firstFails := func(ctx context.Context, network, address string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return nil, errors.New("connection refused")
		}
		return reaches(ctx, network, address)
	}
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: firstFails}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if err := holds(t, admin, "through the ordinary apply"); err != nil {
		t.Errorf("after a delivery that could not reach the tenant: %v", err)
	}

	refresh(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
	}})
	refresh(t, cp)
	r = &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: &failingSecret{Reader: k8s, name: "dev-tunnel-client"}, Secrets: &failingSecret{Reader: k8s, name: "dev-tunnel-client"}, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: reaches}
	if result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil || result.RequeueAfter != time.Hour {
		t.Errorf("a pass whose delivery could not read the pair returned %+v, %v", result, err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)

	refresh(t, cp)
	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Resource: "secrets", Verb: "patch", Namespace: "kube-system"})
	renew(t, cp, "refused")
	setAPIServerReady(t, cp)
	refresh(t, cp)
	r = &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: reaches}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apierrors.IsForbidden(err) {
		t.Errorf("a pass whose applies are refused returned %v, want the ordinary apply's refusal", err)
	}
	if err := holds(t, admin, "through the ordinary apply"); err != nil {
		t.Error(err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused)

	const failed, waits = `"msg"="could not deliver the tunnel's client certificate"`, `"level"=0 "msg"="the tunnel's client certificate is not delivered yet"`
	if want := []string{failed, waits, failed}; !slices.Equal(logged, want) {
		t.Errorf("the passes logged %q, want %q: an error only while APIServerReady is True", logged, want)
	}
}

func TestTheReportNamesThePairThatTheNodesHaveAndSinceWhen(t *testing.T) {
	cp, admin := gatewayTenant(t, "tenant-delivery-reported")
	applied(t, cp)
	pause(t, cp)
	start := time.Now().Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := &tenant.Reconciler{Client: unpaused{k8s}, Reader: k8s, Secrets: k8s, Clock: now, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
	hash := func() string {
		return contract.TunnelClientHash(get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-tunnel-client").Data)
	}
	pass := func(after time.Duration, want lodiav1alpha1.TunnelClientStatus, err func(error) bool) {
		t.Helper()
		now.SetTime(start.Add(after))
		if got := passWith(t, r, cp); !err(got) {
			t.Fatalf("the pass returned %v", got)
		}
		refresh(t, cp)
		if got := cp.Status.Addons.TunnelClient; got.Hash != want.Hash || !got.Since.Equal(&want.Since) {
			t.Errorf("after %s the nodes have %+v, want %+v", after, got, want)
		}
	}
	none := func(err error) bool { return err == nil }
	since := func(after time.Duration) lodiav1alpha1.TunnelClientStatus {
		return lodiav1alpha1.TunnelClientStatus{Hash: hash(), Since: metav1.NewTime(start.Add(after))}
	}

	refresh(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
	}})
	renew(t, cp, "one")
	reported := since(time.Minute)
	pass(time.Minute, reported, none)
	setAPIServerReady(t, cp)
	pass(2*time.Minute, reported, none)
	written := cp.ResourceVersion
	if pass(3*time.Minute, reported, none); cp.ResourceVersion != written {
		t.Error("a pass over a tenant that has the pair wrote the status")
	}

	edited := get(t, admin, &corev1.Secret{}, "kube-system", clientSecret)
	edited.Data["tls.crt"] = []byte("another certificate")
	if err := admin.Update(t.Context(), edited); err != nil {
		t.Fatal(err)
	}
	reported = since(4 * time.Minute)
	pass(4*time.Minute, reported, none)

	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Resource: "secrets", Verb: "patch", Namespace: "kube-system"})
	renew(t, cp, "refused")
	pass(5*time.Minute, reported, apierrors.IsForbidden)
}

func inTenant(t *testing.T, admin *tenantClient) map[string]map[string]any {
	t.Helper()
	objects := map[string]map[string]any{}
	for _, entry := range append(inventoryOf(t, admin), "ConfigMap kube-system/lodia-inventory") {
		objects[entry] = objectOf(t, admin, entry).Object
	}
	return objects
}

func TestASecretTenantCannotUseIsReportedAndNothingIsWritten(t *testing.T) {
	for _, c := range []struct {
		namespace string
		tenant    func(*testing.T, string) (*lodiav1alpha1.ControlPlane, *tenantClient)
		secrets   []string
	}{
		{"tenant-missing-gateway", gatewayTenant, []string{"dev-tunnel-client", "dev-ca-bundle", "dev-lodia-kubeconfig"}},
		{"tenant-missing-load-balancer", servedTenant, []string{"dev-ca-bundle", "dev-lodia-kubeconfig"}},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			ctx := t.Context()
			cp, admin := c.tenant(t, c.namespace)
			applied(t, cp)
			pause(t, cp)
			setAPIServerReady(t, cp)
			pass := func() ctrl.Result {
				t.Helper()
				refresh(t, cp)
				r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
				result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			pass()
			for _, name := range c.secrets {
				notControlled := func(owners func(own []metav1.OwnerReference) []metav1.OwnerReference) func(*corev1.Secret) func() {
					return func(secret *corev1.Secret) func() {
						own := secret.OwnerReferences
						secret.OwnerReferences = owners(slices.Clone(own))
						if err := k8s.Update(ctx, secret); err != nil {
							t.Fatal(err)
						}
						return func() {
							secret.OwnerReferences = own
							if err := k8s.Update(ctx, secret); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				for _, breakage := range []struct {
					message string
					apply   func(*corev1.Secret) func()
				}{
					{"does not exist", func(secret *corev1.Secret) func() {
						if err := k8s.Delete(ctx, secret); err != nil {
							t.Fatal(err)
						}
						return func() {
							secret.ObjectMeta = metav1.ObjectMeta{Namespace: cp.Namespace, Name: name, OwnerReferences: secret.OwnerReferences}
							if err := k8s.Create(ctx, secret); err != nil {
								t.Fatal(err)
							}
						}
					}},
					{"is not controlled by this ControlPlane", notControlled(func([]metav1.OwnerReference) []metav1.OwnerReference { return nil })},
					{"is not controlled by this ControlPlane", notControlled(func([]metav1.OwnerReference) []metav1.OwnerReference {
						return []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "other", UID: "other"}}
					})},
					{"is not controlled by this ControlPlane", notControlled(func(own []metav1.OwnerReference) []metav1.OwnerReference {
						controller := false
						for i := range own {
							own[i].Controller = &controller
						}
						return own
					})},
				} {
					before := inTenant(t, admin)
					restore := breakage.apply(get(t, k8s, &corev1.Secret{}, cp.Namespace, name))
					result := pass()
					after := inTenant(t, admin)
					for entry, object := range before {
						if !equality.Semantic.DeepEqual(object, after[entry]) {
							t.Errorf("a pass whose %s %s wrote %s", name, breakage.message, entry)
						}
					}
					if result.RequeueAfter != time.Hour {
						t.Errorf("while %s %s, the pass requeues after %s, want the apply period", name, breakage.message, result.RequeueAfter)
					}
					for _, conditionType := range []string{lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable} {
						expectNow(t, cp, conditionType, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
						if got := condition(t, cp, conditionType); got.Message != "Secret "+name+" "+breakage.message {
							t.Errorf("while %s %s, %s says %q", name, breakage.message, conditionType, got.Message)
						}
					}
					expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
					restore()
					pass()
					expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
				}
			}
		})
	}
}

func TestDeliveryUsesOnlyWhatThisControlPlaneControls(t *testing.T) {
	ctx := t.Context()
	cp, admin := gatewayTenant(t, "tenant-delivery-controlled")
	applied(t, cp)
	pause(t, cp)
	refresh(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
	}})
	plain := func(*lodiav1alpha1.ControlPlane) {}
	restored := func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "backup"}}
	}
	pass := func(shape func(*lodiav1alpha1.ControlPlane)) {
		t.Helper()
		refresh(t, cp)
		waiting := cp.DeepCopy()
		shape(waiting)
		r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: waiting}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: *dial.Load()}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			t.Fatal(err)
		}
	}
	renew(t, cp, "this ControlPlane's")
	pass(plain)
	if err := holds(t, admin, "this ControlPlane's"); err != nil {
		t.Fatal(err)
	}

	renew(t, cp, "not delivered yet")
	predecessor := metav1.OwnerReference{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: "predecessor"}
	for _, name := range []string{"dev-tunnel-client", "dev-lodia-kubeconfig"} {
		secret := get(t, k8s, &corev1.Secret{}, cp.Namespace, name)
		own := secret.OwnerReferences
		for _, owners := range [][]metav1.OwnerReference{nil, append(slices.Clone(own), predecessor)} {
			secret.OwnerReferences = owners
			if err := k8s.Update(ctx, secret); err != nil {
				t.Fatal(err)
			}
			for shape, change := range map[string]func(*lodiav1alpha1.ControlPlane){"plain": plain, "restored": restored} {
				pass(change)
				if err := holds(t, admin, "this ControlPlane's"); err != nil {
					t.Errorf("%s with the owners %+v, on a %s ControlPlane: %v", name, owners, shape, err)
				}
			}
		}
		secret.OwnerReferences = own
		if err := k8s.Update(ctx, secret); err != nil {
			t.Fatal(err)
		}
	}
	pass(restored)
	if err := holds(t, admin, "not delivered yet"); err != nil {
		t.Error(err)
	}
}

type tenantStand struct {
	dial dialFunc
	open atomic.Int32
}

func tenantServing(t *testing.T, cp *lodiav1alpha1.ControlPlane, handler http.Handler) *tenantStand {
	t.Helper()
	serving := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-apiserver-serving")
	pair, err := tls.X509KeyPair(serving.Data["tls.crt"], serving.Data["tls.key"])
	if err != nil {
		t.Fatal(err)
	}
	stand := &tenantStand{}
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			stand.open.Add(1)
		case http.StateClosed, http.StateHijacked:
			stand.open.Add(-1)
		default:
		}
	}
	server.StartTLS()
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	address := server.Listener.Addr().String()
	stand.dial = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	return stand
}

func answersNothing(t *testing.T, cp *lodiav1alpha1.ControlPlane) dialFunc {
	t.Helper()
	release := make(chan struct{})
	stand := tenantServing(t, cp, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release) })
	return stand.dial
}

const notFound = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`

type slowTenant struct {
	*tenantStand
	delay     atomic.Int64
	delivered atomic.Bool
	meeting   atomic.Pointer[func(http.ResponseWriter, *http.Request) bool]
	onlySent  atomic.Bool
	mu        sync.Mutex
	inventory string
	kept      map[string][]byte
	log       []string
}

func answersSlowly(t *testing.T, cp *lodiav1alpha1.ControlPlane, delay time.Duration, listed []string) *slowTenant {
	t.Helper()
	object := `{"metadata":{"uid":"7a3c","resourceVersion":"42","managedFields":[{"manager":"` + tenant.FieldManager + `","operation":"Apply"}]}`
	s := &slowTenant{kept: map[string][]byte{}}
	s.delay.Store(int64(delay))
	if len(listed) > 0 {
		entries := make([]string, 0, len(listed))
		for _, name := range listed {
			entries = append(entries, `{"version":"v1","kind":"ConfigMap","namespace":"kube-system","name":"`+name+`"}`)
		}
		s.inventory = "[" + strings.Join(entries, ",") + "]"
	}
	s.tenantStand = tenantServing(t, cp, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.log = append(s.log, r.Method+" "+r.URL.Path)
		s.mu.Unlock()
		inventory := strings.HasSuffix(r.URL.Path, "/lodia-inventory")
		if meets := s.meeting.Load(); meets != nil && (*meets)(w, r) {
			return
		}
		select {
		case <-time.After(time.Duration(s.delay.Load())):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case inventory && r.Method == http.MethodPatch:
			var cm struct {
				Data map[string]string `json:"data"`
			}
			_ = json.Unmarshal(body, &cm)
			s.mu.Lock()
			s.inventory = cm.Data["objects"]
			s.mu.Unlock()
			_, _ = w.Write([]byte(`{}`))
		case inventory && r.Method == http.MethodGet:
			s.mu.Lock()
			stored := s.inventory
			s.mu.Unlock()
			if stored == "" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(notFound))
				return
			}
			quoted, _ := json.Marshal(stored)
			_, _ = w.Write([]byte(object + `,"data":{"objects":` + string(quoted) + `}}`))
		case r.Method == http.MethodGet:
			s.mu.Lock()
			kept := s.kept[r.URL.Path]
			s.mu.Unlock()
			switch {
			case kept != nil:
				_, _ = w.Write(kept)
			case s.onlySent.Load():
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(notFound))
			default:
				_, _ = w.Write([]byte(object + `}`))
			}
		case r.Header.Get("Content-Type") == string(types.ApplyYAMLPatchType) && !r.URL.Query().Has("dryRun"):
			applied, err := tenant.AnswerTo(body)
			if err != nil {
				t.Errorf("the pass sent %s to %s: %v", body, r.URL.Path, err)
			}
			s.mu.Lock()
			s.kept[r.URL.Path] = applied
			s.mu.Unlock()
			if strings.HasSuffix(r.URL.Path, "/"+clientSecret) {
				s.delivered.Store(true)
			}
			_, _ = w.Write(applied)
		default:
			_, _ = w.Write([]byte(object + `}`))
		}
	}))
	return s
}

func operatorOf(s *slowTenant) *tenant.Reconciler {
	r := runningOperator()
	r.Dial = s.dial
	return r
}

func appliesOf(sent []string) []string {
	return slices.DeleteFunc(slices.Clone(sent), func(request string) bool {
		return !strings.HasPrefix(request, http.MethodPatch) || strings.HasSuffix(request, "/lodia-inventory") || strings.HasSuffix(request, "/"+trustConfigMap)
	})
}

func (s *slowTenant) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *slowTenant) holdsOnlyWhatItIsSent() {
	s.onlySent.Store(true)
}

func (s *slowTenant) meets(met func(http.ResponseWriter, *http.Request) bool) {
	s.meeting.Store(&met)
}

func (s *slowTenant) holds(held func(*http.Request) bool) {
	s.meets(func(_ http.ResponseWriter, r *http.Request) bool {
		if !held(r) {
			return false
		}
		<-r.Context().Done()
		return true
	})
}

func ofBinding(r *http.Request) bool {
	name, ok := strings.CutPrefix(r.URL.Path, "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/")
	return ok && slices.Contains([]string{"lodia:operator", "lodia:cluster-admins", "lodia:kubelet-api-admins"}, name)
}

func ofAddon(method string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return r.Method == method && !ofBinding(r) && !ofTrust(r) && !strings.HasSuffix(r.URL.Path, "/lodia-inventory")
	}
}

func (s *slowTenant) lists(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inventory = `[{"version":"v1","kind":"ConfigMap","namespace":"kube-system","name":"` + name + `"}]`
}

type endpointMode struct {
	set     func(*lodiav1alpha1.ControlPlane)
	publish func(*testing.T, *lodiav1alpha1.ControlPlane)
}

var (
	direct  = endpointMode{func(*lodiav1alpha1.ControlPlane) {}, publish}
	proxied = endpointMode{nameHostMode, publishNameHost}
	tunnel  = endpointMode{gatewayMode, publishGateway}

	tunnelWithAgentDeployment = endpointMode{func(cp *lodiav1alpha1.ControlPlane) {
		gatewayMode(cp)
		cp.Spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Agent: &lodiav1alpha1.KonnectivityAgent{Mode: "Deployment"}}}
	}, publishGateway}
)

func slowSetUp(t *testing.T, namespace string, mode endpointMode, held bool, delay time.Duration) (*tenant.Reconciler, *lodiav1alpha1.ControlPlane, *slowTenant) {
	t.Helper()
	cp := controlPlane(t, namespace, mode.set)
	mode.publish(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	var listed []string
	if held {
		setTarget(t, cp, version, previous)
		listed = []string{"cm-0", "cm-1", "cm-2", "cm-3", "cm-4", "cm-5", "cm-6", "cm-7"}
	}
	_, stamp, _ := bundleOf(t, cp)
	reportRolledFor(t, cp, stamp)
	refresh(t, cp)
	s := answersSlowly(t, cp, delay, listed)
	return operatorOf(s), cp, s
}

func slowPass(t *testing.T, r *tenant.Reconciler, cp *lodiav1alpha1.ControlPlane, s *slowTenant) (time.Duration, []string, error) {
	t.Helper()
	s.mu.Lock()
	s.log = nil
	s.mu.Unlock()
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	return time.Since(start), s.sent(), err
}

func TestATenantThatAnswersNothingCostsThePassItsTimeoutsAndThePassReports(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace string
		mode      func(*lodiav1alpha1.ControlPlane)
		published func(*testing.T, *lodiav1alpha1.ControlPlane)
		applied   bool
		timeouts  time.Duration
	}{
		{"tenant-answers-nothing-gateway", gatewayMode, publishGateway, false, 20 * time.Second},
		{"tenant-answers-nothing-load-balancer", func(*lodiav1alpha1.ControlPlane) {}, publish, false, 10 * time.Second},
		{"tenant-answers-nothing-applied", func(*lodiav1alpha1.ControlPlane) {}, publish, true, 10 * time.Second},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			cp := controlPlane(t, c.namespace, c.mode)
			c.published(t, cp)
			writeCertificates(t, gatewayIssuer(), cp)
			pause(t, cp)
			setAPIServerReady(t, cp)
			if c.applied {
				appliedAtTheGeneration(t, cp)
			} else {
				applyStatus(t, cp, tenant.FieldManager, map[string]any{})
			}
			refresh(t, cp)
			written := cp.ResourceVersion
			r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: answersNothing(t, cp)}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			ended := make(chan error, 1)
			start := time.Now()
			go func() {
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
				ended <- err
			}()
			select {
			case err := <-ended:
				if err == nil {
					t.Error("a pass on a tenant that answers nothing succeeded")
				}
			case <-time.After(time.Minute):
				t.Fatal("the pass is still running after its minute")
			}
			elapsed := time.Since(start)
			t.Logf("the pass took %s", elapsed)
			if elapsed < c.timeouts || elapsed > c.timeouts+5*time.Second {
				t.Errorf("the pass took %s, want its timeouts' %s", elapsed, c.timeouts)
			}
			if c.applied {
				if refresh(t, cp); cp.ResourceVersion != written {
					t.Errorf("the pass wrote the ControlPlane: resourceVersion %s, then %s, conditions %+v", written, cp.ResourceVersion, cp.Status.Conditions)
				}
				return
			}
			expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
			for _, conditionType := range []string{lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable} {
				expectNow(t, cp, conditionType, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
				if got := condition(t, cp, conditionType); got.Message != "AccessReady is not True for this generation" {
					t.Errorf("%s says %q", conditionType, got.Message)
				}
			}
		})
	}
}

func TestATenantThatAnswersEveryRequestSlowlyHasItsPassEndedByTheMinuteAndItsStatusWrittenAfterIt(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace string
		mode      endpointMode
		held      bool
	}{
		{"tenant-slow-gateway", tunnel, false},
		{"tenant-slow-load-balancer", direct, false},
		{"tenant-slow-held", direct, true},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, c.mode, c.held, 2*time.Second)
			elapsed, _, err := slowPass(t, r, cp, s)
			t.Logf("the pass took %s", elapsed)
			if err == nil {
				t.Error("a pass cut by its minute succeeded")
			}
			if elapsed < time.Minute || elapsed > time.Minute+5*time.Second {
				t.Errorf("the pass took %s, want the minute and the status write after it", elapsed)
			}
			expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
			for _, conditionType := range []string{lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable} {
				if c.held {
					if got := condition(t, cp, conditionType); got.Reason == lodiav1alpha1.ReasonApplying {
						t.Errorf("%s says %s %q, but a held pass writes no status when its reads fail", conditionType, got.Reason, got.Message)
					}
					continue
				}
				expectNow(t, cp, conditionType, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying)
				if got := condition(t, cp, conditionType); !strings.HasPrefix(got.Message, "the last request to the tenant's API server failed: ") || !strings.HasSuffix(got.Message, ": timed out") {
					t.Errorf("%s says %q", conditionType, got.Message)
				}
			}
		})
	}
}

func TestThePairIsDeliveredToATenantThatAnswersEveryRequestIn6s(t *testing.T) {
	t.Parallel()
	r, cp, s := slowSetUp(t, "tenant-delivery-slow", tunnel, false, 6*time.Second)
	elapsed, sent, err := slowPass(t, r, cp, s)
	t.Logf("the pass sent %d requests in %s and returned %v", len(sent), elapsed, err)
	if !s.delivered.Load() {
		t.Error("the tunnel's pair was not delivered to a tenant that answers its read and its apply in 6 s each")
	}
}

func TestATenantThatHoldsOneKindOfRequestCostsThePassThatRequestsDeadline(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace string
		mode      endpointMode
		kind      string
		held      func(*http.Request) bool
		timeouts  time.Duration
	}{
		{"tenant-held-bindings", direct, "binding", ofBinding, 10 * time.Second},
		{"tenant-held-trust", direct, "request for client-ca-file", ofTrust, 10 * time.Second},
		{"tenant-held-applies-load-balancer", direct, "apply of an addon", ofAddon(http.MethodPatch), 40 * time.Second},
		{"tenant-held-applies-gateway", tunnel, "apply of an addon", ofAddon(http.MethodPatch), time.Minute},
		{"tenant-held-deletes", direct, "delete", ofAddon(http.MethodDelete), 40 * time.Second},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, c.mode, false, 0)
			s.lists("left")
			s.holds(c.held)
			elapsed, _, err := slowPass(t, r, cp, s)
			t.Logf("a pass on a tenant that holds every %s took %s and returned %v", c.kind, elapsed, err)
			if err == nil || elapsed < c.timeouts || elapsed > c.timeouts+5*time.Second {
				t.Errorf("a pass on a tenant that holds every %s took %s and returned %v, want an error after %s", c.kind, elapsed, err, c.timeouts)
			}
		})
	}
}

func TestAPassSendsTheRequestsTheTimeoutsAreSizedFor(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace               string
		mode                    endpointMode
		beforeInventory, atRest int
	}{
		{"tenant-requests-defaults", direct, 48, 44},
		{"tenant-requests-proxy", proxied, 50, 46},
		{"tenant-requests-gateway", tunnel, 52, 48},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, c.mode, false, 0)
			s.holdsOnlyWhatItIsSent()
			_, sent, err := slowPass(t, r, cp, s)
			if err != nil {
				t.Fatal(err)
			}
			written := slices.IndexFunc(sent, func(request string) bool {
				return strings.HasPrefix(request, http.MethodPatch) && strings.HasSuffix(request, "/lodia-inventory")
			}) + 1
			if written != c.beforeInventory {
				t.Errorf("a fresh pass wrote the inventory with its request %d, want %d", written, c.beforeInventory)
			}
			for name, r := range map[string]*tenant.Reconciler{"the operator that wrote it": r, "a new one": operatorOf(s)} {
				if _, sent, err := slowPass(t, r, cp, s); err != nil || len(sent) != c.atRest || slices.ContainsFunc(sent, func(request string) bool { return !strings.HasPrefix(request, http.MethodGet) }) {
					t.Errorf("at rest a pass of %s returned %v and sent %d requests, want %d reads: %v", name, err, len(sent), c.atRest, sent)
				}
			}
		})
	}
}

type copyOf struct {
	client.Reader
	name  string
	shown func(*corev1.Secret)
}

func (c copyOf) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if secret, ok := obj.(*corev1.Secret); ok && key.Name == c.name {
		c.shown(secret)
	}
	return nil
}

type countingSecrets struct {
	client.Reader
	reads atomic.Int32
}

func (c *countingSecrets) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		c.reads.Add(1)
	}
	return c.Reader.Get(ctx, key, obj, opts...)
}

func TestACopyOfASecretThatLagsMakesNoPassWaitAndAPassThatWaitsReadsItLive(t *testing.T) {
	cp := controlPlane(t, "tenant-copy-lags", gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	refresh(t, cp)
	pass := func(secrets client.Reader) (*countingSecrets, error) {
		t.Helper()
		refresh(t, cp)
		live := &countingSecrets{Reader: k8s}
		r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: live, Secrets: secrets, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: unreachable}
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		return live, err
	}

	if live, err := pass(k8s); err == nil || live.reads.Load() != 0 {
		t.Errorf("a pass whose copies are usable read %d Secrets live and returned %v, want none and the tenant's refusal", live.reads.Load(), err)
	}
	for _, name := range []string{"dev-ca-bundle", "dev-lodia-kubeconfig", "dev-tunnel-client"} {
		for shape, shown := range map[string]func(*corev1.Secret){
			"not yet adopted": func(s *corev1.Secret) { s.OwnerReferences = nil },
			"kept by another owner": func(s *corev1.Secret) {
				s.OwnerReferences = []metav1.OwnerReference{{APIVersion: "external-secrets.io/v1", Kind: "ExternalSecret", Name: "stranger", UID: "abc", Controller: new(true)}}
			},
		} {
			live, err := pass(copyOf{Reader: k8s, name: name, shown: shown})
			if err == nil || live.reads.Load() == 0 {
				t.Errorf("a pass whose copy of %s is %s read %d Secrets live and returned %v, want a read and the tenant's refusal", name, shape, live.reads.Load(), err)
			}
		}
	}
}

type goneControlPlane struct {
	client.Client
}

func (c goneControlPlane) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestAControlPlaneThatIsGoneLeavesNoClientAndNoConnectionOfTenant(t *testing.T) {
	cp := controlPlane(t, "tenant-forgotten", gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	refresh(t, cp)
	stand := answersSlowly(t, cp, 0, nil)
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: stand.dial}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if got := stand.open.Load(); got != 1 {
		t.Fatalf("the pass left %d connections open, want its kept client's one", got)
	}
	r.Client = goneControlPlane{Client: k8s}
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if got := stand.open.Load(); got != 0 {
			return fmt.Errorf("%d connections are open after the ControlPlane is gone", got)
		}
		return nil
	})
}
