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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

const execImage = "registry.example/lodia-exec:test"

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
	setDial(t, cp, admin.host)
	return cp, admin
}

func gatewayTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *tenantClient) {
	t.Helper()
	cp, admin := gatewayTenantWithoutAccess(t, namespace)
	setAPIServerReady(t, cp)
	return cp, admin
}

func TestAGatewayTenantGetsApiserverProxy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp, admin := gatewayTenant(t, "tenant-gateway-objects")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})

	agents := get(t, admin, &appsv1.DaemonSet{}, "kube-system", "konnectivity-agent").Spec.Template.Spec
	if agents.DNSPolicy != corev1.DNSDefault || !slices.Contains(agents.Containers[0].Command, "--kubeconfig=/etc/konnectivity-agent/kubeconfig") {
		t.Errorf("the agents resolve with %s and run %v", agents.DNSPolicy, agents.Containers[0].Command)
	}
	if kubeconfig := get(t, admin, &corev1.ConfigMap{}, "kube-system", "konnectivity-agent-kubeconfig").Data["kubeconfig"]; !strings.Contains(kubeconfig, `server: "https://api.dev.example.test:443"`) {
		t.Errorf("the agents' kubeconfig is %q", kubeconfig)
	}

	gatewayOnly := []string{"DaemonSet kube-system/apiserver-proxy", "ConfigMap kube-system/konnectivity-agent-kubeconfig"}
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
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: left}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: dial}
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

func applied(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
}

func TestABlockingDialCostsThePassItsTimeoutAndThePassReports(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-dial-blocked", gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	pause(t, cp)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, cp.Generation),
	}})
	dropsPackets := func(ctx context.Context, _, _ string) (net.Conn, error) {
		timeout, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		<-timeout.Done()
		return nil, timeout.Err()
	}
	setAPIServerReady(t, cp)
	refresh(t, cp)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: dropsPackets}
	start := time.Now()
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Error("a pass that could not reach the tenant succeeded")
	}
	elapsed := time.Since(start)
	t.Logf("the pass took %s", elapsed)
	if elapsed < 9*time.Second || elapsed > 15*time.Second {
		t.Errorf("the pass took %s, want the bindings' 10 s", elapsed)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
}

func TestAPassThatWaitsForTheAPIServerOrHasNothingToDoDialsNoTenant(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := controlPlane(t, "tenant-dials-nothing", gatewayMode)
	publishGateway(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	var dials atomic.Int32
	counting := func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("connection refused")
	}
	r := &tenant.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: counting}
	dialsNothing := func(what string) {
		t.Helper()
		dials.Store(0)
		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil || dials.Load() != 0 || result.RequeueAfter != 0 {
			t.Errorf("a pass over a ControlPlane %s dialled %d times, requeues after %s and returned %v", what, dials.Load(), result.RequeueAfter, err)
		}
	}

	dialsNothing("whose API server is not ready")
	pause(t, cp)
	setAPIServerReady(t, cp)
	dialsNothing("that is paused")
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.Paused = new(false)
		cp.Finalizers = append(cp.Finalizers, "test.lodia.io/hold")
	})
	if err := k8s.Delete(ctx, cp); err != nil {
		t.Fatal(err)
	}
	setAPIServerReady(t, cp)
	dialsNothing("that is deleted")
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = nil })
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
	t.Parallel()
	ctx := t.Context()
	cp, admin := servedTenant(t, "tenant-missing-secret")
	applied(t, cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	pass := func() ctrl.Result {
		t.Helper()
		refresh(t, cp)
		r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, ExecImage: execImage, Dial: dial}
		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	pass()
	for _, name := range []string{"dev-ca-bundle", "dev-lodia-kubeconfig"} {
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

func TestATenantThatAnswersNothingCostsThePassItsTimeoutAndThePassReports(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace string
		applied   bool
	}{
		{"tenant-answers-nothing", false},
		{"tenant-answers-nothing-applied", true},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			cp := controlPlane(t, c.namespace, func(*lodiav1alpha1.ControlPlane) {})
			publish(t, cp)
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
			if elapsed < 10*time.Second || elapsed > 15*time.Second {
				t.Errorf("the pass took %s, want the bindings' 10 s", elapsed)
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
		held      bool
	}{
		{"tenant-slow", false},
		{"tenant-slow-held", true},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, direct, c.held, 2*time.Second)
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

func TestATenantThatHoldsOneKindOfRequestCostsThePassThatRequestsDeadline(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace string
		kind      string
		held      func(*http.Request) bool
		timeouts  time.Duration
	}{
		{"tenant-held-bindings", "binding", ofBinding, 10 * time.Second},
		{"tenant-held-trust", "request for client-ca-file", ofTrust, 10 * time.Second},
		{"tenant-held-applies", "apply of an addon", ofAddon(http.MethodPatch), 40 * time.Second},
		{"tenant-held-deletes", "delete", ofAddon(http.MethodDelete), 40 * time.Second},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, direct, false, 0)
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
	t.Parallel()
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
	for _, name := range []string{"dev-ca-bundle", "dev-lodia-kubeconfig"} {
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
	t.Parallel()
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
