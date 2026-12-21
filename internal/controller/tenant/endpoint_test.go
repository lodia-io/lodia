// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/tenant"
)

func serverOf(t *testing.T, admin *tenantClient, namespace, name, key string) string {
	t.Helper()
	kubeconfig, err := clientcmd.Load([]byte(get(t, admin, &corev1.ConfigMap{}, namespace, name).Data[key]))
	if err != nil {
		t.Fatal(err)
	}
	var servers []string
	for _, cluster := range kubeconfig.Clusters {
		servers = append(servers, cluster.Server)
	}
	slices.Sort(servers)
	return fmt.Sprint(servers)
}

func wiring(t *testing.T, admin *tenantClient) string {
	t.Helper()
	slice := get(t, admin, &discoveryv1.EndpointSlice{}, "default", "kubernetes")
	var addresses []string
	for _, e := range slice.Endpoints {
		addresses = append(addresses, e.Addresses...)
	}
	var ports []int32
	for _, p := range slice.Ports {
		if p.Port != nil {
			ports = append(ports, *p.Port)
		}
	}
	return fmt.Sprintf("cluster-info %s, kube-proxy %s, EndpointSlice default/kubernetes %v %v",
		serverOf(t, admin, "kube-public", "cluster-info", "kubeconfig"), serverOf(t, admin, "kube-system", "kube-proxy", "kubeconfig.conf"), addresses, ports)
}

func configHash(t *testing.T, admin *tenantClient) string {
	t.Helper()
	return get(t, admin, &appsv1.DaemonSet{}, "kube-system", "kube-proxy").Spec.Template.Annotations["lodia.io/config-hash"]
}

func TestAHeldTenantWhoseEndpointMovesIsGrantedAtOnceAndRendersIt(t *testing.T) {
	const at, moved = "cluster-info [https://203.0.113.10:443], kube-proxy [https://203.0.113.10:443], EndpointSlice default/kubernetes [203.0.113.10] [443]",
		"cluster-info [https://203.0.113.77:31443], kube-proxy [https://203.0.113.77:31443], EndpointSlice default/kubernetes [203.0.113.77] [31443]"
	cp, admin := heldTenant(t, "tenant-endpoint-moved")
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		now := time.Now().UTC()
		cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: now.Add(2 * time.Hour).Format("15:04"), End: now.Add(3 * time.Hour).Format("15:04")}}
	})
	setCondition(t, cp, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonReady)
	heldPass(t, cp)
	if got := wiring(t, admin); got != at {
		t.Fatalf("before the move the tenant has %s, want %s", got, at)
	}
	hash := configHash(t, admin)
	if hash == "" {
		t.Fatalf("before the move kube-proxy's pod template carries no lodia.io/config-hash")
	}
	refresh(t, cp)
	published := map[string]any{
		"apiServer":    map[string]any{"host": endpointHost, "port": int64(apiServerPort)},
		"konnectivity": map[string]any{"host": endpointHost, "port": int64(konnectivityPort)},
		"inCluster":    map[string]any{"host": endpointHost, "port": int64(inClusterPort)},
	}
	applyStatus(t, cp, "test/components", map[string]any{"components": map[string]any{"apiServer": map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1), "endpoint": published}}})
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": "203.0.113.77", "port": int64(31443)},
		"konnectivity": map[string]any{"host": "203.0.113.77", "port": int64(31132)},
		"inCluster":    map[string]any{"host": "203.0.113.77", "port": int64(31443)},
	}})
	heldPass(t, cp)
	heldPass(t, cp)
	if got := wiring(t, admin); got != at {
		t.Fatalf("two held passes after the move left the tenant with %s, want %s", got, at)
	}
	if got := configHash(t, admin); got != hash {
		t.Fatalf("two held passes after the move left kube-proxy's lodia.io/config-hash at %s, want %s", got, hash)
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonApplied {
		t.Fatalf("AddonsApplied is %s %s after the held passes (%s), want True Applied", c.Status, c.Reason, c.Message)
	}

	lifecyclePass(t, cp)
	if cp.Status.Target.OperatorRevision != revision || cp.Status.Target.ScheduleTime != nil {
		t.Fatalf("Lifecycle left status.target at %+v outside the window, want %s at once", cp.Status.Target, revision)
	}
	if err := passWith(t, runningOperator(), cp); err != nil {
		t.Fatal(err)
	}
	if got := wiring(t, admin); got != moved {
		t.Errorf("the granted pass left the tenant with %s, want %s", got, moved)
	}
	if got := configHash(t, admin); got == hash || got == "" {
		t.Errorf("the granted pass left kube-proxy's lodia.io/config-hash at %q, and it was %s before the move", got, hash)
	}
}

func lifecyclePass(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	refresh(t, cp)
	applyStatus(t, cp, lifecycle.FieldManager, map[string]any{"conditions": []any{conditionAt(lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonIdle, cp.Generation)}})
	var others []any
	for _, conditionType := range []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionLoadBalancerReady, lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading} {
		others = append(others, conditionAt(conditionType, metav1.ConditionTrue, "Fine", cp.Generation))
	}
	applyStatus(t, cp, "test/others", map[string]any{"conditions": others})
	r := &lifecycle.Reconciler{Client: unpaused{k8s}, Reader: unpaused{k8s}, Clock: clock.RealClock{}, Revision: revision, MaxConcurrentRollouts: 1000, Settling: time.Minute}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	refresh(t, cp)
}

func TestAMoveWorkloadsRenderedBeforeAReleaseIsStillRenderedByTenantAtOnce(t *testing.T) {
	const at, moved = "cluster-info [https://203.0.113.10:443], kube-proxy [https://203.0.113.10:443], EndpointSlice default/kubernetes [203.0.113.10] [443]",
		"cluster-info [https://203.0.113.77:31443], kube-proxy [https://203.0.113.77:31443], EndpointSlice default/kubernetes [203.0.113.77] [31443]"
	cp, admin := heldTenant(t, "tenant-rendered-move")
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		now := time.Now().UTC()
		cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: now.Add(2 * time.Hour).Format("15:04"), End: now.Add(3 * time.Hour).Format("15:04")}}
	})
	setCondition(t, cp, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonReady)
	heldPass(t, cp)
	if got := wiring(t, admin); got != at {
		t.Fatalf("before the move the tenant has %s, want %s", got, at)
	}
	refresh(t, cp)
	published := map[string]any{
		"apiServer":    map[string]any{"host": "203.0.113.77", "port": int64(31443)},
		"konnectivity": map[string]any{"host": "203.0.113.77", "port": int64(31132)},
		"inCluster":    map[string]any{"host": "203.0.113.77", "port": int64(31443)},
	}
	applyStatus(t, cp, "test/components", map[string]any{"components": map[string]any{"apiServer": map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1), "endpoint": published}}})
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": published})
	heldPass(t, cp)
	heldPass(t, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonApplied {
		t.Fatalf("AddonsApplied is %s %s after the held passes (%s), want True Applied", c.Status, c.Reason, c.Message)
	}
	lifecyclePass(t, cp)
	if cp.Status.Target.OperatorRevision != revision || cp.Status.Target.ScheduleTime != nil {
		t.Fatalf("Lifecycle left status.target at %+v outside the window, with the tenant at %s, want %s at once", cp.Status.Target, wiring(t, admin), revision)
	}
	if err := passWith(t, runningOperator(), cp); err != nil {
		t.Fatal(err)
	}
	if got := wiring(t, admin); got != moved {
		t.Errorf("the granted pass left the tenant with %s, want %s", got, moved)
	}
}

func TestAReleaseWhileTenantWaitsAcrossAMoveWaitsForItsWindowUntilTheWaitEnds(t *testing.T) {
	const at, moved = "cluster-info [https://203.0.113.10:443], kube-proxy [https://203.0.113.10:443], EndpointSlice default/kubernetes [203.0.113.10] [443]",
		"cluster-info [https://203.0.113.77:31443], kube-proxy [https://203.0.113.77:31443], EndpointSlice default/kubernetes [203.0.113.77] [31443]"
	for _, c := range []struct {
		name, namespace string
		waits           func(*testing.T, *lodiav1alpha1.ControlPlane, *tenant.Reconciler)
		ends            func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{"AccessReady", "tenant-move-wait-access", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *tenant.Reconciler) {
			applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation)}})
		}, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			setCondition(t, cp, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonReady)
		}},
		{"a Secret Tenant cannot use", "tenant-move-wait-secret", func(_ *testing.T, _ *lodiav1alpha1.ControlPlane, granted *tenant.Reconciler) {
			granted.Secrets = hidingSecret{Reader: k8s, name: "dev-ca-bundle"}
		}, func(*testing.T, *lodiav1alpha1.ControlPlane) {}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, admin := heldTenant(t, c.namespace)
			update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
				now := time.Now().UTC()
				cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: now.Add(2 * time.Hour).Format("15:04"), End: now.Add(3 * time.Hour).Format("15:04")}}
			})
			setCondition(t, cp, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonReady)
			granted := runningOperator()
			granted.Revision = previous
			if err := passWith(t, granted, cp); err != nil {
				t.Fatal(err)
			}
			if got := wiring(t, admin); got != at {
				t.Fatalf("before the move the tenant has %s, want %s", got, at)
			}
			published := map[string]any{
				"apiServer":    map[string]any{"host": "203.0.113.77", "port": int64(31443)},
				"konnectivity": map[string]any{"host": "203.0.113.77", "port": int64(31132)},
				"inCluster":    map[string]any{"host": "203.0.113.77", "port": int64(31443)},
			}
			applyStatus(t, cp, "test/components", map[string]any{"components": map[string]any{"apiServer": map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1), "endpoint": published}}})
			applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": published})
			refresh(t, cp)
			c.waits(t, cp, granted)
			if err := passWith(t, granted, cp); err != nil {
				t.Fatal(err)
			}
			if a := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); a.Reason != lodiav1alpha1.ReasonWaitingForAccess {
				t.Fatalf("AddonsApplied is %s %s after the granted pass, want WaitingForAccess", a.Status, a.Reason)
			}
			if got := wiring(t, admin); got != at {
				t.Fatalf("the granted pass's wait left the tenant with %s, want %s", got, at)
			}
			lifecyclePass(t, cp)
			if cp.Status.Target.OperatorRevision != previous || cp.Status.Target.ScheduleTime == nil {
				t.Fatalf("Lifecycle left status.target at %+v while Tenant waits for %s, want %s scheduled for the window", cp.Status.Target, c.name, previous)
			}
			c.ends(t, cp)
			heldPass(t, cp)
			lifecyclePass(t, cp)
			if cp.Status.Target.OperatorRevision != revision || cp.Status.Target.ScheduleTime != nil {
				t.Fatalf("Lifecycle left status.target at %+v once the wait ended, want %s at once", cp.Status.Target, revision)
			}
			if err := passWith(t, runningOperator(), cp); err != nil {
				t.Fatal(err)
			}
			if got := wiring(t, admin); got != moved {
				t.Errorf("the granted pass left the tenant with %s, want %s", got, moved)
			}
		})
	}
}

type answeringTenant struct {
	*tenantStand
	mu        sync.Mutex
	inventory string
	foreign   string
	failing   map[string]int
}

func answeringFor(t *testing.T, cp *lodiav1alpha1.ControlPlane) *answeringTenant {
	t.Helper()
	a := &answeringTenant{failing: map[string]int{}}
	a.tenantStand = tenantServing(t, cp, a)
	return a
}

func (a *answeringTenant) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const object = `{"metadata":{"uid":"7a3c","resourceVersion":"42","managedFields":[{"manager":"%s","operation":"%s"}]}`
	body, _ := io.ReadAll(r.Body)
	a.mu.Lock()
	defer a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	inventory := strings.HasSuffix(r.URL.Path, "/lodia-inventory")
	switch code, failing := a.failing[r.Method+" "+r.URL.Path]; {
	case failing:
		w.WriteHeader(code)
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"message":"the answer of the test","code":%d}`, metav1.StatusReason(http.StatusText(code)), code)
	case inventory && r.Method == http.MethodPatch:
		var cm struct {
			Data map[string]string `json:"data"`
		}
		_ = json.Unmarshal(body, &cm)
		a.inventory = cm.Data["objects"]
		_, _ = w.Write([]byte(`{}`))
	case inventory && a.inventory == "":
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(notFound))
	case inventory:
		quoted, _ := json.Marshal(a.inventory)
		_, _ = fmt.Fprintf(w, object+`,"data":{"objects":%s}}`, tenant.FieldManager, metav1.ManagedFieldsOperationApply, quoted)
	case r.Method == http.MethodGet && r.URL.Path == a.foreign:
		_, _ = fmt.Fprintf(w, object+"}", "kubectl-create", metav1.ManagedFieldsOperationUpdate)
	case r.Method == http.MethodGet:
		_, _ = fmt.Fprintf(w, object+"}", tenant.FieldManager, metav1.ManagedFieldsOperationApply)
	default:
		_, _ = w.Write([]byte(`{}`))
	}
}

func (a *answeringTenant) fails(method, path string, code int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.failing[method+" "+path] = code
}

func (a *answeringTenant) anotherOwners(t *testing.T, path, kind string) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	var entries []map[string]string
	if err := json.Unmarshal([]byte(a.inventory), &entries); err != nil {
		t.Fatal(err)
	}
	entries = slices.DeleteFunc(entries, func(e map[string]string) bool { return e["kind"] == kind })
	listed, _ := json.Marshal(entries)
	a.inventory, a.foreign = string(listed), path
}

func (a *answeringTenant) lists(t *testing.T, e map[string]string) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	var entries []map[string]string
	if err := json.Unmarshal([]byte(a.inventory), &entries); err != nil {
		t.Fatal(err)
	}
	listed, _ := json.Marshal(append(entries, e))
	a.inventory = string(listed)
}

func reportedEndpoint(t *testing.T, cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.EndpointStatus {
	t.Helper()
	return storedStatus(t, cp).Addons.Endpoint
}

func answeredTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *answeringTenant, *tenant.Reconciler) {
	t.Helper()
	cp := controlPlane(t, namespace)
	publish(t, cp)
	reconcilePKI(t, gatewayIssuer(), cp)
	pause(t, cp)
	setCondition(t, cp, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonReady)
	a := answeringFor(t, cp)
	return cp, a, &tenant.Reconciler{Client: unpaused{k8s}, Reader: k8s, Secrets: k8s, ApplyPeriod: time.Hour, ExecImage: execImage, Clock: clock.RealClock{}, Revision: revision, Dial: a.dial}
}

const coreDNSDeployment = "/apis/apps/v1/namespaces/kube-system/deployments/coredns"

func TestTenantReportsNoEndpointBeforeItAppliesTheAddonsInFull(t *testing.T) {
	cp, a, r := answeredTenant(t, "tenant-report-first")
	_, stamp, _ := bundleOf(t, cp)
	reportRolledFor(t, cp, stamp)
	a.fails(http.MethodPatch, coreDNSDeployment, http.StatusForbidden)
	if err := passWith(t, r, cp); !apistatus.Refused(err) {
		t.Fatalf("a first pass whose CoreDNS Deployment is refused returned %v", err)
	}
	expectReported(t, cp, "after the first pass", stamp)
	if got := *storedStatus(t, cp).Addons; got.Rendered != (lodiav1alpha1.Rendered{}) || got.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
		t.Errorf("status.addons is %+v after a first pass refused past the objects that name the endpoint, want no version and no endpoint", got)
	}
}

func TestTenantReportsTheEndpointItsWritesOfTheObjectsThatNameItRendered(t *testing.T) {
	const slice = "/apis/discovery.k8s.io/v1/namespaces/default/endpointslices/kubernetes"
	left := map[string]string{"group": "", "version": "v1", "kind": "ConfigMap", "namespace": "kube-system", "name": "left"}
	moved := lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: "203.0.113.77", Port: 31443},
		Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.77", Port: 31132},
		InCluster:    lodiav1alpha1.HostPort{Host: "203.0.113.77", Port: 31443},
	}
	for _, c := range []struct {
		name, namespace string
		after           func(*testing.T, *lodiav1alpha1.ControlPlane, *answeringTenant)
		renders         bool
	}{
		{"a granted pass", "tenant-report-granted", func(*testing.T, *lodiav1alpha1.ControlPlane, *answeringTenant) {}, true},
		{"a granted pass refused past them", "tenant-report-refused-past", func(_ *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.fails(http.MethodPatch, coreDNSDeployment, http.StatusForbidden)
		}, true},
		{"a granted pass the tenant stops answering past them", "tenant-report-unanswered-past", func(_ *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.fails(http.MethodPatch, coreDNSDeployment, http.StatusServiceUnavailable)
		}, true},
		{"a granted pass whose prune gets no answer", "tenant-report-prune-unanswered", func(t *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.lists(t, left)
			a.fails(http.MethodDelete, "/api/v1/namespaces/kube-system/configmaps/left", http.StatusServiceUnavailable)
		}, true},
		{"a granted pass whose last write of the inventory is refused", "tenant-report-inventory-refused", func(t *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.lists(t, left)
			a.fails(http.MethodPatch, "/api/v1/namespaces/kube-system/configmaps/lodia-inventory", http.StatusForbidden)
		}, true},
		{"a granted pass whose last write of the inventory gets no answer", "tenant-report-inventory-unanswered", func(t *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.lists(t, left)
			a.fails(http.MethodPatch, "/api/v1/namespaces/kube-system/configmaps/lodia-inventory", http.StatusServiceUnavailable)
		}, true},
		{"a granted pass whose write of one of them is refused", "tenant-report-refused", func(_ *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.fails(http.MethodPatch, slice, http.StatusForbidden)
		}, false},
		{"a granted pass whose write of one that names inCluster alone is refused, for a move that leaves inCluster", "tenant-report-refused-incluster", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			kept := reportedEndpoint(t, cp).InCluster
			applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
				"apiServer":    map[string]any{"host": moved.APIServer.Host, "port": int64(moved.APIServer.Port)},
				"konnectivity": map[string]any{"host": moved.Konnectivity.Host, "port": int64(moved.Konnectivity.Port)},
				"inCluster":    map[string]any{"host": kept.Host, "port": int64(kept.Port)},
			}})
			a.fails(http.MethodPatch, slice, http.StatusForbidden)
		}, true},
		{"a granted pass whose write of one that names inCluster alone is refused, for a move of konnectivity alone", "tenant-report-konnectivity-alone", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			kept := reportedEndpoint(t, cp)
			applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
				"apiServer":    map[string]any{"host": kept.APIServer.Host, "port": int64(kept.APIServer.Port)},
				"konnectivity": map[string]any{"host": moved.Konnectivity.Host, "port": int64(moved.Konnectivity.Port)},
				"inCluster":    map[string]any{"host": kept.InCluster.Host, "port": int64(kept.InCluster.Port)},
			}})
			a.fails(http.MethodPatch, slice, http.StatusForbidden)
		}, true},
		{"a granted pass the tenant stops answering before one of them", "tenant-report-unanswered", func(_ *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.fails(http.MethodPatch, slice, http.StatusServiceUnavailable)
		}, false},
		{"a granted pass that finds one of them another owner's", "tenant-report-elsewhere", func(t *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.anotherOwners(t, slice, "EndpointSlice")
		}, false},
		{"a granted pass refused before any write", "tenant-report-refused-first", func(_ *testing.T, _ *lodiav1alpha1.ControlPlane, a *answeringTenant) {
			a.fails(http.MethodGet, "/api/v1/namespaces/kube-system/configmaps/lodia-inventory", http.StatusForbidden)
		}, false},
		{"a wait", "tenant-report-wait", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *answeringTenant) {
			applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation)}})
		}, false},
		{"a held pass", "tenant-report-held", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *answeringTenant) {
			setTarget(t, cp, version, previous)
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, a, r := answeredTenant(t, c.namespace)
			if err := passWith(t, r, cp); err != nil {
				t.Fatal(err)
			}
			before := reportedEndpoint(t, cp)
			if before != cp.Status.Endpoint {
				t.Fatalf("status.addons.endpoint is %+v after the first pass, want status.endpoint %+v", before, cp.Status.Endpoint)
			}
			applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
				"apiServer":    map[string]any{"host": moved.APIServer.Host, "port": int64(moved.APIServer.Port)},
				"konnectivity": map[string]any{"host": moved.Konnectivity.Host, "port": int64(moved.Konnectivity.Port)},
				"inCluster":    map[string]any{"host": moved.InCluster.Host, "port": int64(moved.InCluster.Port)},
			}})
			c.after(t, cp, a)
			err := passWith(t, r, cp)
			want := before
			if c.renders {
				want = storedStatus(t, cp).Endpoint
			}
			if got := reportedEndpoint(t, cp); got != want {
				t.Errorf("status.addons.endpoint is %+v after the pass, which returned %v; want %+v", got, err, want)
			}
		})
	}
}
