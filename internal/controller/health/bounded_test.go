// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health_test

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/health"
)

const beyond = ": Lodia does not count this tenant's nodes"

func tooManyLeases(n int) string {
	return fmt.Sprintf("more than %d Leases of kube-node-lease (health.maxNodes)", n) + beyond
}

func tooManyNodes(n int) string {
	return fmt.Sprintf("more than %d Nodes (health.maxNodes)", n) + beyond
}

func truncatedNodes(total, ready int32) lodiav1alpha1.NodesStatus {
	return lodiav1alpha1.NodesStatus{Count: lodiav1alpha1.Count{Total: new(total), Ready: new(ready)}, Truncated: new(true)}
}

func expectTooMany(t *testing.T, cp *lodiav1alpha1.ControlPlane, message string) {
	t.Helper()
	if err := expectHeld(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, message); err != nil {
		t.Error(err)
	}
}

func removeNode(t *testing.T, name string) {
	t.Helper()
	if err := tenant.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatal(err)
	}
	if err := tenant.Delete(t.Context(), &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: corev1.NamespaceNodeLease, Name: name}}); err != nil {
		t.Fatal(err)
	}
}

type askedPaths struct {
	mu    sync.Mutex
	asked map[string][]url.Values
}

func (a *askedPaths) add(req *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.asked == nil {
		a.asked = map[string][]url.Values{}
	}
	a.asked[req.URL.Path] = append(a.asked[req.URL.Path], req.URL.Query())
}

func (a *askedPaths) take(path string) []url.Values {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.asked[path]
	delete(a.asked, path)
	return out
}

func expectPages(t *testing.T, name string, asked []url.Values, limit string, continues int) {
	t.Helper()
	if len(asked) != continues+1 {
		t.Errorf("%s was asked for %d times, want %d", name, len(asked), continues+1)
		return
	}
	for i, q := range asked {
		if q.Get("limit") != limit || q.Has("continue") != (i > 0) || q.Has("resourceVersion") || q.Has("resourceVersionMatch") {
			t.Errorf("%s page %d asked %v, want limit %s, a continue token on every page but the first and no resourceVersion", name, i+1, q, limit)
		}
	}
}

func TestBothListsPageAndTheTenantsBeyondTheBoundsAreNotCounted(t *testing.T) {
	cp := tenantControlPlane(t)
	var asked askedPaths
	writeKubeconfig(t, cp, throughProxy(t, func(_ http.ResponseWriter, req *http.Request) bool {
		asked.add(req)
		return false
	}))
	start := time.Now().Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	for i := range 120 {
		joined(t, fmt.Sprintf("n%03d", i), corev1.ConditionTrue, start)
	}
	for i := range 381 {
		renewNodeLease(t, fmt.Sprintf("x%03d", i), time.Now())
	}
	pass := func(r *health.NodesReconciler, seconds int) {
		t.Helper()
		now.SetTime(start.Add(time.Duration(seconds) * time.Second))
		sample(t, r, cp)
	}

	t.Run("more Nodes and Leases than a page are counted whole", func(t *testing.T) {
		r := nodesReconciler(now)
		pass(r, 0)
		expectNotHeld(t, cp, silent(0, 120))
		expectNodes(t, cp, nodesOf(120, 120, "v1.38.0"))
		expectPages(t, "the Leases", asked.take(leaseListPath), "500", 1)
		expectPages(t, "the Nodes", asked.take(nodeListPath), "100", 1)
	})

	t.Run("more than maxNodes stops both lists at their first page", func(t *testing.T) {
		kubernetes := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": lodiav1alpha1.GroupVersion.String(),
			"kind":       "ControlPlane",
			"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
			"status":     map[string]any{"kubernetes": map[string]any{"version": "v1.39.1"}},
		}}
		if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(kubernetes), client.FieldOwner("test/lifecycle"), client.ForceOwnership); err != nil {
			t.Fatal(err)
		}
		r := nodesReconciler(now)
		r.MaxNodes = 10
		pass(r, 5)
		expectTooMany(t, cp, tooManyLeases(10))
		expectNodes(t, cp, truncatedNodes(10, 10))
		expectPages(t, "the Leases", asked.take(leaseListPath), "500", 0)
		expectPages(t, "the Nodes", asked.take(nodeListPath), "100", 0)
		if _, _, ok := r.Counts(client.ObjectKeyFromObject(cp), cp.UID); ok {
			t.Error("a tenant beyond the bound has a count of silent nodes")
		}
	})
}

func TestRow5AHeldTenantThatGrowsBeyondTheBoundIsReleasedAtOnce(t *testing.T) {
	h := holding(t, "a", "b", "c")
	h.r.MaxNodes = 3
	joined(t, "d", corev1.ConditionTrue, h.start)
	h.at(25)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	h.expectNoHealth()
	if holder := h.holder(); holder != "" {
		t.Fatalf("a tenant beyond the bound left the Lease with holder %q", holder)
	}
	lease := h.lease()
	if ptr.Deref(lease.Spec.LeaseDurationSeconds, 0) != 1 || !lease.Spec.AcquireTime.Time.Equal(h.start.Add(25*time.Second)) {
		t.Errorf("the release left %+v, want a duration of 1 s and acquireTime now", lease.Spec)
	}
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	if holder := h.holder(); holder != "" {
		t.Fatalf("the next pass took the Lease again: holder %q", holder)
	}
}

func TestRow6ATenantBeyondTheBoundIsNotHeldWhateverIsSilent(t *testing.T) {
	h := sampling(t, "a", "b", "c", "d")
	h.r.MaxNodes = 3
	for _, at := range []int{0, 20, 40} {
		h.at(at)
		h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
		if lease := h.lease(); lease != nil {
			t.Fatalf("a tenant beyond the bound got the Lease %+v at %d s", lease.Spec, at)
		}
	}
}

func TestRow5AHoldIsReleasedByAStopKnownFromAnEarlierPassWhileAccessReadyIsNotTrue(t *testing.T) {
	h := holding(t, "a", "b", "c")
	h.r.MaxNodes = 3
	joined(t, "d", corev1.ConditionTrue, h.start)
	h.fail(managerLease, http.MethodPatch, http.StatusInternalServerError, metav1.StatusReasonInternalError)
	h.at(25)
	if holder := h.holder(); holder != contract.HoldHolderIdentity {
		t.Fatalf("a failed release left holder %q", holder)
	}
	h.inject(nil)
	setAccessAt(t, h.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, get(t, h.cp).Generation)
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	h.expectNoHealth()
	if holder := h.holder(); holder != "" {
		t.Fatalf("a tenant beyond the bound left holder %q while AccessReady was not True", holder)
	}
}

func TestRow5AHoldIsReleasedByAStopOfTheNodesWhileTheLeaseListFails(t *testing.T) {
	h := holding(t, "a", "b", "c")
	h.r.MaxNodes = 3
	addNode(t, "d", corev1.ConditionTrue, h.start, "v1.38.0")
	h.fail(leaseListPath, http.MethodGet, http.StatusInternalServerError, metav1.StatusReasonInternalError)
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyNodes(3))
	h.expectNoHealth()
	expectNodes(t, h.cp, truncatedNodes(3, 3))
	if holder := h.holder(); holder != "" {
		t.Fatalf("a tenant beyond the bound left holder %q while its Lease list failed", holder)
	}
}

func TestRow6ATenantBeyondTheBoundWithAFailingLeaseListOrNoAccessIsTooManyNodes(t *testing.T) {
	for name, setup := range map[string]func(*holdRun){
		"a failing Lease list": func(h *holdRun) {
			h.fail(leaseListPath, http.MethodGet, http.StatusInternalServerError, metav1.StatusReasonInternalError)
		},
		"AccessReady not True": func(h *holdRun) {
			setAccessAt(h.t, h.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, get(h.t, h.cp).Generation)
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := sampling(t, "a", "b", "c")
			h.r.MaxNodes = 3
			h.at(0)
			addNode(t, "d", corev1.ConditionTrue, h.start, "v1.38.0")
			h.at(30)
			h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyNodes(3))
			setup(h)
			h.at(35)
			h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyNodes(3))
			if lease := h.lease(); lease != nil {
				t.Fatalf("a tenant beyond the bound got the Lease %+v", lease.Spec)
			}
		})
	}
}

func TestRows3And4DisabledComeBeforeATenantBeyondTheBound(t *testing.T) {
	h := holding(t, "a", "b", "c")
	h.r.MaxNodes = 3
	joined(t, "d", corev1.ConditionTrue, h.start)
	updateSpec(t, h.cp, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.Health = &lodiav1alpha1.Health{HoldControllerManager: new(false)}
	})
	h.at(25)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonDisabled, disabled)
	if holder := h.holder(); holder != "" {
		t.Fatalf("a disabled hold of a tenant beyond the bound left holder %q", holder)
	}
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonDisabled, disabled)
}

func TestRows1And2ComeBeforeATenantBeyondTheBound(t *testing.T) {
	for _, c := range []struct {
		name            string
		noAccess        bool
		reason, message string
	}{
		{"row 1, AccessReady not True", true, lodiav1alpha1.ReasonWaitingForAccess, notTrue},
		{"row 2, AccessReady True", false, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3)},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := sampling(t, "a", "b", "c")
			h.r.MaxNodes = 3
			h.at(0)
			joined(t, "d", corev1.ConditionTrue, h.start)
			h.at(5)
			h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
			if c.noAccess {
				setAccessAt(t, h.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, get(t, h.cp).Generation)
			}
			h.fail(managerLease, http.MethodGet, http.StatusInternalServerError, metav1.StatusReasonInternalError)
			before := h.lease()
			h.at(10)
			h.expectCondition(metav1.ConditionFalse, c.reason, c.message)
			h.expectNoHealth()
			h.expectUntouched(before)
		})
	}
}

func TestBackUnderTheBoundsTheClockOfTheLeasesStartsAfresh(t *testing.T) {
	h := sampling(t, "a", "b", "c")
	h.r.MaxNodes = 3
	h.at(0)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld, silent(0, 3))
	joined(t, "d", corev1.ConditionTrue, h.start)
	h.at(5)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	removeNode(t, "d")
	for _, at := range []int{10, 25, 29} {
		h.at(at)
		h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld, silent(0, 3))
		if lease := h.lease(); lease != nil {
			t.Fatalf("the Lease was taken at %d s", at)
		}
	}
	h.at(30)
	h.expectCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonNodesSilent, taken(3, 3, "60"))
}

func TestAStopOfTheLeaseListLeavesStatusNodesAsTheLastListOfNodesHasIt(t *testing.T) {
	h := sampling(t, "a", "b", "c")
	h.r.MaxNodes = 3
	renewNodeLease(t, "x", time.Now())
	for _, at := range []int{0, 5} {
		h.at(at)
		h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
		expectNodes(t, h.cp, nodesOf(3, 3, "v1.38.0"))
	}
	addNode(t, "d", corev1.ConditionTrue, h.start, "v1.37.0")
	h.at(30)
	expectNodes(t, h.cp, truncatedNodes(3, 3))
	if err := tenant.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "d"}}); err != nil {
		t.Fatal(err)
	}
	h.at(60)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	expectNodes(t, h.cp, nodesOf(3, 3, "v1.38.0"))
}

func TestAStopOfTheNodesStandsWhileTheNextListOfNodesFails(t *testing.T) {
	h := sampling(t, "a", "b", "c")
	h.r.MaxNodes = 3
	addNode(t, "d", corev1.ConditionTrue, h.start, "v1.37.0")
	h.at(0)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyNodes(3))
	expectNodes(t, h.cp, truncatedNodes(3, 3))
	h.fail(nodeListPath, http.MethodGet, http.StatusInternalServerError, metav1.StatusReasonInternalError)
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyNodes(3))
	expectNodes(t, h.cp, truncatedNodes(3, 3))
	if lease := h.lease(); lease != nil {
		t.Fatalf("a tenant beyond the bound got the Lease %+v", lease.Spec)
	}
}

func TestAStopOfTheLeaseListStandsWhileTheNextLeaseListFails(t *testing.T) {
	h := sampling(t, "a", "b", "c")
	h.r.MaxNodes = 3
	renewNodeLease(t, "x", time.Now())
	h.at(0)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	h.fail(leaseListPath, http.MethodGet, http.StatusInternalServerError, metav1.StatusReasonInternalError)
	h.at(5)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	expectNodes(t, h.cp, nodesOf(3, 3, "v1.38.0"))
	if lease := h.lease(); lease != nil {
		t.Fatalf("a tenant beyond the bound got the Lease %+v", lease.Spec)
	}
}

func TestBackUnderTheBoundOfTheNodesTheClockOfTheLeasesStartsAfresh(t *testing.T) {
	h := sampling(t, "a", "b", "c")
	h.r.MaxNodes = 3
	h.at(0)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld, silent(0, 3))
	addNode(t, "d", corev1.ConditionTrue, h.start, "v1.38.0")
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyNodes(3))
	if err := tenant.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "d"}}); err != nil {
		t.Fatal(err)
	}
	h.at(60)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld, silent(0, 3))
	if lease := h.lease(); lease != nil {
		t.Fatalf("the Lease was taken on the first pass back under the bound: %+v", lease.Spec)
	}
	h.at(80)
	h.expectCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonNodesSilent, taken(3, 3, "60"))
}

func TestAReleaseThatFailsIsTriedAgainByTheNextPass(t *testing.T) {
	h := holding(t, "a", "b", "c")
	h.r.MaxNodes = 3
	joined(t, "d", corev1.ConditionTrue, h.start)
	h.fail(managerLease, http.MethodPatch, http.StatusInternalServerError, metav1.StatusReasonInternalError)
	h.at(25)
	h.expectSilent(taken(3, 3, "60"))
	if holder := h.holder(); holder != contract.HoldHolderIdentity {
		t.Fatalf("a failed release left holder %q", holder)
	}
	h.inject(nil)
	h.at(30)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	if holder := h.holder(); holder != "" {
		t.Fatalf("the next pass left holder %q", holder)
	}
}

func TestARestartedOperatorReleasesAHoldOfATenantBeyondTheBound(t *testing.T) {
	h := holding(t, "a", "b", "c")
	joined(t, "d", corev1.ConditionTrue, h.start)
	h.r = nodesReconciler(h.now)
	h.r.MaxNodes = 3
	h.at(25)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	if holder := h.holder(); holder != "" {
		t.Fatalf("a restarted operator left holder %q", holder)
	}
}

func TestATenantBeyondTheBoundLeavesNothingToTheControlPlaneRecreatedUnderItsName(t *testing.T) {
	cp := tenantControlPlane(t)
	start := time.Now().Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := nodesReconciler(now)
	r.MaxNodes = 3
	for _, name := range []string{"a", "b", "c", "d"} {
		joined(t, name, corev1.ConditionTrue, start)
	}
	sample(t, r, cp)
	expectTooMany(t, cp, tooManyLeases(3))
	expectNodes(t, cp, truncatedNodes(3, 3))

	if err := k8s.Delete(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	removeNode(t, "d")
	successor := controlPlaneIn(t, cp.Namespace, lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}})
	setAccess(t, successor)
	now.SetTime(start.Add(25 * time.Second))
	sample(t, r, successor)
	expectNodes(t, successor, nodesOf(3, 3, "v1.38.0"))
	expectNotHeld(t, successor, silent(0, 3))
}

func TestRow5ReleasesAHoldOfATenantBeyondTheBoundBeforeAnyListOfNodes(t *testing.T) {
	h := holding(t, "a", "b", "c")
	joined(t, "d", corev1.ConditionTrue, h.start)
	h.fail(nodeListPath, http.MethodGet, http.StatusInternalServerError, metav1.StatusReasonInternalError)
	h.r = nodesReconciler(h.now)
	h.r.MaxNodes = 3
	h.at(25)
	h.expectCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes, tooManyLeases(3))
	expectNodes(t, h.cp, nodesOf(3, 3, "v1.38.0"))
	if holder := h.holder(); holder != "" {
		t.Fatalf("a restarted operator with no list of Nodes left holder %q", holder)
	}
}

func writeJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, body)
}

func itemsOf(n int, item func(i int) string) string {
	items := make([]string, n)
	for i := range items {
		items[i] = item(i)
	}
	return `{"metadata":{},"items":[` + strings.Join(items, ",") + `]}`
}

func TestAListOfAHeldRestoreBeyondItsBoundsIsAKindThatCouldNotBeListed(t *testing.T) {
	const (
		services      = "0 LoadBalancer Services"
		webhooks      = "0 webhooks that call a URL or fail closed"
		rest          = "; 0 PersistentVolumes with reclaimPolicy Delete; 0 pending PersistentVolumeClaims; "
		afterWebhooks = "; 0 APIServices served by a Service; 0 CronJobs not suspended"
	)
	configuration := func(webhooks int) string {
		return itemsOf(1, func(int) string {
			hooks := make([]string, webhooks)
			for i := range hooks {
				hooks[i] = `{"name":"w` + strconv.Itoa(i) + `","clientConfig":{"url":"https://hooks.example.com"},"failurePolicy":"Ignore"}`
			}
			return `{"metadata":{"name":"guard"},"webhooks":[` + strings.Join(hooks, ",") + `]}`
		})
	}
	loadBalancers := func(n int) string {
		return itemsOf(n, func(i int) string {
			return `{"metadata":{"namespace":"ns","name":"s` + strconv.Itoa(i) + `"},"spec":{"type":"LoadBalancer"}}`
		})
	}
	const validating, mutating = "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations", "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations"
	for _, c := range []struct {
		name   string
		answer map[string]string
		want   string
	}{
		{"500 Services", map[string]string{"/api/v1/services": loadBalancers(500)}, "500 LoadBalancer Services (ns/s0, ns/s1, ns/s10…)" + rest + webhooks + afterWebhooks},
		{"501 Services", map[string]string{"/api/v1/services": loadBalancers(501)}, "Services could not be listed" + rest + webhooks + afterWebhooks},
		{"256 webhooks", map[string]string{validating: configuration(256)}, services + rest + "256 webhooks that call a URL or fail closed (guard/w0, guard/w1, guard/w10…)" + afterWebhooks},
		{"257 webhooks", map[string]string{validating: configuration(257)}, services + rest + "ValidatingWebhookConfigurations could not be listed" + afterWebhooks},
		{"257 webhooks of both kinds", map[string]string{validating: configuration(257), mutating: configuration(257)}, services + rest + "ValidatingWebhookConfigurations and MutatingWebhookConfigurations could not be listed" + afterWebhooks},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := restoredControlPlane(t, lodiav1alpha1.RestorePending)
			pause(t, cp)
			setAccess(t, cp)
			writeKubeconfig(t, cp, throughProxy(t, func(w http.ResponseWriter, req *http.Request) bool {
				body, ok := c.answer[req.URL.Path]
				if ok {
					writeJSON(w, body)
				}
				return ok
			}))
			reconcile(t, &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, Period: time.Hour, Timeout: 2 * time.Second, Clock: clock.RealClock{}}, cp)
			if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAwaitingRelease, actsOn+c.want); err != nil {
				t.Error(err)
			}
		})
	}
}

const partialLeaseList = `{"metadata":{},"items":[{"metadata":{"name":"a","resourceVersion":"1","annotations":{"pad":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx`

func sendPartially(w http.ResponseWriter, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(partialLeaseList)+1000))
	w.WriteHeader(code)
	_, _ = io.WriteString(w, partialLeaseList)
	w.(http.Flusher).Flush()
}

func endConnection(t *testing.T, w http.ResponseWriter, reset bool) {
	t.Helper()
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	if reset {
		_ = conn.(*net.TCPConn).SetLinger(0)
	}
	_ = conn.Close()
}

func TestRow9ALeaseListCutShortIsAFailedReadAndNeverAStop(t *testing.T) {
	for _, c := range []struct {
		name string
		cut  func(*testing.T, http.ResponseWriter, *http.Request)
	}{
		{"a body shorter than its length", func(t *testing.T, w http.ResponseWriter, _ *http.Request) {
			sendPartially(w, http.StatusOK)
			endConnection(t, w, false)
		}},
		{"a connection reset", func(t *testing.T, w http.ResponseWriter, _ *http.Request) {
			sendPartially(w, http.StatusOK)
			endConnection(t, w, true)
		}},
		{"a body cut by the deadline", func(_ *testing.T, w http.ResponseWriter, req *http.Request) {
			sendPartially(w, http.StatusOK)
			<-req.Context().Done()
		}},
		{"a 500 cut by the deadline", func(_ *testing.T, w http.ResponseWriter, req *http.Request) {
			sendPartially(w, http.StatusInternalServerError)
			<-req.Context().Done()
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := holding(t, "a", "b", "c")
			h.r.Timeout = 300 * time.Millisecond
			h.inject(func(w http.ResponseWriter, req *http.Request) bool {
				if req.URL.Path != leaseListPath || req.Method != http.MethodGet {
					return false
				}
				c.cut(t, w, req)
				return true
			})
			h.at(25)
			h.expectSilent(failedLeaseMsg + keepsHolding)
			h.renewedAt(25)
			if holder := h.holder(); holder != contract.HoldHolderIdentity {
				t.Fatalf("a Lease list that failed to the end of its body left holder %q", holder)
			}
		})
	}
}

func TestANodeWithACustomConditionOfAnyTypeLengthIsCountedAndItsReadyRead(t *testing.T) {
	for _, length := range []int{65, 316} {
		t.Run(strconv.Itoa(length)+" bytes", func(t *testing.T) {
			cp := tenantControlPlane(t)
			start := time.Now().Truncate(time.Second)
			r := nodesReconciler(clocktesting.NewFakePassiveClock(start))
			joined(t, "a", corev1.ConditionTrue, start)
			joined(t, "b", corev1.ConditionTrue, start)
			node := &corev1.Node{}
			if err := tenant.Get(t.Context(), client.ObjectKey{Name: "b"}, node); err != nil {
				t.Fatal(err)
			}
			node.Status.Conditions = append([]corev1.NodeCondition{{
				Type: corev1.NodeConditionType("example.com/" + strings.Repeat("k", length-len("example.com/"))), Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(start),
			}}, node.Status.Conditions...)
			if err := tenant.Status().Update(t.Context(), node); err != nil {
				t.Fatalf("the API server refused a condition type of %d bytes: %v", length, err)
			}
			sample(t, r, cp)
			expectNotHeld(t, cp, silent(0, 2))
			expectNodes(t, cp, nodesOf(2, 2, "v1.38.0"))
		})
	}
}

func TestAStopInsideAPageCountsTheItemsOfThatPageReadBeforeIt(t *testing.T) {
	cp := tenantControlPlane(t)
	start := time.Now().Truncate(time.Second)
	r := nodesReconciler(clocktesting.NewFakePassiveClock(start))
	joined(t, "a", corev1.ConditionTrue, start)
	addNode(t, "b", corev1.ConditionTrue, start, strings.Repeat("v", 385))
	joined(t, "c", corev1.ConditionTrue, start)
	sample(t, r, cp)
	expectTooMany(t, cp, "status.nodeInfo.kubeletVersion in the Nodes is longer than 384 bytes"+beyond)
	expectNodes(t, cp, truncatedNodes(1, 1))
}
