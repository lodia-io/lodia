// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/tenantclient"
)

func TestTheReadBackOfRefusedObjectsDecidesOnlyOnAnAnswer(t *testing.T) {
	t.Parallel()
	previous := metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonApplied, Message: "39 objects are applied and the inventory is pruned", ObservedGeneration: 1}
	failures := []*failure{
		{entry: configMap, reason: lodiav1alpha1.ReasonRefused, verdict: "is refused by the tenant's API server: kept out"},
		{entry: dns, reason: lodiav1alpha1.ReasonRefused, verdict: "is refused by the tenant's API server: over quota"},
	}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Generation: 2}}
	refused := refusal(cp, previous.Type, failures, nil, nil)
	if want := "ConfigMap kube-system/coredns is refused by the tenant's API server: kept out; Deployment kube-system/coredns is refused by the tenant's API server: over quota"; refused.Message != want {
		t.Errorf("the refusal says %q, want %q", refused.Message, want)
	}
	held := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata":{"uid":"7a3c","resourceVersion":"42"}}`))
	}
	standing := refused
	standing.Status, standing.ObservedGeneration = metav1.ConditionTrue, previous.ObservedGeneration
	for _, c := range []struct {
		name                  string
		configMap, deployment http.HandlerFunc
		want                  metav1.Condition
	}{
		{"both held", held, held, standing},
		{"the second missing", held, answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound), refused},
		{"the second's read refused", held, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden), refused},
		{"the second's read unanswered", held, unanswered, previous},
		{"the first's read unanswered", unanswered, held, previous},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/configmaps/") {
					c.configMap(w, r)
					return
				}
				c.deployment(w, r)
			}))
			found, _ := refusing(t.Context(), api, previous, refused, failures)
			if got := ptr.Deref(found, previous); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AddonsApplied is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestTheRefusalNamesThreeObjectsAndCountsTheRest(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("n", 253)
	verdict := tenantclient.Refused(&apierrors.StatusError{ErrStatus: metav1.Status{Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: strings.Repeat("a long answer ", 5000)}})
	failures := make([]*failure, 0, maxEntries)
	for i := range maxEntries {
		failures = append(failures, &failure{entry: entry{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRoleBinding", Name: fmt.Sprintf("%s-%03d", long[:249], i)}, reason: lodiav1alpha1.ReasonRefused, verdict: verdict})
	}
	got := refusal(&lodiav1alpha1.ControlPlane{}, lodiav1alpha1.ConditionAddonsApplied, failures, nil, nil).Message
	if !strings.HasPrefix(got, failures[0].entry.String()+" "+verdict+"; ") || !strings.HasSuffix(got, "; "+failures[2].entry.String()+" "+verdict+"; 253 more objects are refused") {
		t.Errorf("the refusal of %d objects says %q", len(failures), got)
	}
	if len(got) > 32768 {
		t.Errorf("the refusal of %d objects is %d bytes, past a condition's message bound of 32768", len(failures), len(got))
	}
}

func TestTheRefusalNamesTheObjectsOfAnotherOwnerBesideTheRefusedOnes(t *testing.T) {
	t.Parallel()
	const refusedOne = "ConfigMap kube-system/coredns is refused by the tenant's API server: kept out"
	other := func(name string) foreignObject {
		return foreignObject{entry: entry{Version: "v1", Kind: "ServiceAccount", Namespace: "kube-system", Name: name}, managers: managers{names: []string{"kubectl-create"}}}
	}
	refused := []*failure{{entry: configMap, reason: lodiav1alpha1.ReasonRefused, verdict: "is refused by the tenant's API server: kept out"}}
	many := make([]foreignObject, 0, 12)
	firstTen := make([]string, 0, 10)
	for i := range 12 {
		many = append(many, other(fmt.Sprintf("o-%02d", i)))
		if i < 10 {
			firstTen = append(firstTen, fmt.Sprintf("ServiceAccount kube-system/o-%02d exists and is not Lodia's: its field managers are kubectl-create", i))
		}
	}
	for _, c := range []struct {
		name     string
		failures []*failure
		others   []foreignObject
		reason   string
		want     string
	}{
		{"one of another owner", nil, []foreignObject{other("coredns")}, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			"ServiceAccount kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; delete it or disable the addon"},
		{"a refused one and two of another owner", refused, []foreignObject{other("coredns"), other("kube-proxy")}, lodiav1alpha1.ReasonRefused,
			refusedOne + "; ServiceAccount kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; ServiceAccount kube-system/kube-proxy exists and is not Lodia's: its field managers are kubectl-create; delete them or disable their addons"},
		{"one that no addon takes along", nil, []foreignObject{other("konnectivity-agent")}, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			"ServiceAccount kube-system/konnectivity-agent exists and is not Lodia's: its field managers are kubectl-create; delete it"},
		{"one beside an addon's", nil, []foreignObject{other("apiserver-proxy"), other("coredns")}, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			"ServiceAccount kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; delete it or disable the addon; ServiceAccount kube-system/apiserver-proxy exists and is not Lodia's: its field managers are kubectl-create; delete it"},
		{"twelve of another owner", nil, many, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			strings.Join(firstTen, "; ") + "; delete them; 2 more objects are another owner's"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := refusal(&lodiav1alpha1.ControlPlane{}, lodiav1alpha1.ConditionAddonsApplied, c.failures, c.others, nil)
			if got.Status != metav1.ConditionFalse || got.Reason != c.reason || got.Message != c.want {
				t.Errorf("the refusal is %s %s %q, want False %s %q", got.Status, got.Reason, got.Message, c.reason, c.want)
			}
		})
	}
}

func TestTheObjectsThatGoWithADisabledAddonAreKnownByName(t *testing.T) {
	t.Parallel()
	cp := gatewayControlPlane("240.0.0.1")
	enabled := entriesOf(rendered(t, cp))
	cp.Spec.Addons = &lodiav1alpha1.Addons{KubeProxy: &lodiav1alpha1.KubeProxy{Enabled: new(false)}, CoreDNS: &lodiav1alpha1.CoreDNS{Enabled: new(false)}}
	disabled := entriesOf(rendered(t, cp))
	for _, e := range enabled {
		if got, want := slices.Contains(goingWithAddons, e.Name), !contains(disabled, e); got != want {
			t.Errorf("%s goes with a disabled addon: %t, want %t", e, got, want)
		}
	}
}

func TestTheRefusalNamesWhatTheDryRunOfTheGrantFound(t *testing.T) {
	t.Parallel()
	const (
		refusedOne = "ConfigMap kube-system/coredns is refused by the tenant's API server: kept out"
		otherOne   = "ServiceAccount kube-system/coredns exists and is not Lodia's: it has no field manager; delete it or disable the addon"
		wouldBe    = `a dry run shows that the tenant would refuse the next write of Deployment kube-system/coredns: admission webhook "deny.example.com" denied the request: kept out`
	)
	met := []*failure{{entry: configMap, reason: lodiav1alpha1.ReasonRefused, verdict: "is refused by the tenant's API server: kept out"}}
	other := []foreignObject{{entry: entry{Version: "v1", Kind: "ServiceAccount", Namespace: "kube-system", Name: "coredns"}}}
	refused := failed(dns, &apierrors.StatusError{ErrStatus: metav1.Status{Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: `admission webhook "deny.example.com" denied the request: kept out`}})
	many := make([]*failure, 0, 12)
	for range 12 {
		many = append(many, refused)
	}
	for _, c := range []struct {
		name     string
		failures []*failure
		others   []foreignObject
		tried    []*failure
		reason   string
		want     string
	}{
		{"a write refused", nil, nil, []*failure{refused}, lodiav1alpha1.ReasonRefused, wouldBe},
		{"a write refused beside another owner's object", nil, other, []*failure{refused}, lodiav1alpha1.ReasonObjectsControlledElsewhere, otherOne + "; " + wouldBe},
		{"a write refused beside a refused creation", met, nil, []*failure{refused}, lodiav1alpha1.ReasonRefused, refusedOne + "; " + wouldBe},
		{"twelve writes refused", nil, nil, many, lodiav1alpha1.ReasonRefused, strings.Repeat(wouldBe+"; ", 3) + "9 more writes would be refused"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := refusal(&lodiav1alpha1.ControlPlane{}, lodiav1alpha1.ConditionAddonsApplied, c.failures, c.others, c.tried)
			if got.Status != metav1.ConditionFalse || got.Reason != c.reason || got.Message != c.want {
				t.Errorf("the refusal is %s %s %q, want False %s %q", got.Status, got.Reason, got.Message, c.reason, c.want)
			}
		})
	}
}
