// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	kubeSystemConfigMaps = "/api/v1/namespaces/kube-system/configmaps/"
	kubeSystemWorkloads  = "/apis/apps/v1/namespaces/kube-system/"
	clusterRoleBindings  = "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/"
)

func refuseOperator(t *testing.T, admin *tenantClient) {
	t.Helper()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-operator"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update, admissionregistrationv1.Delete},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{"*"}, APIVersions: []string{"*"}, Resources: []string{"*"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "request.userInfo.username != 'lodia:operator' && (!has(request.name) || request.name != 'probe')"}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := admin.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		if err := admin.Create(t.Context(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "probe"}}, client.DryRunAll); err == nil {
			return errors.New("the policy refuses nothing yet")
		}
		return nil
	})
}

func tenantIn(t *testing.T, namespace string, mode endpointMode) (*lodiav1alpha1.ControlPlane, *tenantClient, *tenant.Reconciler) {
	t.Helper()
	cp := controlPlane(t, namespace, mode.set)
	mode.publish(t, cp)
	writeCertificates(t, gatewayIssuer(), cp)
	admin := startTenant(t, cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	r := restarted(t, admin)
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	return cp, admin, r
}

func TestATenantThatHasEverythingIsSentNoWriteInAnyMode(t *testing.T) {
	for _, c := range []struct {
		namespace string
		mode      endpointMode
	}{
		{"tenant-rests-direct", direct},
		{"tenant-rests-proxied", proxied},
		{"tenant-rests-tunnel", tunnelWithAgentDeployment},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			cp, admin, r := tenantIn(t, c.namespace, c.mode)
			refuseOperator(t, admin)
			for name, r := range map[string]*tenant.Reconciler{"the operator that wrote it": r, "a new one": restarted(t, admin)} {
				if err := passWith(t, r, cp); err != nil {
					t.Errorf("over a tenant that has everything a pass of %s sent a write: %v; the render states something that the API server keeps in another form or drops, or leaves out what the API server adds to a value that it takes whole", name, err)
				}
			}
			setTarget(t, cp, version, previous)
			setAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, cp.Generation)
			if err := passWith(t, restarted(t, admin), cp); err != nil {
				t.Errorf("over a tenant that has everything a held pass tried a write of the grant: %v", err)
			}
			editByHand(t, admin, []string{"ClusterRoleBinding lodia:operator"})
			if err := passWith(t, r, cp); err == nil {
				t.Error("a pass met no refusal of a binding that differs, so the policy proves nothing")
			}
		})
	}
}

func answers(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(body))
}

func refuses(w http.ResponseWriter) {
	answers(w, http.StatusUnprocessableEntity, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Invalid","code":422}`)
}

func answersAll(http.ResponseWriter, *http.Request) bool { return false }

func (s *slowTenant) keepsWithHash(workload string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Contains(s.kept[workload], []byte("lodia.io/config-hash"))
}

func TestAWorkloadTakesTheHashOfItsFileOnlyOnceTheTenantHasTheFile(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace        string
		mode             endpointMode
		file, workload   string
		foreign, missing bool
	}{
		{"tenant-file-kube-proxy", direct, kubeSystemConfigMaps + "kube-proxy", kubeSystemWorkloads + "daemonsets/kube-proxy", false, false},
		{"tenant-file-agents", tunnel, kubeSystemConfigMaps + "konnectivity-agent-kubeconfig", kubeSystemWorkloads + "daemonsets/konnectivity-agent", false, false},
		{"tenant-file-agent-deployment", tunnelWithAgentDeployment, kubeSystemConfigMaps + "konnectivity-agent-kubeconfig", kubeSystemWorkloads + "deployments/konnectivity-agent", false, false},
		{"tenant-file-foreign", direct, kubeSystemConfigMaps + "kube-proxy", kubeSystemWorkloads + "daemonsets/kube-proxy", true, false},
		{"tenant-file-missing-workload", direct, kubeSystemConfigMaps + "kube-proxy", kubeSystemWorkloads + "daemonsets/kube-proxy", false, true},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, c.mode, false, 0)
			s.meets(func(w http.ResponseWriter, r *http.Request) bool {
				switch {
				case c.missing && r.Method == http.MethodGet && r.URL.Path == c.workload:
					answers(w, http.StatusNotFound, notFound)
				case c.foreign && r.Method == http.MethodGet && r.URL.Path == c.file:
					answers(w, http.StatusOK, `{"metadata":{"managedFields":[{"manager":"helm","operation":"Update"}]}}`)
				case !c.foreign && r.Method == http.MethodPatch && r.URL.Path == c.file:
					refuses(w)
				default:
					return false
				}
				return true
			})
			_, sent, err := slowPass(t, r, cp, s)
			if applies := appliesOf(sent); (err == nil) != c.foreign || slices.Contains(applies, "PATCH "+c.workload) != c.missing || s.keepsWithHash(c.workload) {
				t.Errorf("without %s the pass returned %v and sent %v, want an apply of %s, without the hash, only where it is missing: %t", c.file, err, applies, c.workload, c.missing)
			}
			s.meets(answersAll)
			_, sent, err = slowPass(t, r, cp, s)
			if applies := appliesOf(sent); err != nil || !slices.Equal(applies, []string{"PATCH " + c.file, "PATCH " + c.workload}) || !s.keepsWithHash(c.workload) {
				t.Errorf("once the tenant takes it the pass returned %v and sent %v, want %s, and %s with the hash", err, applies, c.file, c.workload)
			}
		})
	}
}

func TestAHeldPassMakesAWorkloadWithoutTheHashThatTheGrantBrings(t *testing.T) {
	t.Parallel()
	const kubeProxy = kubeSystemWorkloads + "daemonsets/kube-proxy"
	r, cp, s := slowSetUp(t, "tenant-file-held", direct, false, 0)
	s.holdsOnlyWhatItIsSent()
	if _, _, err := slowPass(t, r, cp, s); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	delete(s.kept, kubeProxy)
	s.mu.Unlock()
	for _, granted := range []string{previous, revision} {
		setTarget(t, cp, version, granted)
		_, sent, err := slowPass(t, r, cp, s)
		if applies := appliesOf(sent); err != nil || !slices.Equal(applies, []string{"PATCH " + kubeProxy}) || s.keepsWithHash(kubeProxy) != (granted == revision) {
			t.Errorf("while %s is granted the pass of %s returned %v and sent %v, want kube-proxy alone, and with the hash only once that is granted", granted, revision, err, applies)
		}
	}
}

func (s *slowTenant) cuts(refused, held string) {
	s.meets(func(w http.ResponseWriter, r *http.Request) bool {
		switch {
		case r.Method != http.MethodPatch:
			return false
		case r.URL.Path == refused:
			refuses(w)
		case r.URL.Path == held:
			<-r.Context().Done()
		default:
			return false
		}
		return true
	})
}

func TestAPassThatIsCutNamesTheRefusalItMetAndTheNextSendsWhatDidNotLand(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace, conditionType, refused, held, message string
		last                                             []string
	}{
		{"tenant-cut-binding", lodiav1alpha1.ConditionAccessReady, clusterRoleBindings + "lodia:operator", clusterRoleBindings + "lodia:cluster-admins",
			allBound + "; ClusterRoleBinding lodia:operator is refused by the tenant's API server; the reason is in Lodia's log", nil},
		{"tenant-cut-addon", lodiav1alpha1.ConditionAddonsApplied, kubeSystemConfigMaps + "kubelet-config", kubeSystemConfigMaps + "kube-proxy",
			"ConfigMap kube-system/kubelet-config is refused by the tenant's API server; the reason is in Lodia's log",
			[]string{"PATCH " + kubeSystemConfigMaps + "kubelet-config", "PATCH " + kubeSystemConfigMaps + "kube-proxy", "PATCH " + kubeSystemWorkloads + "daemonsets/kube-proxy"}},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, direct, false, 0)
			appliedAtTheGeneration(t, cp)
			s.cuts(c.refused, c.held)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("a pass that the tenant held to its end returned %v, want its deadline", err)
			}
			if got := condition(t, cp, c.conditionType); got.Status != metav1.ConditionTrue || got.Reason != lodiav1alpha1.ReasonRefused || got.Message != c.message {
				t.Errorf("after a pass that was cut %s is %s %s (%s), want True Refused (%s)", c.conditionType, got.Status, got.Reason, got.Message, c.message)
			}
			landed := slices.DeleteFunc(appliesOf(s.sent()), func(request string) bool { return request == "PATCH "+c.refused || request == "PATCH "+c.held })

			s.meets(answersAll)
			_, sent, err := slowPass(t, r, cp, s)
			applies := appliesOf(sent)
			if err != nil || slices.ContainsFunc(applies, func(request string) bool { return slices.Contains(landed, request) }) || !slices.Equal(applies[max(0, len(applies)-len(c.last)):], c.last) {
				t.Errorf("the next pass returned %v and sent %v, want none of %v, and at the end %v", err, applies, landed, c.last)
			}
		})
	}
}

func TestAHeldPassThatIsCutNamesTheRefusalItMet(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		namespace, refused, held string
		missing                  bool
		status                   metav1.ConditionStatus
		message                  string
	}{
		{"tenant-cut-dry-run", kubeSystemConfigMaps + "kubelet-config", kubeSystemConfigMaps + "kube-proxy", false, metav1.ConditionTrue,
			"the grant's write of ConfigMap kube-system/kubelet-config would be refused: the dry run is refused by the tenant's API server; the reason is in Lodia's log"},
		{"tenant-cut-creation", kubeSystemConfigMaps + "kube-proxy", kubeSystemConfigMaps + "kubelet-config", true, metav1.ConditionFalse,
			"ConfigMap kube-system/kube-proxy is refused by the tenant's API server; the reason is in Lodia's log"},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, direct, false, 0)
			if _, _, err := slowPass(t, r, cp, s); err != nil {
				t.Fatal(err)
			}
			s.onlySent.Store(c.missing)
			s.mu.Lock()
			delete(s.kept, c.refused)
			delete(s.kept, c.held)
			s.mu.Unlock()
			setTarget(t, cp, version, previous)
			setAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, cp.Generation)
			s.cuts(c.refused, c.held)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, context.DeadlineExceeded) || !apistatus.Refused(err) {
				t.Errorf("a held pass that was cut after a refusal returned %v, want both", err)
			}
			if err := expectAddonsApplied(t, cp, c.status, lodiav1alpha1.ReasonRefused, c.message, cp.Generation); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAnApplyThatTakesTwelveSecondsLands(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ namespace, path string }{
		{"tenant-lands-binding", clusterRoleBindings + "lodia:cluster-admins"},
		{"tenant-lands-addon", kubeSystemConfigMaps + "coredns"},
		{"tenant-lands-pair", "/api/v1/namespaces/kube-system/secrets/" + clientSecret},
	} {
		t.Run(c.namespace, func(t *testing.T) {
			t.Parallel()
			r, cp, s := slowSetUp(t, c.namespace, tunnel, false, 0)
			s.meets(func(_ http.ResponseWriter, r *http.Request) bool {
				if r.Method == http.MethodPatch && r.URL.Path == c.path {
					time.Sleep(12 * time.Second)
				}
				return false
			})
			_, sent, err := slowPass(t, r, cp, s)
			times := 0
			for _, request := range sent {
				if request == "PATCH "+c.path {
					times++
				}
			}
			if err != nil || times != 1 {
				t.Errorf("a pass whose apply of %s took 12 s returned %v and sent it %d times, want it landed at once", c.path, err, times)
			}
		})
	}
}
