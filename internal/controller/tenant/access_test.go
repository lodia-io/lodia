// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

const allBound = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"

func boundTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *tenantClient, *tenant.Reconciler) {
	t.Helper()
	r, cp, _ := bindingOf(t, namespace)
	admin := startTenant(t, cp)
	r.Dial = dialTo(t, admin.host)
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	return cp, admin, r
}

func restarted(t *testing.T, admin *tenantClient) *tenant.Reconciler {
	t.Helper()
	r := runningOperator()
	r.Dial = dialTo(t, admin.host)
	return r
}

func deleteBinding(t *testing.T, admin *tenantClient, name string) {
	t.Helper()
	if err := admin.Delete(t.Context(), &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatal(err)
	}
}

func refuseBinding(t *testing.T, admin *tenantClient, name string, operations ...admissionregistrationv1.OperationType) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	t.Helper()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-" + strings.ReplaceAll(name, ":", "-")},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: operations,
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{rbacv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"clusterrolebindings"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "object.metadata.name != '" + name + "'"}},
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
		if err := admin.Update(t.Context(), get(t, admin, &rbacv1.ClusterRoleBinding{}, "", name), client.DryRunAll); err == nil {
			return errors.New("the policy does not refuse the binding yet")
		}
		return nil
	})
	return binding
}

func expectAccessRefused(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, message string, generation int64) {
	t.Helper()
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Status != status || c.Reason != lodiav1alpha1.ReasonRefused || c.Message != message || c.ObservedGeneration != generation {
		t.Errorf("AccessReady is %s %s at generation %d (%s), want %s Refused at %d (%s)", c.Status, c.Reason, c.ObservedGeneration, c.Message, status, generation, message)
	}
}

func TestAPassGivesTheAdministratorsTheirRightsAndRestoresItsOwn(t *testing.T) {
	cp, admin, r := boundTenant(t, "tenant-access-bound")
	for _, want := range []struct{ kind, name, role string }{
		{rbacv1.UserKind, "lodia:operator", "cluster-admin"},
		{rbacv1.GroupKind, "lodia:cluster-admins", "cluster-admin"},
		{rbacv1.GroupKind, "lodia:kubelet-api-admins", "system:kubelet-api-admin"},
	} {
		binding := get(t, admin, &rbacv1.ClusterRoleBinding{}, "", want.name)
		if len(binding.Subjects) != 1 || binding.Subjects[0] != (rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: want.kind, Name: want.name}) ||
			binding.RoleRef != (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: want.role}) {
			t.Errorf("%s binds %+v to %+v, want %s %s to %s", want.name, binding.Subjects, binding.RoleRef, want.kind, want.name, want.role)
		}
	}

	deleteBinding(t, admin, "lodia:operator")
	reads := authorizationv1.ResourceAttributes{Verb: "get", Group: rbacv1.GroupName, Resource: "clusterrolebindings"}
	expectOperator(t, admin, reads, false)
	if err := passWith(t, r, cp); err != nil {
		t.Fatalf("the pass that restores its own binding: %v", err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	expectOperator(t, admin, reads, true)
}

func TestARefusalOfABindingKeepsAccessReadyTrueWhileTheBindingStands(t *testing.T) {
	reads := authorizationv1.ResourceAttributes{Verb: "get", Group: rbacv1.GroupName, Resource: "clusterrolebindings"}
	for _, c := range []struct{ namespace, binding string }{
		{"tenant-access-refused", "lodia:kubelet-api-admins"},
		{"tenant-access-refused-operator", "lodia:operator"},
	} {
		t.Run(c.binding, func(t *testing.T) {
			refused := "ClusterRoleBinding " + c.binding + " is refused by the tenant's API server; the reason is in Lodia's log"
			cp, admin, r := boundTenant(t, c.namespace)
			served := cp.Generation
			editByHand(t, admin, []string{"ClusterRoleBinding " + c.binding})
			policy := refuseBinding(t, admin, c.binding, admissionregistrationv1.Create, admissionregistrationv1.Update)
			setReplicas(t, cp, 3)
			setAPIServerReady(t, cp)
			if err := passWith(t, r, cp); err == nil {
				t.Fatal("a pass whose binding the tenant refused succeeded")
			}
			expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; "+refused, served)

			deleteBinding(t, admin, c.binding)
			expectOperator(t, admin, reads, c.binding != "lodia:operator")
			if err := passWith(t, r, cp); err == nil {
				t.Fatal("a pass whose binding the tenant refused succeeded")
			}
			expectAccessRefused(t, cp, metav1.ConditionFalse, refused, cp.Generation)
			expectAt(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, served)
			if replicas := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns").Spec.Replicas; replicas == nil || *replicas != 2 {
				t.Errorf("CoreDNS has %v replicas while the binding is refused and missing, want the 2 from before the edit", ptr.Deref(replicas, 0))
			}

			if err := admin.Delete(t.Context(), policy); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error { return passWith(t, r, cp) })
			expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
		})
	}
}

func TestARefusalOfABindingStaysTrueThroughAWaitForTheAPIServer(t *testing.T) {
	const binding = "lodia:kubelet-api-admins"
	refused := "ClusterRoleBinding " + binding + " is refused by the tenant's API server; the reason is in Lodia's log"
	cp, admin, r := boundTenant(t, "tenant-access-refused-wait")
	editByHand(t, admin, []string{"ClusterRoleBinding " + binding})
	refuseBinding(t, admin, binding, admissionregistrationv1.Create, admissionregistrationv1.Update)
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; "+refused, cp.Generation)

	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation)}})
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)

	setAPIServerReady(t, cp)
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; "+refused, cp.Generation)
}

func TestATenantsWebhookThatRefusesTheBindingsIsNamedByAccessReady(t *testing.T) {
	cp, admin, r := boundTenant(t, "tenant-access-webhook")
	for _, c := range []struct {
		hook    testenv.Hook
		refused string
	}{
		{testenv.Uncallable(), "is refused by the tenant's API server: its admission webhook " + testenv.Webhook + " cannot be called"},
		{testenv.Denying(t, http.StatusInternalServerError), "is refused by the tenant's admission webhook " + testenv.Webhook},
		{testenv.Denying(t, http.StatusForbidden), "is refused by the tenant's admission webhook " + testenv.Webhook},
	} {
		editByHand(t, admin, []string{"ClusterRoleBinding lodia:operator", "ClusterRoleBinding lodia:cluster-admins", "ClusterRoleBinding lodia:kubelet-api-admins"})
		configuration := testenv.RefusingWebhook(c.hook, admissionregistrationv1.RuleWithOperations{
			Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
			Rule:       admissionregistrationv1.Rule{APIGroups: []string{rbacv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"clusterrolebindings"}},
		}, nil)
		if err := admin.Create(t.Context(), configuration); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error {
			if err := admin.Update(t.Context(), get(t, admin, &rbacv1.ClusterRoleBinding{}, "", "lodia:operator"), client.DryRunAll); err == nil {
				return errors.New("the webhook does not refuse the binding yet")
			}
			return nil
		})
		if err := passWith(t, r, cp); err == nil {
			t.Fatal("a pass whose bindings the tenant refused succeeded")
		}
		expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; ClusterRoleBinding lodia:operator "+c.refused+"; ClusterRoleBinding lodia:cluster-admins "+c.refused+"; ClusterRoleBinding lodia:kubelet-api-admins "+c.refused+"; the reason is in Lodia's log", cp.Generation)
		if err := admin.Delete(t.Context(), configuration); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error { return passWith(t, r, cp) })
		expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	}
}

func TestARefusedBindingStopsNoOther(t *testing.T) {
	const operator, kubelets = "ClusterRoleBinding lodia:operator is refused by the tenant's API server", "ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server"
	cp, admin, r := boundTenant(t, "tenant-access-refused-past")
	editByHand(t, admin, []string{"ClusterRoleBinding lodia:operator"})
	refuseBinding(t, admin, "lodia:operator", admissionregistrationv1.Update)
	deleteBinding(t, admin, "lodia:kubelet-api-admins")
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	get(t, admin, &rbacv1.ClusterRoleBinding{}, "", "lodia:kubelet-api-admins")
	expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; "+operator+"; the reason is in Lodia's log", cp.Generation)

	editByHand(t, admin, []string{"ClusterRoleBinding lodia:kubelet-api-admins"})
	refuseBinding(t, admin, "lodia:kubelet-api-admins", admissionregistrationv1.Update)
	deleteBinding(t, admin, "lodia:cluster-admins")
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass whose bindings the tenant refused succeeded")
	}
	get(t, admin, &rbacv1.ClusterRoleBinding{}, "", "lodia:cluster-admins")
	expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; "+operator+"; "+kubelets+"; the reason is in Lodia's log", cp.Generation)
}
