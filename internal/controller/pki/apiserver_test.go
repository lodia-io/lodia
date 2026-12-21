// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/testenv"
)

func TestATenantAPIServerStartedFromTheCertificates(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-apiserver")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
	secrets := secretsOf(t, cp)
	tenantCfg, admin := tenantFrom(t, secrets)

	kcmDir := t.TempDir()
	for key, value := range secrets["dev-controller-manager-kubeconfig"].Data {
		if err := os.WriteFile(filepath.Join(kcmDir, key), value, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	kcmCfg, err := clientcmd.BuildConfigFromFlags(tenantCfg.Host, filepath.Join(kcmDir, lodiav1alpha1.KubeconfigKey))
	if err != nil {
		t.Fatal(err)
	}
	kcm, err := kubernetes.NewForConfig(kcmCfg)
	if err != nil {
		t.Fatal(err)
	}
	review, err := kcm.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if review.Status.UserInfo.Username != "system:kube-controller-manager" {
		t.Fatalf("the controller manager's kubeconfig authenticates as %q", review.Status.UserInfo.Username)
	}

	setAPIServerReady(t, cp)
	r.Dial = dialer(t, tenantCfg.Host)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	restarted := newReconciler(time.Hour)
	restarted.Dial = unreachable
	if _, err := restarted.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	for _, b := range []struct {
		name, kind, role string
	}{
		{"lodia:operator", rbacv1.UserKind, "cluster-admin"},
		{"lodia:cluster-admins", rbacv1.GroupKind, "cluster-admin"},
		{"lodia:kubelet-api-admins", rbacv1.GroupKind, "system:kubelet-api-admin"},
	} {
		binding, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, b.name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(binding.Subjects) != 1 || binding.Subjects[0].Kind != b.kind || binding.Subjects[0].Name != b.name || binding.RoleRef.Kind != "ClusterRole" || binding.RoleRef.Name != b.role {
			t.Errorf("%s binds %+v to %+v", b.name, binding.Subjects, binding.RoleRef)
		}
	}

	enforce(t)
	publishEndpoint(t, cp)
	for _, access := range []lodiav1alpha1.KubeconfigAccess{"", "ClusterAdmin", "View"} {
		username := "lodia:user:" + requesterName(t)
		groups := []string{"system:authenticated"}
		switch access {
		case "ClusterAdmin":
			groups = []string{"lodia:cluster-admins", "system:authenticated"}
		case "View":
			bindToClusterAdmin(t, admin, username)
			username = "lodia:viewer:" + requesterName(t)
			groups = []string{lodiav1alpha1.KubeconfigViewersGroup, "system:authenticated"}
		}
		key := p256(t)
		kr := kubeconfigRequest(t, cp, key, func(s *lodiav1alpha1.KubeconfigRequestSpec) { s.Access = access })
		logs := &logLines{}
		if _, err := requestReconciler(clocktesting.NewFakePassiveClock(time.Now())).Reconcile(logs.into(ctx), requestFor(kr)); err != nil {
			t.Fatal(err)
		}
		issued(t, freshRequest(t, kr))
		kubeconfig, err := clientcmd.Load(freshRequest(t, kr).Status.Kubeconfig)
		if err != nil {
			t.Fatal(err)
		}
		if kubeconfig.AuthInfos[kubeconfig.Contexts[kubeconfig.CurrentContext].AuthInfo].ClientKeyData, err = certs.KeyPEM(key); err != nil {
			t.Fatal(err)
		}
		requestCfg, err := clientcmd.NewDefaultClientConfig(*kubeconfig, nil).ClientConfig()
		if err != nil {
			t.Fatal(err)
		}
		requestCfg.Dial = dialer(t, tenantCfg.Host)
		requestCfg.Proxy = http.ProxyURL(nil)
		person, err := kubernetes.NewForConfig(requestCfg)
		if err != nil {
			t.Fatal(err)
		}
		review, err := person.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		user := review.Status.UserInfo
		if user.Username != username || !slices.Equal(user.Groups, groups) {
			t.Errorf("a %q request's kubeconfig authenticates as %s in %v, want %s in %v", access, user.Username, user.Groups, username, groups)
		}
		if name := kubeconfig.Contexts[kubeconfig.CurrentContext].AuthInfo; name != username {
			t.Errorf("a %q request's kubeconfig names its user %s, want %s", access, name, username)
		}
		credential := user.Extra["authentication.kubernetes.io/credential-id"]
		if len(credential) != 1 {
			t.Fatalf("the tenant names the credential %v", credential)
		}
		logs.expect(t, "issued a certificate", "credential-id", credential[0])
		_, err = person.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if access == "ClusterAdmin" && err != nil || access != "ClusterAdmin" && !apierrors.IsForbidden(err) {
			t.Errorf("a %q request's kubeconfig lists nodes: %v", access, err)
		}
	}
	setAPIServerReady(t, cp)

	if err := admin.RbacV1().ClusterRoleBindings().Delete(ctx, "lodia:operator", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	lodiaCfg, err := clientcmd.RESTConfigFromKubeConfig(secrets["dev-lodia-kubeconfig"].Data[lodiav1alpha1.KubeconfigKey])
	if err != nil {
		t.Fatal(err)
	}
	lodiaCfg.Dial = r.Dial
	lodiaCfg.Proxy = http.ProxyURL(nil)
	lodia, err := kubernetes.NewForConfig(lodiaCfg)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		_, err := lodia.RbacV1().ClusterRoleBindings().Get(ctx, "lodia:cluster-admins", metav1.GetOptions{})
		return apierrors.IsForbidden(err)
	})

	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	if _, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, "lodia:operator", metav1.GetOptions{}); err != nil {
		t.Fatalf("lodia:operator's binding was not restored: %v", err)
	}
	waitFor(t, 10*time.Second, func() bool {
		_, err := lodia.RbacV1().ClusterRoleBindings().Get(ctx, "lodia:cluster-admins", metav1.GetOptions{})
		return err == nil
	})

	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	stale := cp.Generation
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	if cp.Generation == stale {
		t.Fatal("the generation did not move")
	}
	restarted = newReconciler(time.Hour)
	restarted.Dial = func(context.Context, string, string) (net.Conn, error) {
		t.Error("the tenant was dialed on an APIServerReady of an older generation")
		return nil, errors.New("not dialed")
	}
	reconcile(t, restarted, cp)
	expectConditionAt(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, stale)
	setAPIServerReady(t, cp)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)

	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-kubelet-api-admins"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{rbacv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"clusterrolebindings"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "object.metadata.name != 'lodia:kubelet-api-admins'"}},
		},
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, policy, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		binding, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, "lodia:kubelet-api-admins", metav1.GetOptions{})
		if err != nil {
			return false
		}
		_, err = admin.RbacV1().ClusterRoleBindings().Update(ctx, binding, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil
	})
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused)
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Message != "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound; ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server; the reason is in Lodia's log" {
		t.Errorf("AccessReady says %q", c.Message)
	}

	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	served := cp.Generation
	cp.Spec.Placement = nil
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	setAPIServerReady(t, cp)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	expectConditionAt(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, served)

	if err := admin.RbacV1().ClusterRoleBindings().Delete(ctx, "lodia:kubelet-api-admins", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused)
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Message != "ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server; the reason is in Lodia's log" {
		t.Errorf("AccessReady over a missing binding says %q", c.Message)
	}

	if err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(ctx, policy.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		return err == nil
	})
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	taken := condition(t, cp, lodiav1alpha1.ConditionAccessReady).ObservedGeneration
	stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(stamp.Add(time.Second)))
	for _, c := range []struct {
		hook    testenv.Hook
		refused string
	}{
		{testenv.Uncallable(), "is refused by the tenant's API server: its admission webhook " + testenv.Webhook + " cannot be called"},
		{testenv.Denying(t, http.StatusInternalServerError), "is refused by the tenant's admission webhook " + testenv.Webhook},
	} {
		configuration, err := admin.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx, testenv.RefusingWebhook(c.hook, admissionregistrationv1.RuleWithOperations{
			Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
			Rule:       admissionregistrationv1.Rule{APIGroups: []string{rbacv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"clusterrolebindings"}},
		}, nil), metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		want := "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound; ClusterRoleBinding lodia:operator " + c.refused + "; ClusterRoleBinding lodia:cluster-admins " + c.refused + "; ClusterRoleBinding lodia:kubelet-api-admins " + c.refused + "; the reason is in Lodia's log"
		waitFor(t, 30*time.Second, func() bool {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
			got := condition(t, cp, lodiav1alpha1.ConditionAccessReady)
			return err != nil && got.Status == metav1.ConditionTrue && got.Reason == lodiav1alpha1.ReasonRefused && got.Message == want && got.ObservedGeneration == taken
		})
		if err := admin.AdmissionregistrationV1().ValidatingWebhookConfigurations().Delete(ctx, configuration.Name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 10*time.Second, func() bool {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
			return err == nil
		})
		expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	}
}

func bindToClusterAdmin(t *testing.T, admin *kubernetes.Clientset, user string) {
	t.Helper()
	if _, err := admin.RbacV1().ClusterRoleBindings().Create(t.Context(), &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "person"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		review, err := admin.AuthorizationV1().SubjectAccessReviews().Create(t.Context(), &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:               user,
			ResourceAttributes: &authorizationv1.ResourceAttributes{Verb: "list", Resource: "nodes"},
		}}, metav1.CreateOptions{})
		return err == nil && review.Status.Allowed
	})
}

// tenantFrom starts a tenant kube-apiserver from the certificates PKI wrote, and returns its admin's config and client.
func tenantFrom(t *testing.T, secrets map[string]*corev1.Secret) (*rest.Config, *kubernetes.Clientset) {
	t.Helper()
	cfg, admin, _ := tenantReading(t, secrets)
	return cfg, admin
}

func tenantReading(t *testing.T, secrets map[string]*corev1.Secret) (*rest.Config, *kubernetes.Clientset, string) {
	t.Helper()
	dir := t.TempDir()
	file := func(secret, key string) string {
		t.Helper()
		path := filepath.Join(dir, secret+"-"+key)
		if err := os.WriteFile(path, secrets[secret].Data[key], 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	env := &envtest.Environment{UseExistingCluster: new(false)}
	api := env.ControlPlane.GetAPIServer()
	bundle := file("dev-client-ca", lodiav1alpha1.CACertKey)
	api.Authn = &tenantAuthn{
		api:       api,
		clientCA:  parseTLS(t, secrets["dev-cakey-client"]),
		clusterCA: secrets["dev-ca-bundle"].Data[lodiav1alpha1.CACertKey],
		bundle:    bundle,
	}
	saKey := file("dev-sa-keys", lodiav1alpha1.SigningKeyKey)
	api.Configure().
		Set("tls-cert-file", file("dev-apiserver-serving", lodiav1alpha1.TLSCertKey)).
		Set("tls-private-key-file", file("dev-apiserver-serving", lodiav1alpha1.TLSPrivateKeyKey)).
		Set("requestheader-client-ca-file", file("dev-front-proxy-ca", lodiav1alpha1.CACertKey)).
		Set("requestheader-allowed-names", "front-proxy-client").
		Set("requestheader-username-headers", "X-Remote-User").
		Set("requestheader-group-headers", "X-Remote-Group").
		Set("requestheader-extra-headers-prefix", "X-Remote-Extra-").
		Set("proxy-client-cert-file", file("dev-front-proxy-client", lodiav1alpha1.TLSCertKey)).
		Set("proxy-client-key-file", file("dev-front-proxy-client", lodiav1alpha1.TLSPrivateKeyKey)).
		Set("service-account-signing-key-file", saKey).
		Set("service-account-key-file", saKey)
	cfg, err := env.Start()
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, admin, bundle
}

// boundTenant is a ControlPlane whose AccessReady is True over a tenant kube-apiserver, with that tenant's admin and the reconciler that dials it.
func boundTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *kubernetes.Clientset, *pki.Reconciler) {
	t.Helper()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	cfg, admin := tenantFrom(t, secretsOf(t, cp))
	setAPIServerReady(t, cp)
	r.Dial = dialer(t, cfg.Host)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	return cp, admin, r
}

// refuseUpdates has the tenant refuse every update of the binding named, and of no other, until the test ends.
func refuseUpdates(t *testing.T, admin *kubernetes.Clientset, name string) {
	t.Helper()
	ctx := t.Context()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-updates-of-" + strings.ReplaceAll(name, ":", "-")},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{rbacv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"clusterrolebindings"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "object.metadata.name != '" + name + "'"}},
		},
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, policy, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		binding, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false
		}
		_, err = admin.RbacV1().ClusterRoleBindings().Update(ctx, binding, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil
	})
}

// A refused binding stops no other: a missing one after it is created again, and AccessReady stays True naming every refusal.
func TestARefusedBindingStopsNoOther(t *testing.T) {
	ctx := t.Context()
	cp, admin, r := boundTenant(t, "pki-refused-past")
	refuseUpdates(t, admin, "lodia:operator")
	if err := admin.RbacV1().ClusterRoleBindings().Delete(ctx, "lodia:kubelet-api-admins", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass whose binding the tenant refused succeeded")
	}
	if _, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, "lodia:kubelet-api-admins", metav1.GetOptions{}); err != nil {
		t.Errorf("the binding after a refused one was not created again: %v", err)
	}
	const refused = "ClusterRoleBinding lodia:operator is refused by the tenant's API server; the reason is in Lodia's log"
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused ||
		c.Message != "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound; "+refused {
		t.Errorf("AccessReady is %s %s %q", c.Status, c.Reason, c.Message)
	}

	refuseUpdates(t, admin, "lodia:kubelet-api-admins")
	if err := admin.RbacV1().ClusterRoleBindings().Delete(ctx, "lodia:cluster-admins", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass whose bindings the tenant refused succeeded")
	}
	if _, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, "lodia:cluster-admins", metav1.GetOptions{}); err != nil {
		t.Errorf("the binding between two refused ones was not created again: %v", err)
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Status != metav1.ConditionTrue ||
		c.Message != "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound; ClusterRoleBinding lodia:operator is refused by the tenant's API server; ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server; the reason is in Lodia's log" {
		t.Errorf("AccessReady over two refusals is %s %s %q", c.Status, c.Reason, c.Message)
	}
}

func TestAccessReadyIsBindingUntilTheTenantAnswers(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-access-unanswered")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	setAPIServerReady(t, cp)
	r.Dial = unreachable
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
}

func TestAccessReadyKeepsItsGenerationUntilTheAPIServerTakesTheChangeUp(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-access-generations")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	setAPIServerReady(t, cp)
	r.Dial = unreachable
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
	binding := condition(t, cp, lodiav1alpha1.ConditionAccessReady)

	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	r.Dial = func(context.Context, string, string) (net.Conn, error) {
		t.Error("the tenant was dialed on an APIServerReady of an older generation")
		return nil, errors.New("not dialed")
	}
	reconcile(t, r, cp)
	if kept := condition(t, cp, lodiav1alpha1.ConditionAccessReady); !equality.Semantic.DeepEqual(kept, binding) {
		t.Fatalf("AccessReady is %+v at generation %d, want it kept as %+v", kept, cp.Generation, binding)
	}

	setAPIServerReady(t, cp)
	r.Dial = unreachable
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)

	setAPIServer(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
}

func TestAccessReadyOnAStaleReadIsDecidedFromTheServer(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-access-stale")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	setAPIServerReady(t, cp)
	r.Dial = unreachable
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)

	fresh := func() *lodiav1alpha1.ControlPlane {
		t.Helper()
		out := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	setAPIServerReady(t, cp)
	read := fresh()
	pass := func(at *lodiav1alpha1.ControlPlane, reader client.Reader, dial func(context.Context, string, string) (net.Conn, error)) (ctrl.Result, error) {
		withRead := newReconciler(time.Hour)
		withRead.Client, withRead.Reader, withRead.Dial = snapshot{Client: controller, cp: at}, reader, dial
		return withRead.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	}
	notDialed := func(context.Context, string, string) (net.Conn, error) {
		t.Error("the tenant was dialed on the stale read's APIServerReady")
		return nil, errors.New("not dialed")
	}

	if _, err := pass(read, apiReader, unreachable); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectConditionAt(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, read.Generation)
	setAPIServer(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)

	written := fresh().ResourceVersion
	if _, err := pass(read, failingRead{Reader: apiReader, read: "the ControlPlane"}, notDialed); err == nil || err.Error() != "the API server is down" {
		t.Errorf("a pass that cannot read the ControlPlane from the server returned %v, want the read's error", err)
	}
	if after := fresh().ResourceVersion; after != written {
		t.Errorf("a pass that cannot read the ControlPlane from the server wrote it: resourceVersion %s, then %s", written, after)
	}

	if result, err := pass(read, apiReader, notDialed); err != nil || result.RequeueAfter != consistency.Stale {
		t.Errorf("a pass on a read older than the server's returned %+v, %v, want a requeue after %s", result, err, consistency.Stale)
	}
	if after := fresh().ResourceVersion; after != written {
		t.Errorf("a pass on a read older than the server's wrote the ControlPlane: resourceVersion %s, then %s", written, after)
	}

	if _, err := pass(fresh(), apiReader, notDialed); err != nil {
		t.Fatal(err)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
}

func TestAKeptAccessReadyOnAStaleReadIsDecidedFromTheServer(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-access-kept-stale")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	fresh := func() *lodiav1alpha1.ControlPlane {
		t.Helper()
		out := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	bound := func(generation int64) {
		t.Helper()
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": lodiav1alpha1.GroupVersion.String(),
			"kind":       "ControlPlane",
			"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
			"status": map[string]any{"conditions": []any{map[string]any{
				"type":               lodiav1alpha1.ConditionAccessReady,
				"status":             string(metav1.ConditionTrue),
				"reason":             lodiav1alpha1.ReasonBound,
				"message":            "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound",
				"observedGeneration": generation,
				"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
			}}},
		}}
		if err := k8s.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/access"), client.ForceOwnership); err != nil {
			t.Fatal(err)
		}
	}
	ready := func() {
		t.Helper()
		applyStatus(t, cp, map[string]any{
			"endpoint": map[string]any{
				"apiServer":    map[string]any{"host": endpointHost, "port": int64(endpointPort)},
				"konnectivity": map[string]any{"host": endpointHost, "port": int64(8132)},
				"inCluster":    map[string]any{"host": endpointHost, "port": int64(endpointPort)},
			},
			"conditions": []any{map[string]any{
				"type":               lodiav1alpha1.ConditionAPIServerReady,
				"status":             string(metav1.ConditionTrue),
				"reason":             lodiav1alpha1.ReasonReady,
				"message":            "",
				"observedGeneration": cp.Generation,
				"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
			}},
		})
	}
	ready()
	bound(cp.Generation)

	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	ready()
	stale := fresh()
	r.Dial = unreachable
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	bound(cp.Generation)
	pass := func(at *lodiav1alpha1.ControlPlane, reader client.Reader) (ctrl.Result, error) {
		withRead := newReconciler(time.Hour)
		withRead.Client, withRead.Reader, withRead.Dial = snapshot{Client: controller, cp: at}, reader, unreachable
		return withRead.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	}

	written := fresh().ResourceVersion
	if _, err := pass(stale, failingRead{Reader: apiReader, read: "the ControlPlane"}); err == nil || err.Error() != "the API server is down" {
		t.Errorf("a pass that cannot read the ControlPlane from the server returned %v, want the read's error", err)
	}
	if after := fresh().ResourceVersion; after != written {
		t.Errorf("a pass that cannot read the ControlPlane from the server wrote it: resourceVersion %s, then %s", written, after)
	}

	if result, err := pass(stale, apiReader); err != nil || result.RequeueAfter != consistency.Stale {
		t.Errorf("a pass on a read older than the server's returned %+v, %v, want a requeue after %s", result, err, consistency.Stale)
	}
	if after := fresh().ResourceVersion; after != written {
		t.Errorf("a pass on a read older than the server's wrote the ControlPlane: resourceVersion %s, then %s", written, after)
	}

	if _, err := pass(fresh(), apiReader); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
}

func TestATrueKeptWithoutAnAnswerKeepsItsGeneration(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-kept-generation")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status": map[string]any{"conditions": []any{map[string]any{
			"type":               lodiav1alpha1.ConditionAccessReady,
			"status":             string(metav1.ConditionTrue),
			"reason":             lodiav1alpha1.ReasonBound,
			"message":            "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound",
			"observedGeneration": cp.Generation,
			"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
		}}},
	}}
	if err := k8s.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/access"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	stale := cp.Generation
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	setAPIServerReady(t, cp)
	r.Dial = unreachable
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectConditionAt(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, stale)
}

func applyCondition(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason, message string, generation int64) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status": map[string]any{"conditions": []any{map[string]any{
			"type": lodiav1alpha1.ConditionAccessReady, "status": string(status), "reason": reason, "message": message,
			"observedGeneration": generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
		}}},
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/access"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func TestAWaitComparesItsWriteWithTheServer(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-wait-compare")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	applyCondition(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, "APIServerReady is not True for this generation", cp.Generation)
	stale := freshControlPlane(t, cp)
	applyCondition(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound", cp.Generation)
	pass := func(at *lodiav1alpha1.ControlPlane) ctrl.Result {
		t.Helper()
		withRead := newReconciler(time.Hour)
		withRead.Client, withRead.Reader = snapshot{Client: controller, cp: at}, apiReader
		withRead.Dial = func(context.Context, string, string) (net.Conn, error) {
			t.Error("the tenant was dialed while APIServerReady is missing")
			return nil, errors.New("not dialed")
		}
		result, err := withRead.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if result := pass(stale); result.RequeueAfter != consistency.Stale {
		t.Errorf("a pass on a read older than the server's returned %+v, want a requeue after %s", result, consistency.Stale)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	pass(freshControlPlane(t, cp))
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
}

func TestANoAnswerComparesItsWriteWithTheServer(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-binding-compare")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	setAPIServerReady(t, cp)
	r.Dial = unreachable
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
	stale := freshControlPlane(t, cp)
	applyCondition(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, "ClusterRoleBinding lodia:operator is refused by the tenant's API server; the reason is in Lodia's log", cp.Generation)
	pass := func(at *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
		withRead := newReconciler(time.Hour)
		withRead.Client, withRead.Reader, withRead.Dial = snapshot{Client: controller, cp: at}, apiReader, unreachable
		return withRead.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	}
	if result, err := pass(stale); err != nil || result.RequeueAfter != consistency.Stale {
		t.Errorf("a pass on a read older than the server's returned %+v, %v, want a requeue after %s", result, err, consistency.Stale)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused)
	if _, err := pass(freshControlPlane(t, cp)); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
}

func TestABlockedPassLeavesAccessReadyAndDialsNothing(t *testing.T) {
	const bound = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"
	const unanswered = "the tenant has not confirmed the bindings since its API server became ready; the error is in the log"
	another := []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "restore", UID: "8f0c6f2e-0d6e-4f4e-9e44-0d6a7c1b5a21", Controller: new(true)}}
	for i, c := range []struct {
		name                  string
		change                []func(*lodiav1alpha1.ControlPlaneSpec)
		owners                []metav1.OwnerReference
		status                metav1.ConditionStatus
		reason, message       string
		olderGeneration       bool
		wantCertificatesReady string
	}{
		{"True", nil, another, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, bound, false, lodiav1alpha1.ReasonSecretsControlledElsewhere},
		{"True at an older generation", nil, another, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, bound, true, lodiav1alpha1.ReasonSecretsControlledElsewhere},
		{"False", nil, another, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, unanswered, false, lodiav1alpha1.ReasonSecretsControlledElsewhere},
		{"a restore's True", []func(*lodiav1alpha1.ControlPlaneSpec){restoring}, nil, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, bound, false, lodiav1alpha1.ReasonSecretsExist},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("pki-blocked-access-%d", i), c.change...)
			publishEndpoint(t, cp)
			if cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) {
				seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			}
			reconcile(t, r, cp)
			if secretsOf(t, cp)["dev-lodia-kubeconfig"] == nil {
				t.Fatal("no dev-lodia-kubeconfig to dial with")
			}
			holdSecret(t, cp, "dev-front-proxy-client", c.owners)
			applyCondition(t, cp, c.status, c.reason, c.message, cp.Generation)
			if c.olderGeneration {
				if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
					t.Fatal(err)
				}
				cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
				if err := k8s.Update(ctx, cp); err != nil {
					t.Fatal(err)
				}
			}
			setAPIServerReady(t, cp)
			want := condition(t, cp, lodiav1alpha1.ConditionAccessReady)

			r.Dial = func(context.Context, string, string) (net.Conn, error) {
				t.Error("the tenant was dialed in a blocked pass")
				return nil, errors.New("not dialed")
			}
			result := reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, c.wantCertificatesReady)
			if got := condition(t, cp, lodiav1alpha1.ConditionAccessReady); !equality.Semantic.DeepEqual(got, want) {
				t.Errorf("AccessReady is %+v, want it left as %+v", got, want)
			}
			if result.RequeueAfter != time.Minute {
				t.Errorf("requeue after %s, want the bounded 1m0s", result.RequeueAfter)
			}
		})
	}
}

func TestAMissingLodiaKubeconfigIsNamedOnceTheAPIServerIsReady(t *testing.T) {
	r := newReconciler(time.Hour)
	r.Client = failingApply{Client: controller, secret: "dev-lodia-kubeconfig"}
	r.Dial = func(context.Context, string, string) (net.Conn, error) {
		t.Error("the tenant was dialed without a kubeconfig")
		return nil, errors.New("not dialed")
	}
	cp := controlPlane(t, "pki-access-no-kubeconfig")
	publishEndpoint(t, cp)
	setAPIServerReady(t, cp)
	reconcileFails(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Message != "dev-lodia-kubeconfig is not written yet" {
		t.Errorf("AccessReady says %q", c.Message)
	}
}

type snapshot struct {
	client.Client
	cp *lodiav1alpha1.ControlPlane
}

func (c snapshot) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		c.cp.DeepCopyInto(cp)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func unreachable(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("connection refused")
}

func dialer(t *testing.T, host string) func(ctx context.Context, network, address string) (net.Conn, error) {
	t.Helper()
	u, err := url.Parse(host)
	if err != nil {
		t.Fatal(err)
	}
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, u.Host)
	}
}

type tenantAuthn struct {
	api       *envtest.APIServer
	clientCA  *certs.Certificate
	clusterCA []byte
	bundle    string
}

func (a *tenantAuthn) Configure(_ string, args *envtest.Arguments) error {
	args.Set("client-ca-file", a.bundle)
	return nil
}

func (a *tenantAuthn) Start() error {
	a.api.CA = a.clusterCA
	return nil
}

func (a *tenantAuthn) Stop() error {
	return nil
}

func (a *tenantAuthn) AddUser(user envtest.User, base *rest.Config) (*rest.Config, error) {
	c, err := a.clientCA.Issue(certs.Profile{CommonName: user.Name, Organizations: user.Groups, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		return nil, err
	}
	out := rest.CopyConfig(base)
	if out.CertData, err = certs.CertPEM(c.Cert); err != nil {
		return nil, err
	}
	out.KeyData, err = certs.KeyPEM(c.Key)
	return out, err
}

func TestAClientCARotationUnderATenantAPIServer(t *testing.T) {
	for _, way := range []lodiav1alpha1.KubeletCertificates{lodiav1alpha1.KubeletCertificatesKeep, lodiav1alpha1.KubeletCertificatesRevoke} {
		t.Run(string(way), func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "pki-rotation-tenant-"+strings.ToLower(string(way)))
			secrets := secretsOf(t, cp)
			cfg, _, bundleFile := tenantReading(t, secrets)
			follow := func() {
				t.Helper()
				next := bundleFile + ".next"
				if err := os.WriteFile(next, secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey], 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(next, bundleFile); err != nil {
					t.Fatal(err)
				}
			}
			applyStatusAs(t, cp, "test/apiserver", map[string]any{"conditions": []any{map[string]any{
				"type": lodiav1alpha1.ConditionAPIServerReady, "status": string(metav1.ConditionTrue), "reason": lodiav1alpha1.ReasonReady, "message": "",
				"observedGeneration": cp.Generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
			}}})
			r.Dial = dialer(t, cfg.Host)
			pass(t, r, clock, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
			signer := parseTLS(t, secrets["dev-kubelet-signer"])
			leaf, err := signer.Issue(certs.Profile{CommonName: "system:node:n1", Organizations: []string{"system:nodes"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			node := presenting(t, cfg, leaf)
			old := fromKubeconfig(t, cfg, secrets["dev-lodia-kubeconfig"])
			expectUser(t, node, "system:node:n1")
			expectUser(t, old, "lodia:operator")

			o := newRotation(t, cp, "rotate", 0, func(s *lodiav1alpha1.CredentialRotationSpec) { s.KubeletCertificates = way })
			s := staged(t, r, clock, cp, o)
			follow()
			staging := parseTLS(t, s.next)
			probe, err := staging.Issue(certs.Profile{CommonName: "probe", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 30*time.Second, func() bool { return userOf(t, presenting(t, cfg, probe)) == "probe" })
			promoted(t, r, clock, cp, s)
			follow()
			renewed := fromKubeconfig(t, cfg, secretOf(t, cp, "dev-lodia-kubeconfig"))
			expectUser(t, renewed, "lodia:operator")
			expectUser(t, old, "lodia:operator")
			expectUser(t, node, "system:node:n1")

			clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
			reconcileOnce(t, r, cp)
			follow()
			waitFor(t, 30*time.Second, func() bool { return userOf(t, old) == "" })
			switch way {
			case lodiav1alpha1.KubeletCertificatesKeep:
				expectUser(t, node, "system:node:n1")
			default:
				expectUser(t, node, "")
			}

			stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
			if err != nil {
				t.Fatal(err)
			}
			reportRolledFor(t, cp, stamp, nil)
			clock.SetTime(stamp.Add(propagation + time.Second))
			reconcileOnce(t, r, cp)
			admin, err := kubernetes.NewForConfig(renewed)
			if err != nil {
				t.Fatal(err)
			}
			expectTheConfigMapHolds(t, admin, certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)...)
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
		})
	}
}

func presenting(t *testing.T, cfg *rest.Config, c *certs.Certificate) *rest.Config {
	t.Helper()
	out := rest.AnonymousClientConfig(cfg)
	out.CertData, out.KeyData = mustPEM(t, c.Cert), mustKeyPEM(t, c.Key)
	return out
}

func fromKubeconfig(t *testing.T, cfg *rest.Config, s *corev1.Secret) *rest.Config {
	t.Helper()
	out, err := clientcmd.RESTConfigFromKubeConfig(s.Data[lodiav1alpha1.KubeconfigKey])
	if err != nil {
		t.Fatal(err)
	}
	out.Dial = dialer(t, cfg.Host)
	out.Proxy = http.ProxyURL(nil)
	return out
}

func userOf(t *testing.T, cfg *rest.Config) string {
	t.Helper()
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	review, err := clientset.AuthenticationV1().SelfSubjectReviews().Create(t.Context(), &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	switch {
	case apierrors.IsUnauthorized(err):
		return ""
	case err != nil:
		t.Fatal(err)
	}
	return review.Status.UserInfo.Username
}

func expectUser(t *testing.T, cfg *rest.Config, want string) {
	t.Helper()
	if got := userOf(t, cfg); got != want {
		t.Errorf("the tenant takes the certificate for %q, want %q", got, want)
	}
}
