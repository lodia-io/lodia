// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/transport"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/sakeys/sakeystest"
	"go.lodia.io/lodia/internal/secretcache"
	"go.lodia.io/lodia/internal/testenv"
)

var (
	componentTenant *rest.Config
	tenantAdmin     *kubernetes.Clientset
)

func startComponentTenant(env *testenv.Env) {
	componentTenant = env.StartSecond()
	var err error
	if tenantAdmin, err = kubernetes.NewForConfig(componentTenant); err != nil {
		env.Fatal("the tenant's client", err)
	}
	if _, err := tenantAdmin.RbacV1().ClusterRoleBindings().Create(context.Background(), operatorBinding(), metav1.CreateOptions{}); err != nil {
		env.Fatal("bind lodia:operator in the tenant", err)
	}
}

func operatorBinding() *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "lodia:operator"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: "lodia:operator"}},
	}
}

type tenantProxy struct {
	*httptest.Server
	forward  *httputil.ReverseProxy
	requests atomic.Int64
	silent   atomic.Bool
	hook     atomic.Pointer[func(w http.ResponseWriter, r *http.Request) bool]
}

func proxyTenant(t *testing.T) *tenantProxy {
	t.Helper()
	cfg := rest.CopyConfig(componentTenant)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "lodia:operator"}
	rt, err := rest.TransportFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	target, err := url.Parse(cfg.Host)
	if err != nil {
		t.Fatal(err)
	}
	p := &tenantProxy{forward: &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(target) }, Transport: rt}}
	p.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.requests.Add(1)
		if p.silent.Load() {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		if hook := p.hook.Load(); hook != nil && (*hook)(w, r) {
			return
		}
		p.forward.ServeHTTP(w, r)
	}))
	t.Cleanup(p.Close)
	return p
}

func (p *tenantProxy) kubeconfig(t *testing.T) []byte {
	t.Helper()
	kubeconfig, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"tenant": {Server: p.URL, CertificateAuthorityData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.Certificate().Raw})}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"lodia": {}},
		Contexts:       map[string]*clientcmdapi.Context{"tenant": {Cluster: "tenant", AuthInfo: "lodia"}},
		CurrentContext: "tenant",
	})
	if err != nil {
		t.Fatal(err)
	}
	return kubeconfig
}

type hook func(w http.ResponseWriter, r *http.Request) bool

func (p *tenantProxy) use(hooks ...hook) {
	all := func(w http.ResponseWriter, r *http.Request) bool {
		for _, h := range hooks {
			if h(w, r) {
				return true
			}
		}
		return false
	}
	p.hook.Store(&all)
}

func (p *tenantProxy) rewriting(match func(*http.Request) bool, change func(status map[string]any)) hook {
	return func(w http.ResponseWriter, r *http.Request) bool {
		if !match(r) {
			return false
		}
		recorded := httptest.NewRecorder()
		p.forward.ServeHTTP(recorded, r)
		answer := map[string]any{}
		if err := json.Unmarshal(recorded.Body.Bytes(), &answer); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return true
		}
		if status, ok := answer["status"].(map[string]any); ok && recorded.Code < 300 {
			change(status)
		}
		body, err := json.Marshal(answer)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return true
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(recorded.Code)
		_, _ = w.Write(body)
		return true
	}
}

func failing(match func(*http.Request) bool, code int) hook {
	return func(w http.ResponseWriter, r *http.Request) bool {
		if !match(r) {
			return false
		}
		http.Error(w, "set by the test", code)
		return true
	}
}

func (p *tenantProxy) plain() {
	p.hook.Store(nil)
}

func tokenRequests(r *http.Request) bool {
	return r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/token")
}

func tokenReviews(r *http.Request) bool {
	return strings.HasSuffix(r.URL.Path, "/tokenreviews")
}

type credentialTenant struct {
	cp    *lodiav1alpha1.ControlPlane
	proxy *tenantProxy
	clock *clocktesting.FakePassiveClock
	r     *pki.ComponentCredentialReconciler
}

func newCredentialTenant(t *testing.T, namespace string, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *credentialTenant {
	t.Helper()
	f := &credentialTenant{cp: controlPlane(t, namespace, change...), proxy: proxyTenant(t), clock: clocktesting.NewFakePassiveClock(time.Now())}
	f.writeInputs(t)
	setAccessReady(t, f.cp, metav1.ConditionTrue, f.cp.Generation)
	f.r = &pki.ComponentCredentialReconciler{Client: pkiClient, Reader: pkiReader, Secrets: pkiReader, Clock: f.clock}
	return f
}

func (f *credentialTenant) writeInputs(t *testing.T) {
	t.Helper()
	writeOwnedSecret(t, f.cp, lodiav1alpha1.LodiaKubeconfigSecret.Name(f.cp.Name), map[string][]byte{lodiav1alpha1.KubeconfigKey: f.proxy.kubeconfig(t)})
	writeOwnedSecret(t, f.cp, lodiav1alpha1.CABundleSecret.Name(f.cp.Name), map[string][]byte{lodiav1alpha1.CACertKey: componentTenant.CAData})
}

func writeOwnedSecret(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, data map[string][]byte) {
	t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace, OwnerReferences: []metav1.OwnerReference{
		*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane")),
	}}, Data: data}
	if err := k8s.Create(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
}

func setAccessReady(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, generation int64) {
	t.Helper()
	reason := lodiav1alpha1.ReasonBound
	if status != metav1.ConditionTrue {
		reason = lodiav1alpha1.ReasonWaitingForAPIServer
	}
	applyStatusAs(t, cp, "test/access", map[string]any{"conditions": []any{map[string]any{
		"type": lodiav1alpha1.ConditionAccessReady, "status": string(status), "reason": reason, "message": "set by the test",
		"observedGeneration": generation, "lastTransitionTime": stampOf(time.Now()),
	}}})
}

func newCredential(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string, access lodiav1alpha1.ComponentAccess) *lodiav1alpha1.ComponentCredential {
	t.Helper()
	cc := &lodiav1alpha1.ComponentCredential{ObjectMeta: metav1.ObjectMeta{Name: cp.Name + "." + component, Namespace: cp.Namespace}}
	if access != "" {
		cc.Spec = &lodiav1alpha1.ComponentCredentialSpec{Access: access}
	}
	if err := k8s.Create(t.Context(), cc); err != nil {
		t.Fatal(err)
	}
	return cc
}

func (f *credentialTenant) step(d time.Duration) {
	f.clock.SetTime(f.clock.Now().Add(d))
}

func (f *credentialTenant) pass(t *testing.T, cc *lodiav1alpha1.ComponentCredential) ctrl.Result {
	t.Helper()
	result, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func freshCredential(t *testing.T, cc *lodiav1alpha1.ComponentCredential) *lodiav1alpha1.ComponentCredential {
	t.Helper()
	fresh := &lodiav1alpha1.ComponentCredential{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cc), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func expectCredential(t *testing.T, cc *lodiav1alpha1.ComponentCredential, status metav1.ConditionStatus, reason, message string) *metav1.Condition {
	t.Helper()
	fresh := freshCredential(t, cc)
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReady)
	if c == nil || c.Status != status || c.Reason != reason || message != "" && c.Message != message {
		t.Fatalf("Ready is %+v, want %s, %s, %q", c, status, reason, message)
	}
	return c
}

func expectCredentialTold(t *testing.T, cc *lodiav1alpha1.ComponentCredential, status metav1.ConditionStatus, reason, begins string, then ...string) *metav1.Condition {
	t.Helper()
	c := expectCredential(t, cc, status, reason, "")
	rest, told := strings.CutPrefix(c.Message, begins)
	for _, part := range then {
		var found bool
		_, rest, found = strings.Cut(rest, part)
		told = told && found
	}
	if !told {
		t.Fatalf("Ready says %q, want it to begin with %q and to hold %q after that, in this order", c.Message, begins, then)
	}
	return c
}

func credentialSecret(t *testing.T, cc *lodiav1alpha1.ComponentCredential) *corev1.Secret {
	t.Helper()
	s := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cc.Namespace, Name: lodiav1alpha1.ComponentCredentialSecretName(cc.Name)}, s); apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		t.Fatal(err)
	}
	return s
}

func tokenIn(t *testing.T, cc *lodiav1alpha1.ComponentCredential) string {
	t.Helper()
	s := credentialSecret(t, cc)
	if s == nil {
		t.Fatalf("no Secret of %s", cc.Name)
	}
	return string(s.Data[lodiav1alpha1.TokenKey])
}

func userOfToken(t *testing.T, token string) string {
	t.Helper()
	review, err := tenantAdmin.AuthenticationV1().TokenReviews().Create(t.Context(), &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !review.Status.Authenticated {
		return ""
	}
	return review.Status.User.Username
}

func serviceAccountUser(component string) string {
	return "system:serviceaccount:kube-system:lodia-" + component
}

func mayListNodes(t *testing.T, component string) bool {
	t.Helper()
	review, err := tenantAdmin.AuthorizationV1().SubjectAccessReviews().Create(t.Context(), &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		User:               serviceAccountUser(component),
		Groups:             []string{"system:serviceaccounts", "system:serviceaccounts:kube-system"},
		ResourceAttributes: &authorizationv1.ResourceAttributes{Verb: "list", Resource: "nodes"},
	}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return review.Status.Allowed
}

func refuseInTenant(t *testing.T, group, resource string, operation admissionregistrationv1.OperationType, name string, refused func() bool) {
	t.Helper()
	ctx := context.Background()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: strings.ToLower("refuse-" + string(operation) + "-" + strings.ReplaceAll(name, ":", "-"))},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{operation},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{group}, APIVersions: []string{"v1"}, Resources: []string{resource}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "request.name != '" + name + "'"}},
		},
	}
	if _, err := tenantAdmin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, policy, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := tenantAdmin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { allowInTenant(t, policy.Name) })
	waitFor(t, 10*time.Second, refused)
}

func allowInTenant(t *testing.T, policy string) {
	t.Helper()
	ctx := context.Background()
	if err := client.IgnoreNotFound(tenantAdmin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(ctx, policy, metav1.DeleteOptions{})); err != nil {
		t.Error(err)
	}
	if err := client.IgnoreNotFound(tenantAdmin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Delete(ctx, policy, metav1.DeleteOptions{})); err != nil {
		t.Error(err)
	}
}

func bindingRefused(t *testing.T, name string) func() bool {
	return func() bool {
		_, err := tenantAdmin.RbacV1().ClusterRoleBindings().Create(t.Context(), &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "view"},
		}, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil && !apierrors.IsAlreadyExists(err)
	}
}

func TestAComponentCredentialBindsClusterAdminOrNothing(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-levels")
	cc := newCredential(t, f.cp, "levels", "")
	f.pass(t, cc)
	if _, binding := inTenant(t, "levels"); binding {
		t.Fatal("a credential without a spec is bound")
	}
	updateCredential(t, cc, lodiav1alpha1.ComponentAccessClusterAdmin)
	if result := f.pass(t, cc); result.RequeueAfter != 10*time.Minute {
		t.Errorf("an issued credential comes back in %s, want 10m", result.RequeueAfter)
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "Secret dev.levels.kubeconfig holds a token of kube-system/lodia-levels")
	sa, err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Get(t.Context(), "lodia-levels", metav1.GetOptions{})
	if err != nil || sa.Labels[lodiav1alpha1.ManagedByLabel] != lodiav1alpha1.ManagedBy {
		t.Fatalf("the ServiceAccount is %+v, %v", sa, err)
	}
	binding, err := tenantAdmin.RbacV1().ClusterRoleBindings().Get(t.Context(), "lodia:component:levels", metav1.GetOptions{})
	if err != nil || binding.Labels[lodiav1alpha1.ManagedByLabel] != lodiav1alpha1.ManagedBy || binding.RoleRef.Name != "cluster-admin" {
		t.Fatalf("the binding is %+v, %v", binding, err)
	}
	if !mayListNodes(t, "levels") || userOfToken(t, tokenIn(t, cc)) != serviceAccountUser("levels") {
		t.Fatal("the token of a ClusterAdmin credential is no cluster-admin")
	}

	updateCredential(t, cc, "")
	f.pass(t, cc)
	if _, err := tenantAdmin.RbacV1().ClusterRoleBindings().Get(t.Context(), "lodia:component:levels", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the binding of a credential without access stays: %v", err)
	}
	if mayListNodes(t, "levels") {
		t.Fatal("a credential without access lists nodes")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
	taken := freshCredential(t, cc).Generation

	refuseInTenant(t, rbacv1.GroupName, "clusterrolebindings", admissionregistrationv1.Create, "lodia:component:levels", bindingRefused(t, "lodia:component:levels"))
	updateCredential(t, cc, lodiav1alpha1.ComponentAccessClusterAdmin)
	before := tokenIn(t, cc)
	f.step(day + time.Second)
	f.pass(t, cc)
	refused := expectCredentialTold(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"Secret dev.levels.kubeconfig holds a token of kube-system/lodia-levels; ClusterRoleBinding lodia:component:levels is refused by the tenant's API server: ", "refuse-create-lodia-component-levels")
	if refused.ObservedGeneration != taken {
		t.Errorf("Ready describes generation %d under a refused change, want %d", refused.ObservedGeneration, taken)
	}
	if after := tokenIn(t, cc); after == before || userOfToken(t, after) != serviceAccountUser("levels") {
		t.Error("a due token is not renewed while the tenant refuses a change")
	}
	if mayListNodes(t, "levels") {
		t.Error("a refused binding lists nodes")
	}
}

func updateCredential(t *testing.T, cc *lodiav1alpha1.ComponentCredential, access lodiav1alpha1.ComponentAccess) {
	t.Helper()
	fresh := freshCredential(t, cc)
	fresh.Spec = &lodiav1alpha1.ComponentCredentialSpec{Access: access}
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

func TestBothKubeconfigsSignInAsTheComponent(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-signin")
	cc := newCredential(t, f.cp, "signin", "")
	f.pass(t, cc)
	s := credentialSecret(t, cc)
	if keys := slices.Sorted(maps.Keys(s.Data)); !slices.Equal(keys, []string{lodiav1alpha1.CACertKey, lodiav1alpha1.KubeconfigKey, lodiav1alpha1.TokenKey, lodiav1alpha1.ValueKey}) {
		t.Errorf("the Secret has keys %v", keys)
	}
	if !metav1.IsControlledBy(s, f.cp) || s.Labels[lodiav1alpha1.ControlPlaneLabel] != f.cp.Name {
		t.Errorf("the Secret has owners %+v and labels %v", s.OwnerReferences, s.Labels)
	}
	if !bytes.Equal(s.Data[lodiav1alpha1.CACertKey], componentTenant.CAData) {
		t.Error("ca.crt is not the CA bundle's")
	}
	for key, cfg := range kubeconfigsOf(t, s) {
		if want := lodiav1alpha1.APIServerServiceURL(f.cp.Namespace, f.cp.Name); cfg.Host != want {
			t.Errorf("%s names %s, want %s", key, cfg.Host, want)
		}
		cfg.Host = componentTenant.Host
		if got := userOf(t, cfg); got != serviceAccountUser("signin") {
			t.Errorf("%s signs in as %q", key, got)
		}
	}
}

func kubeconfigsOf(t *testing.T, s *corev1.Secret) map[string]*rest.Config {
	t.Helper()
	dir := t.TempDir()
	for key, value := range s.Data {
		if err := os.WriteFile(filepath.Join(dir, key), value, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mounted, err := clientcmd.BuildConfigFromFlags("", filepath.Join(dir, lodiav1alpha1.KubeconfigKey))
	if err != nil {
		t.Fatal(err)
	}
	value, err := clientcmd.RESTConfigFromKubeConfig(s.Data[lodiav1alpha1.ValueKey])
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*rest.Config{lodiav1alpha1.KubeconfigKey: mounted, lodiav1alpha1.ValueKey: value}
}

func TestATokenIsReadBackWholeFromBothKubeconfigs(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-quoted")
	cc := newCredential(t, f.cp, "quoted", "")
	const odd = "~"
	f.proxy.use(f.proxy.rewriting(tokenRequests, func(status map[string]any) { status["token"] = odd }))
	f.pass(t, cc)
	s := credentialSecret(t, cc)
	configs := kubeconfigsOf(t, s)
	if got := configs[lodiav1alpha1.ValueKey].BearerToken; got != odd {
		t.Errorf("value holds the token %q, want %q", got, odd)
	}
	mounted := configs[lodiav1alpha1.KubeconfigKey]
	token, err := transport.NewCachedFileTokenSource(mounted.BearerTokenFile).Token()
	if err != nil {
		t.Fatal(err)
	}
	if token.AccessToken != odd {
		t.Errorf("kubeconfig reads the token %q, want %q", token.AccessToken, odd)
	}
	for key, cfg := range configs {
		ca := cfg.CAData
		if cfg.CAFile != "" {
			if ca, err = os.ReadFile(cfg.CAFile); err != nil {
				t.Fatal(err)
			}
		}
		if cfg.Host != lodiav1alpha1.APIServerServiceURL(f.cp.Namespace, f.cp.Name) || !bytes.Equal(ca, componentTenant.CAData) {
			t.Errorf("%s names %s and a CA of %d bytes", key, cfg.Host, len(ca))
		}
	}
}

func TestATokenIsRenewedAtHalfItsLifeBetweenHalfAnHourAndADay(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		life    time.Duration
		renewal time.Duration
	}{
		{"seven days", 0, day},
		{"an hour's cap", time.Hour, 30 * time.Minute},
		{"two hours' cap", 2 * time.Hour, time.Hour},
		{"a false end", -time.Hour, 30 * time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			component := "life-" + strings.NewReplacer(" ", "-", "'", "").Replace(c.name)
			f := newCredentialTenant(t, "cc-"+component)
			if c.life != 0 {
				f.proxy.use(f.proxy.rewriting(tokenRequests, func(status map[string]any) {
					status["expirationTimestamp"] = f.clock.Now().Add(c.life).UTC().Format(time.RFC3339)
				}))
			}
			cc := newCredential(t, f.cp, component, "")
			if result := f.pass(t, cc); result.RequeueAfter <= 0 || result.RequeueAfter > min(c.renewal, 10*time.Minute) {
				t.Errorf("the pass comes back in %s, want %s at most", result.RequeueAfter, min(c.renewal, 10*time.Minute))
			}
			first := credentialSecret(t, cc)
			f.step(c.renewal - time.Second)
			f.pass(t, cc)
			if credentialSecret(t, cc).ResourceVersion != first.ResourceVersion {
				t.Fatalf("the Secret is written before %s", c.renewal)
			}
			f.step(2 * time.Second)
			f.pass(t, cc)
			if tokenIn(t, cc) == string(first.Data[lodiav1alpha1.TokenKey]) {
				t.Fatalf("the token is kept past %s", c.renewal)
			}
		})
	}
}

func TestATokenOfAnotherKeyIsAskedForAnewAtOnceAndAgainAMinuteLaterWhileASignerIsBehind(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-signing-key")
	cc := newCredential(t, f.cp, "signing-key", "")
	issued, signs := 0, ""
	key := sakeystest.RSAKey(2048)
	f.proxy.use(f.proxy.rewriting(tokenRequests, func(status map[string]any) {
		issued++
		s, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: signs}}, nil)
		if err != nil {
			t.Error(err)
			return
		}
		token, err := s.Sign([]byte(strconv.Itoa(issued)))
		if err != nil {
			t.Error(err)
			return
		}
		if status["token"], err = token.CompactSerialize(); err != nil {
			t.Error(err)
		}
	}), f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = true }))
	for _, c := range []struct {
		name          string
		recorded      string
		signer        string
		after         time.Duration
		issued        int
		again, issues time.Duration
	}{
		{"the first token", "old", "old", 0, 1, 10 * time.Minute, day},
		{"the same key", "old", "old", time.Minute, 1, 10 * time.Minute, 0},
		{"the next key, with a signer behind", "next", "old", time.Minute, 2, time.Minute, time.Minute},
		{"the signer still behind", "next", "old", time.Minute, 3, time.Minute, time.Minute},
		{"the signer has the next key", "next", "next", time.Minute, 4, 10 * time.Minute, day},
		{"a token of the next key", "next", "next", time.Minute, 4, 10 * time.Minute, 0},
	} {
		putBack(t, f.cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-sa-keys", Annotations: map[string]string{"lodia.io/signing-key-id": c.recorded}}, Type: corev1.SecretTypeOpaque})
		signs = c.signer
		f.step(c.after)
		result := f.pass(t, cc)
		if issued != c.issued || result.RequeueAfter != c.again {
			t.Errorf("after %s %d tokens were asked for, and the pass comes back in %s, want %d and %s", c.name, issued, result.RequeueAfter, c.issued, c.again)
		}
		if due := credentialSecret(t, cc).Annotations[lodiav1alpha1.TokenRenewalTimeAnnotation]; c.issues != 0 && due != stampOf(f.clock.Now().Add(c.issues)) {
			t.Errorf("after %s the token is due at %s, want %s", c.name, due, stampOf(f.clock.Now().Add(c.issues)))
		}
		expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
	}
}

func credentialManager(t *testing.T, namespace string, passes *atomic.Int64) {
	t.Helper()
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	options.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	options.ReaderFailOnMissingInformer = true
	mgr, err := ctrl.NewManager(pkiCfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  options,
		Controller:             config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := &pki.ComponentCredentialReconciler{Client: countedPasses{mgr.GetClient(), passes}, Reader: mgr.GetAPIReader(), Secrets: secretcache.New(mgr.GetCache(), mgr.GetAPIReader()), Clock: clock.RealClock{}}
	if err := r.SetupWithManager(mgr, 2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

type countedPasses struct {
	client.Client
	passes *atomic.Int64
}

func (c countedPasses) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		c.passes.Add(1)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func waitForCredential(t *testing.T, cc *lodiav1alpha1.ComponentCredential, status metav1.ConditionStatus, reason string) {
	t.Helper()
	waitFor(t, 10*time.Second, func() bool {
		c := meta.FindStatusCondition(freshCredential(t, cc).Status.Conditions, lodiav1alpha1.ConditionReady)
		return c != nil && c.Status == status && c.Reason == reason
	})
}

func TestACredentialMadeBeforeItsControlPlaneIsIssuedOnceItGivesAccess(t *testing.T) {
	t.Parallel()
	const namespace = "cc-early"
	if err := k8s.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
		t.Fatal(err)
	}
	credentialManager(t, namespace, new(atomic.Int64))
	cc := &lodiav1alpha1.ComponentCredential{ObjectMeta: metav1.ObjectMeta{Name: "dev.early", Namespace: namespace}, Spec: &lodiav1alpha1.ComponentCredentialSpec{Access: lodiav1alpha1.ComponentAccessClusterAdmin}}
	if err := k8s.Create(t.Context(), cc); err != nil {
		t.Fatal(err)
	}
	waitForCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
	f := &credentialTenant{cp: controlPlane(t, namespace), proxy: proxyTenant(t)}
	f.writeInputs(t)
	waitForCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	setAccessReady(t, f.cp, metav1.ConditionTrue, f.cp.Generation)
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestACredentialThatOutlivesItsControlPlaneIsIssuedOnceTheNextGivesAccess(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-outlives")
	credentialManager(t, f.cp.Namespace, new(atomic.Int64))
	cc := newCredential(t, f.cp, "outlives", "")
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	f.deleteControlPlane(t)
	if err := k8s.Delete(t.Context(), credentialSecret(t, cc)); err != nil {
		t.Fatal(err)
	}
	waitForCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
	f.cp = controlPlane(t, f.cp.Namespace)
	f.writeInputs(t)
	waitForCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	setAccessReady(t, f.cp, metav1.ConditionTrue, f.cp.Generation)
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestTheReleaseWakesACopysCredentialAndItsAccessIssuesIt(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-release", func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "prod-1"}, Release: lodiav1alpha1.RestorePending}
	})
	setAccessReady(t, f.cp, metav1.ConditionFalse, f.cp.Generation)
	f.restored(t)
	credentialManager(t, f.cp.Namespace, new(atomic.Int64))
	cc := newCredential(t, f.cp, "release", "")
	waitForCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonAwaitingRelease)
	f.release(t)
	waitForCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	setAccessReady(t, f.cp, metav1.ConditionTrue, f.cp.Generation)
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestAComponentIsGivenAChangedBundleOfTheClusterCAAtOnce(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-bundle")
	credentialManager(t, f.cp.Namespace, new(atomic.Int64))
	cc := newCredential(t, f.cp, "bundle", "")
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	bundle := slices.Concat(componentTenant.CAData, mustPEM(t, newCA(t, "cluster-ca@2", time.Now(), day)))
	putBack(t, f.cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-ca-bundle"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: bundle}})
	waitFor(t, 10*time.Second, func() bool { return bytes.Equal(credentialSecret(t, cc).Data[lodiav1alpha1.CACertKey], bundle) })
}

func TestAComponentIsGivenATokenOfTheNextKeyOnceItSigns(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-next-key")
	credentialManager(t, f.cp.Namespace, new(atomic.Int64))
	cc := newCredential(t, f.cp, "next-key", "")
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	first := tokenIn(t, cc)
	putBack(t, f.cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-sa-keys", Annotations: map[string]string{"lodia.io/signing-key-id": "next"}}, Type: corev1.SecretTypeOpaque})
	waitFor(t, 10*time.Second, func() bool { return tokenIn(t, cc) != first })
}

func TestACredentialMadeAfterAccessIsIssuedByItsFirstPass(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-after")
	passes := new(atomic.Int64)
	credentialManager(t, f.cp.Namespace, passes)
	cc := newCredential(t, f.cp, "after", "")
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	if n := passes.Load(); n != 1 {
		t.Errorf("the credential was issued after %d passes, want 1", n)
	}
}

func (f *credentialTenant) alternateAccess(t *testing.T, each func(ready bool)) (stop func()) {
	t.Helper()
	stopped := make(chan struct{})
	alternated := make(chan struct{})
	go func() {
		defer close(alternated)
		for i := 0; ; i++ {
			select {
			case <-stopped:
				return
			case <-time.After(100 * time.Millisecond):
			}
			ready := i%2 == 1
			each(ready)
			status := metav1.ConditionFalse
			if ready {
				status = metav1.ConditionTrue
			}
			setAccessReady(t, f.cp, status, f.cp.Generation)
		}
	}()
	return func() {
		close(stopped)
		<-alternated
	}
}

func TestAnAlternatingTenantWakesNoPass(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-alternating")
	passes := new(atomic.Int64)
	credentialManager(t, f.cp.Namespace, passes)
	cc := newCredential(t, f.cp, "alternating", "")
	waitForCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	passesBefore, requestsBefore := passes.Load(), f.proxy.requests.Load()

	stop := f.alternateAccess(t, func(ready bool) { f.proxy.silent.Store(!ready) })
	time.Sleep(time.Second)
	updateCredential(t, cc, lodiav1alpha1.ComponentAccessClusterAdmin)
	time.Sleep(2 * time.Second)
	stop()
	f.proxy.silent.Store(false)
	if n := passes.Load() - passesBefore; n != 1 {
		t.Errorf("a tenant that alternates its answers and AccessReady for 3 s, with one change of the credential, brought %d passes, want 1", n)
	}
	if n := f.proxy.requests.Load() - requestsBefore; n > 4 {
		t.Errorf("a tenant that alternates got %d requests, more than one pass sends", n)
	}
}

func TestAnAlternatingTenantWakesNoPassBeforeAFirstToken(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, reason string
		change       func(*lodiav1alpha1.ControlPlaneSpec)
	}{
		{"silent", lodiav1alpha1.ReasonWaitingForAccess, func(*lodiav1alpha1.ControlPlaneSpec) {}},
		{"unreleased", lodiav1alpha1.ReasonAwaitingRelease, func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "prod-1"}, Release: lodiav1alpha1.RestorePending}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCredentialTenant(t, "cc-alternating-"+c.name, c.change)
			f.proxy.silent.Store(true)
			passes := new(atomic.Int64)
			credentialManager(t, f.cp.Namespace, passes)
			cc := newCredential(t, f.cp, c.name, "")
			waitForCredential(t, cc, metav1.ConditionFalse, c.reason)
			passesBefore := passes.Load()
			stop := f.alternateAccess(t, func(bool) {})
			time.Sleep(2 * time.Second)
			stop()
			if n := passes.Load() - passesBefore; n != 0 {
				t.Errorf("a tenant that alternates AccessReady for 2 s brought %d passes, want none", n)
			}
		})
	}
}

func TestAReviewThatRefusesEveryTokenCostsOneTokenAPass(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-no-review")
	f.proxy.use(f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = false }))
	cc := newCredential(t, f.cp, "no-review", "")
	seen := map[string]bool{}
	for range 3 {
		if result := f.pass(t, cc); result.RequeueAfter != 10*time.Minute {
			t.Fatalf("a pass that wrote a token comes back in %s, want 10m", result.RequeueAfter)
		}
		seen[tokenIn(t, cc)] = true
		f.step(10 * time.Minute)
	}
	if len(seen) != 3 {
		t.Errorf("three passes wrote %d tokens, want one each", len(seen))
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
}

func TestATokenOrAnAnswerThatLodiaCannotCarryIsRefused(t *testing.T) {
	t.Parallel()
	const uncarried = " holds a token with a character that a bearer token cannot carry"
	for _, c := range []struct {
		name    string
		token   any
		refused string
	}{
		{"empty", "", "the tenant's answer to a token of kube-system/lodia-empty holds an empty token"},
		{"over", strings.Repeat("a", 16<<10+1), "the tenant's answer to a token of kube-system/lodia-over holds a token of more than 16384 bytes"},
		{"control", "a\u0080b", "the tenant's answer to a token of kube-system/lodia-control" + uncarried},
		{"nel", "a\u0085b", "the tenant's answer to a token of kube-system/lodia-nel" + uncarried},
		{"space", "a b", "the tenant's answer to a token of kube-system/lodia-space" + uncarried},
		{"long", strings.Repeat("a", 8<<20), "the tenant's answer to a token of kube-system/lodia-long is longer than 8388608 bytes"},
		{"unreadable", 42, "Lodia cannot read the tenant's answer to a token of kube-system/lodia-unreadable: read the response: status.token is not a string"},
		{"most", strings.Repeat("a", 16<<10), ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCredentialTenant(t, "cc-token-"+c.name)
			f.proxy.use(f.proxy.rewriting(tokenRequests, func(status map[string]any) { status["token"] = c.token }))
			cc := newCredential(t, f.cp, c.name, "")
			result := f.pass(t, cc)
			if c.refused == "" {
				expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
				if tokenIn(t, cc) != c.token {
					t.Error("a token of 16 KiB is not stored")
				}
				return
			}
			expectCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused,
				"Secret dev."+c.name+".kubeconfig holds no working token of kube-system/lodia-"+c.name+"; "+c.refused)
			if credentialSecret(t, cc) != nil || result.RequeueAfter != time.Minute {
				t.Errorf("a refused token is stored, or the pass comes back in %s", result.RequeueAfter)
			}
		})
	}
}

func TestATokenReviewLodiaCannotReadKeepsNoToken(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-review-unreadable")
	cc := newCredential(t, f.cp, "review-unreadable", "")
	f.pass(t, cc)
	old := tokenIn(t, cc)
	f.proxy.use(f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = "yes" }))
	f.pass(t, cc)
	if tokenIn(t, cc) == old {
		t.Error("a token whose review Lodia cannot read is kept")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"Secret dev.review-unreadable.kubeconfig holds a token of kube-system/lodia-review-unreadable; Lodia cannot read the tenant's answer to the TokenReview: read the response: status.authenticated is not a boolean")
}

func TestWhatAWebhookSaysOfATokenReviewStaysOutOfTheMessage(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-review-echoed")
	cc := newCredential(t, f.cp, "review-echoed", "")
	f.pass(t, cc)
	echo := `admission webhook "echo.example.com" denied the request: ` + tokenIn(t, cc)
	f.proxy.use(func(w http.ResponseWriter, r *http.Request) bool {
		if !tokenReviews(r) {
			return false
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(metav1.Status{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
			Status:   metav1.StatusFailure, Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: echo,
		})
		return true
	})
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		`Secret dev.review-echoed.kubeconfig holds a token of kube-system/lodia-review-echoed; the TokenReview is refused by the tenant's API server: admission webhook "echo.example.com" denied the request`)
}

func TestATokenThatNoLongerWorksIsReplacedAtOnce(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-replaced")
	cc := newCredential(t, f.cp, "replaced", "")
	f.pass(t, cc)

	foreign := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: f.cp.Namespace}}
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	signedElsewhere := &authenticationv1.TokenRequest{}
	if err := k8s.SubResource("token").Create(t.Context(), foreign, signedElsewhere); err != nil {
		t.Fatal(err)
	}
	s := credentialSecret(t, cc)
	s.Data[lodiav1alpha1.TokenKey] = []byte(signedElsewhere.Status.Token)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	f.pass(t, cc)
	if token := tokenIn(t, cc); token == signedElsewhere.Status.Token || userOfToken(t, token) != serviceAccountUser("replaced") {
		t.Fatal("a token of other signing keys is kept")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")

	if err := k8s.Delete(t.Context(), credentialSecret(t, cc)); err != nil {
		t.Fatal(err)
	}
	f.pass(t, cc)
	if userOfToken(t, tokenIn(t, cc)) != serviceAccountUser("replaced") {
		t.Fatal("a lost Secret is not written again")
	}
}

func TestATokenOfADeletedServiceAccountIsReplacedOnceTheAPIServersCacheRunsOut(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-sa-deleted")
	cc := newCredential(t, f.cp, "sa-deleted", "")
	f.pass(t, cc)
	old := tokenIn(t, cc)
	if userOfToken(t, old) != serviceAccountUser("sa-deleted") {
		t.Fatal("the token does not work")
	}
	if err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Delete(t.Context(), "lodia-sa-deleted", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(11 * time.Second)
	f.pass(t, cc)
	if token := tokenIn(t, cc); token == old || userOfToken(t, token) != serviceAccountUser("sa-deleted") {
		t.Fatal("the token of a deleted ServiceAccount is kept")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
}

func TestAPauseNeitherStopsNorHoldsACredential(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-paused")
	accessAt := f.cp.Generation
	fresh := freshControlPlane(t, f.cp)
	fresh.Spec.Paused = new(true)
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.Generation == accessAt {
		t.Fatal("the pause took no new generation")
	}
	cc := newCredential(t, f.cp, "paused", "")
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
	first := tokenIn(t, cc)

	setAccessReady(t, f.cp, metav1.ConditionFalse, fresh.Generation)
	f.step(day + time.Second)
	f.pass(t, cc)
	if tokenIn(t, cc) == first {
		t.Error("a due token is not renewed under a pause with AccessReady False")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
}

func (f *credentialTenant) deleteControlPlane(t *testing.T) {
	t.Helper()
	for _, name := range []string{lodiav1alpha1.LodiaKubeconfigSecret.Name(f.cp.Name), lodiav1alpha1.CABundleSecret.Name(f.cp.Name)} {
		if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.cp.Namespace}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := k8s.Delete(t.Context(), f.cp); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		return apierrors.IsNotFound(k8s.Get(t.Context(), client.ObjectKeyFromObject(f.cp), &lodiav1alpha1.ControlPlane{}))
	})
}

func (f *credentialTenant) replaceControlPlane(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	old := f.cp
	f.deleteControlPlane(t)
	f.cp = controlPlane(t, old.Namespace)
	f.writeInputs(t)
	setAccessReady(t, f.cp, metav1.ConditionTrue, f.cp.Generation)
	return old
}

type predecessors struct {
	client.Reader
}

func (r predecessors) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)
	owners := obj.GetOwnerReferences()
	for i := range owners {
		owners[i].UID = "predecessor"
	}
	obj.SetOwnerReferences(owners)
	return err
}

func TestACredentialIsIssuedWhileTheCopiesOfItsInputsAreAPredecessors(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-predecessor")
	f.r.Secrets = predecessors{Reader: pkiReader}
	cc := newCredential(t, f.cp, "predecessor", "")
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
}

func TestAControlPlaneMadeAgainUnderItsNameGetsNoTokenOfTheOldOne(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-successor")
	cc := newCredential(t, f.cp, "successor", "")
	f.pass(t, cc)
	old := tokenIn(t, cc)
	predecessor := f.replaceControlPlane(t)
	requests := f.proxy.requests.Load()
	if result := f.pass(t, cc); result.RequeueAfter != time.Minute {
		t.Errorf("a pass over another's Secret comes back in %s, want 1m", result.RequeueAfter)
	}
	expectCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
		"Secret dev.successor.kubeconfig holds no working token of kube-system/lodia-successor; Secret dev.successor.kubeconfig is controlled by ControlPlane dev (UID "+string(predecessor.UID)+")")
	if f.proxy.requests.Load() != requests || tokenIn(t, cc) != old {
		t.Fatal("a pass over another's Secret reached the tenant or wrote the Secret")
	}
	if err := k8s.Delete(t.Context(), credentialSecret(t, cc)); err != nil {
		t.Fatal(err)
	}
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
	if s := credentialSecret(t, cc); !metav1.IsControlledBy(s, f.cp) || string(s.Data[lodiav1alpha1.TokenKey]) == old {
		t.Error("the new ControlPlane's Secret holds the old token, or is not its own")
	}
}

func TestASecretLostWhileTheTenantIsSilentLeavesReadyFalse(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-lost-silent")
	cc := newCredential(t, f.cp, "lost-silent", "")
	f.pass(t, cc)
	f.proxy.silent.Store(true)
	if err := k8s.Delete(t.Context(), credentialSecret(t, cc)); err != nil {
		t.Fatal(err)
	}
	if result := f.pass(t, cc); result.RequeueAfter != time.Minute {
		t.Errorf("a pass the tenant did not answer comes back in %s, want 1m", result.RequeueAfter)
	}
	expectCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess,
		"Secret dev.lost-silent.kubeconfig holds no working token of kube-system/lodia-lost-silent; the request to the tenant's API server for ServiceAccount kube-system/lodia-lost-silent failed: the connection was closed")
}

func TestARenewalThatFailsIsAskedAgainInAMinute(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-renewal-failed")
	cc := newCredential(t, f.cp, "renewal-failed", "")
	f.pass(t, cc)
	old := tokenIn(t, cc)
	f.step(day + time.Second)
	f.proxy.use(failing(tokenRequests, http.StatusServiceUnavailable))
	if result := f.pass(t, cc); result.RequeueAfter != time.Minute {
		t.Fatalf("a renewal that failed comes back in %s, want 1m", result.RequeueAfter)
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonWaitingForAccess, "")
	f.proxy.plain()
	f.step(time.Minute)
	f.pass(t, cc)
	if tokenIn(t, cc) == old {
		t.Error("a renewal that failed is not asked again")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")

	f.proxy.use(f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = false }), failing(tokenRequests, http.StatusServiceUnavailable))
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess,
		"Secret dev.renewal-failed.kubeconfig holds no working token of kube-system/lodia-renewal-failed; the request to the tenant's API server for a token of kube-system/lodia-renewal-failed failed: HTTP status 503 without a Status that Lodia can read")
}

func TestASecretNobodyControlsIsAdoptedOnceItsTokenIsReviewed(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-adopted")
	sa, err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Create(t.Context(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "lodia-adopted"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	issued, err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).CreateToken(t.Context(), sa.Name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, token string
		kept        bool
	}{
		{"working", issued.Status.Token, true},
		{"dead", "not-a-token", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cc := newCredential(t, f.cp, "adopted", "")
			t.Cleanup(func() { deleteCredential(t, f, cc) })
			if err := k8s.Create(t.Context(), &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.ComponentCredentialSecretName(cc.Name), Namespace: cc.Namespace, Annotations: map[string]string{
					lodiav1alpha1.TokenRenewalTimeAnnotation: f.clock.Now().Add(time.Hour).UTC().Format(time.RFC3339),
				}},
				Data: map[string][]byte{lodiav1alpha1.TokenKey: []byte(c.token)},
			}); err != nil {
				t.Fatal(err)
			}
			f.pass(t, cc)
			expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
			s := credentialSecret(t, cc)
			if !metav1.IsControlledBy(s, f.cp) || s.Data[lodiav1alpha1.ValueKey] == nil {
				t.Fatalf("the Secret is not adopted: %+v", s.ObjectMeta)
			}
			if kept := string(s.Data[lodiav1alpha1.TokenKey]) == c.token; kept != c.kept {
				t.Errorf("the token is kept: %t, want %t", kept, c.kept)
			}
		})
	}
}

func deleteCredential(t *testing.T, f *credentialTenant, cc *lodiav1alpha1.ComponentCredential) {
	t.Helper()
	if err := client.IgnoreNotFound(k8s.Delete(context.Background(), cc)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		if _, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)}); err != nil {
			return false
		}
		return apierrors.IsNotFound(k8s.Get(context.Background(), client.ObjectKeyFromObject(cc), &lodiav1alpha1.ComponentCredential{}))
	})
}

type staleSecret struct {
	client.Reader
	secret *corev1.Secret
}

func (r staleSecret) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if s, ok := obj.(*corev1.Secret); ok && key == client.ObjectKeyFromObject(r.secret) {
		r.secret.DeepCopyInto(s)
		return nil
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestACredentialWhoseWriteConflictsComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-overtaken")
	server := k8s.(client.WithWatch)
	for overtaken, c := range map[string]client.Client{
		"status": testenv.Overtaken(server),
		"finalizer": interceptor.NewClient(server, interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*lodiav1alpha1.ComponentCredential); ok {
					return apierrors.NewConflict(schema.GroupResource{}, obj.GetName(), errors.New("injected: the object changed"))
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}),
	} {
		cc := newCredential(t, f.cp, overtaken, "")
		f.r.Client = c
		if result := f.pass(t, cc); result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
			t.Errorf("a pass whose write of the %s conflicts returned %+v, want a requeue after %s", overtaken, result, consistency.Stale)
		}
	}
}

func TestReadyQuotesWhatStopsAWriteOfACredential(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-stopped")
	cc, orphan := newCredential(t, f.cp, "stopped", ""), newCredential(t, f.cp, "orphan", "")
	f.pass(t, orphan)
	server := k8s.(client.WithWatch)
	ofCredentials := func(err error) client.Client {
		return interceptor.NewClient(server, interceptor.Funcs{
			Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				return err
			},
		})
	}
	ofSecrets := func(err error) client.Client {
		return interceptor.NewClient(server, interceptor.Funcs{
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return err },
			Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				return err
			},
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return err },
		})
	}
	down := apierrors.NewInternalError(errors.New("injected: no key"))
	refused := apierrors.NewForbidden(corev1.Resource("secrets"), "dev.stopped.kubeconfig", errors.New("injected: over the quota"))
	denied := apierrors.NewConflict(schema.GroupResource{}, cc.Name, nil)
	denied.ErrStatus.Message = `admission webhook "probe.lodia.io" denied the request: injected`
	const (
		none   = "Secret dev.stopped.kubeconfig holds no working token of kube-system/lodia-stopped"
		holds  = "Secret dev.stopped.kubeconfig holds a token of kube-system/lodia-stopped"
		failed = "; the next step failed and is tried again: "
	)
	stops := func(t *testing.T, cc *lodiav1alpha1.ComponentCredential, c client.Client, err error, status metav1.ConditionStatus, reason, message string) {
		t.Helper()
		f.r.Client = c
		if _, got := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cc)}); !errors.Is(got, err) {
			t.Errorf("the pass returned %v, want %v", got, err)
		}
		f.r.Client = pkiClient
		expectCredential(t, cc, status, reason, message+err.Error())
	}

	finalizers := "write the finalizers of ComponentCredential dev.stopped: "
	stops(t, cc, ofCredentials(down), down, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, none+failed+finalizers)
	stops(t, cc, ofCredentials(denied), denied, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, none+failed+finalizers)
	stops(t, cc, ofCredentials(down), down, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, none+failed+finalizers)
	stops(t, cc, ofSecrets(refused), refused, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, none+failed+"create Secret dev.stopped.kubeconfig: ")
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, holds)

	f.step(day + time.Second)
	stops(t, cc, ofSecrets(down), down, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, holds+failed+"apply Secret dev.stopped.kubeconfig: ")
	f.proxy.use(f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = false }))
	stops(t, cc, ofSecrets(down), down, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, none+failed+"apply Secret dev.stopped.kubeconfig: ")
	f.proxy.plain()
	stops(t, cc, ofSecrets(refused), refused, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, holds+failed+"apply Secret dev.stopped.kubeconfig: ")
	if err := k8s.Delete(t.Context(), cc); err != nil {
		t.Fatal(err)
	}
	stops(t, cc, ofSecrets(refused), refused, metav1.ConditionTrue, lodiav1alpha1.ReasonDeleting, holds+failed+"delete Secret dev.stopped.kubeconfig: ")

	if err := k8s.Delete(t.Context(), f.cp); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		return apierrors.IsNotFound(k8s.Get(t.Context(), client.ObjectKeyFromObject(f.cp), &lodiav1alpha1.ControlPlane{}))
	})
	stops(t, cc, ofCredentials(denied), denied, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, none+failed+finalizers)
	stops(t, orphan, ofCredentials(denied), denied, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound,
		"Secret dev.orphan.kubeconfig holds no working token of kube-system/lodia-orphan; no ControlPlane dev in this namespace"+failed+"write the finalizers of ComponentCredential dev.orphan: ")
}

func TestAStaleReadPutsNoOlderTokenBack(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-stale")
	cc := newCredential(t, f.cp, "stale", "")
	f.pass(t, cc)
	stale := credentialSecret(t, cc)
	f.proxy.use(f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = false }))
	f.pass(t, cc)
	f.proxy.plain()
	newer := tokenIn(t, cc)
	if newer == string(stale.Data[lodiav1alpha1.TokenKey]) {
		t.Fatal("no newer token")
	}
	bundle := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: f.cp.Namespace, Name: lodiav1alpha1.CABundleSecret.Name(f.cp.Name)}, bundle); err != nil {
		t.Fatal(err)
	}
	bundle.Data[lodiav1alpha1.CACertKey] = append(bundle.Data[lodiav1alpha1.CACertKey], '\n')
	if err := k8s.Update(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	f.r.Reader = staleSecret{Reader: pkiReader, secret: stale}
	if result := f.pass(t, cc); result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Errorf("a pass from a stale read of the Secret returned %+v, want a requeue after %s", result, consistency.Stale)
	}
	if tokenIn(t, cc) != newer {
		t.Error("a stale read put an older token back")
	}
	f.r.Reader = pkiReader
	f.pass(t, cc)
	if s := credentialSecret(t, cc); string(s.Data[lodiav1alpha1.TokenKey]) != newer || !bytes.Equal(s.Data[lodiav1alpha1.CACertKey], bundle.Data[lodiav1alpha1.CACertKey]) {
		t.Error("a new CA bundle is not written beside the token")
	}
}

type staleCredential struct {
	client.Client
	cc *lodiav1alpha1.ComponentCredential
}

func (c staleCredential) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if cc, ok := obj.(*lodiav1alpha1.ComponentCredential); ok && key == client.ObjectKeyFromObject(c.cc) {
		c.cc.DeepCopyInto(cc)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestAPassOnACacheThatLagsItsLastStatusWriteStillWrites(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-status-lag")
	cc := newCredential(t, f.cp, "status-lag", "")
	f.pass(t, cc)
	stale := freshCredential(t, cc)
	f.proxy.use(f.proxy.rewriting(tokenReviews, func(status map[string]any) { status["authenticated"] = false }), failing(tokenRequests, http.StatusServiceUnavailable))
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "")
	f.proxy.plain()
	updateCredential(t, cc, lodiav1alpha1.ComponentAccessClusterAdmin)
	f.r.Client = staleCredential{Client: pkiClient, cc: stale}
	f.pass(t, cc)
	if c := expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, ""); c.ObservedGeneration != stale.Generation {
		t.Errorf("a pass on generation %d reports generation %d", stale.Generation, c.ObservedGeneration)
	}
}

func TestAPassOnACopyOfACredentialThatIsGoneOrMadeAgainWritesNoStatus(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-copy")
	cc := &lodiav1alpha1.ComponentCredential{ObjectMeta: metav1.ObjectMeta{Name: "none.copy", Namespace: f.cp.Namespace}}
	if err := k8s.Create(t.Context(), cc); err != nil {
		t.Fatal(err)
	}
	f.pass(t, cc)
	stale := freshCredential(t, cc)
	if err := k8s.Delete(t.Context(), cc); err != nil {
		t.Fatal(err)
	}
	f.r.Client = staleCredential{Client: pkiClient, cc: stale}
	f.pass(t, cc)
	again := &lodiav1alpha1.ComponentCredential{ObjectMeta: metav1.ObjectMeta{Name: cc.Name, Namespace: cc.Namespace}}
	if err := k8s.Create(t.Context(), again); err != nil {
		t.Fatal(err)
	}
	f.pass(t, cc)
	if conditions := freshCredential(t, again).Status.Conditions; len(conditions) != 0 {
		t.Errorf("a pass on a copy of a credential made again wrote %+v onto the new one", conditions)
	}
}

func TestReadyStaysTrueWhileTheTenantRefusesOrIsSilent(t *testing.T) {
	f := newCredentialTenant(t, "cc-held")
	cc := newCredential(t, f.cp, "held", "")
	f.pass(t, cc)
	token := tokenIn(t, cc)
	for _, c := range []struct {
		name, reason, message string
		then                  []string
		set, unset            func(t *testing.T)
	}{
		{
			name: "a refusal", reason: lodiav1alpha1.ReasonRefused,
			message: "ServiceAccount kube-system/lodia-held is refused by the tenant's API server: ", then: []string{"refuse-update-lodia-held"},
			set: func(t *testing.T) {
				refuseInTenant(t, "", "serviceaccounts", admissionregistrationv1.Update, "lodia-held", func() bool {
					sa, err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Get(t.Context(), "lodia-held", metav1.GetOptions{})
					if err != nil {
						return false
					}
					_, err = tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Update(t.Context(), sa, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
					return err != nil
				})
			},
			unset: func(t *testing.T) { allowInTenant(t, "refuse-update-lodia-held") },
		},
		{
			name: "a silent tenant", reason: lodiav1alpha1.ReasonWaitingForAccess,
			message: "the request to the tenant's API server for ServiceAccount kube-system/lodia-held failed: the connection was closed",
			set:     func(*testing.T) { f.proxy.silent.Store(true) },
			unset:   func(*testing.T) { f.proxy.silent.Store(false) },
		},
		{
			name: "lodia:operator unbound", reason: lodiav1alpha1.ReasonRefused,
			message: "ServiceAccount kube-system/lodia-held is refused by the tenant's API server: ",
			then: []string{
				` cannot patch resource "serviceaccounts" `, "; ClusterRoleBinding lodia:component:held is refused by the tenant's API server: ",
				"; the TokenReview is refused by the tenant's API server: ", "; a token of kube-system/lodia-held is refused by the tenant's API server: ",
			},
			set: func(t *testing.T) {
				if err := tenantAdmin.RbacV1().ClusterRoleBindings().Delete(t.Context(), "lodia:operator", metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { bindOperatorAgain(t) })
				waitFor(t, 10*time.Second, func() bool {
					return f.proxy.status(t, "/api/v1/namespaces/kube-system/serviceaccounts") == http.StatusForbidden
				})
			},
			unset: bindOperatorAgain,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.set(t)
			f.pass(t, cc)
			expectCredentialTold(t, cc, metav1.ConditionTrue, c.reason, "Secret dev.held.kubeconfig holds a token of kube-system/lodia-held; "+c.message, c.then...)
			if tokenIn(t, cc) != token {
				t.Error("the token changed")
			}
			c.unset(t)
			waitFor(t, 10*time.Second, func() bool {
				f.pass(t, cc)
				c := meta.FindStatusCondition(freshCredential(t, cc).Status.Conditions, lodiav1alpha1.ConditionReady)
				return c.Reason == lodiav1alpha1.ReasonIssued
			})
		})
	}
}

func bindOperatorAgain(t *testing.T) {
	t.Helper()
	if _, err := tenantAdmin.RbacV1().ClusterRoleBindings().Create(context.Background(), operatorBinding(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
}

func (p *tenantProxy) status(t *testing.T, path string) int {
	t.Helper()
	resp, err := p.Client().Get(p.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func deleteAndPass(t *testing.T, f *credentialTenant, cc *lodiav1alpha1.ComponentCredential) ctrl.Result {
	t.Helper()
	if err := k8s.Delete(t.Context(), cc); err != nil {
		t.Fatal(err)
	}
	return f.pass(t, cc)
}

func gone(t *testing.T, cc *lodiav1alpha1.ComponentCredential) bool {
	t.Helper()
	err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cc), &lodiav1alpha1.ComponentCredential{})
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return err != nil
}

func expectNoWorkingToken(t *testing.T, token string) {
	t.Helper()
	waitFor(t, 20*time.Second, func() bool { return userOfToken(t, token) == "" })
}

func inTenant(t *testing.T, component string) (serviceAccount, binding bool) {
	t.Helper()
	_, err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Get(t.Context(), "lodia-"+component, metav1.GetOptions{})
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	serviceAccount = err == nil
	_, err = tenantAdmin.RbacV1().ClusterRoleBindings().Get(t.Context(), "lodia:component:"+component, metav1.GetOptions{})
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return serviceAccount, err == nil
}

func TestDeletionEndsTheTokenBeforeTheObjectGoes(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-deleted")
	cc := newCredential(t, f.cp, "deleted", lodiav1alpha1.ComponentAccessClusterAdmin)
	f.pass(t, cc)
	token := tokenIn(t, cc)
	deleteAndPass(t, f, cc)
	if !gone(t, cc) || credentialSecret(t, cc) != nil {
		t.Fatal("the deleted credential or its Secret stays")
	}
	if sa, binding := inTenant(t, "deleted"); sa || binding {
		t.Fatalf("the tenant keeps the ServiceAccount: %t, the binding: %t", sa, binding)
	}
	expectNoWorkingToken(t, token)
}

func TestARefusedDeletionOfTheBindingStillEndsTheToken(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-delete-refused")
	cc := newCredential(t, f.cp, "delete-refused", lodiav1alpha1.ComponentAccessClusterAdmin)
	f.pass(t, cc)
	token := tokenIn(t, cc)
	refuseInTenant(t, rbacv1.GroupName, "clusterrolebindings", admissionregistrationv1.Delete, "lodia:component:delete-refused", func() bool {
		err := tenantAdmin.RbacV1().ClusterRoleBindings().Delete(t.Context(), "lodia:component:delete-refused", metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil
	})
	if result := deleteAndPass(t, f, cc); result.RequeueAfter != time.Minute {
		t.Errorf("a deletion the tenant refused comes back in %s, want 1m", result.RequeueAfter)
	}
	expectCredentialTold(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonDeleting,
		"Secret dev.delete-refused.kubeconfig holds a token of kube-system/lodia-delete-refused; ClusterRoleBinding lodia:component:delete-refused is refused by the tenant's API server: ", "refuse-delete-lodia-component-delete-refused")
	if gone(t, cc) || credentialSecret(t, cc) == nil {
		t.Fatal("a deletion the tenant refused let the object or its Secret go")
	}
	if sa, _ := inTenant(t, "delete-refused"); sa {
		t.Fatal("the ServiceAccount stays")
	}
	expectNoWorkingToken(t, token)
	allowInTenant(t, "refuse-delete-lodia-component-delete-refused")
	waitFor(t, 10*time.Second, func() bool {
		f.pass(t, cc)
		return gone(t, cc)
	})
}

func TestADeletionLeavesAnotherControlPlanesSecretAlone(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-delete-elsewhere")
	cc := newCredential(t, f.cp, "delete-elsewhere", "")
	f.pass(t, cc)
	f.replaceControlPlane(t)
	deleteAndPass(t, f, cc)
	if !gone(t, cc) || credentialSecret(t, cc) == nil {
		t.Fatal("the deletion kept the object, or deleted another's Secret")
	}
	if sa, _ := inTenant(t, "delete-elsewhere"); sa {
		t.Fatal("the ServiceAccount stays")
	}
}

func TestACredentialUnderAControlPlaneBeingDeletedIsRenewedAndEnded(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-delete-going")
	cc := newCredential(t, f.cp, "delete-going", "")
	f.pass(t, cc)
	fresh := freshControlPlane(t, f.cp)
	fresh.Finalizers = append(fresh.Finalizers, "test.lodia.io/keep")
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		fresh := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(f.cp), fresh); err != nil {
			t.Error(err)
			return
		}
		fresh.Finalizers = nil
		if err := k8s.Update(context.Background(), fresh); err != nil {
			t.Error(err)
		}
	})
	if err := k8s.Delete(t.Context(), f.cp); err != nil {
		t.Fatal(err)
	}
	first := tokenIn(t, cc)
	f.step(day + time.Second)
	f.pass(t, cc)
	if tokenIn(t, cc) == first {
		t.Error("a due token is not renewed under a ControlPlane being deleted")
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")
	deleteAndPass(t, f, cc)
	if sa, _ := inTenant(t, "delete-going"); sa || !gone(t, cc) {
		t.Fatalf("the ServiceAccount stays: %t, or the object", sa)
	}
}

func TestADeletionWaitsForAWayToTheTenant(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-delete-no-way")
	cc := newCredential(t, f.cp, "delete-no-way", "")
	f.pass(t, cc)
	kubeconfig := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(f.cp.Name), Namespace: f.cp.Namespace}}
	if err := k8s.Delete(t.Context(), kubeconfig); err != nil {
		t.Fatal(err)
	}
	if result := deleteAndPass(t, f, cc); result.RequeueAfter != time.Minute {
		t.Errorf("a deletion that waits comes back in %s, want 1m", result.RequeueAfter)
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonDeleting,
		"Secret dev.delete-no-way.kubeconfig holds a token of kube-system/lodia-delete-no-way; waiting for Lodia's kubeconfig, Secret dev-lodia-kubeconfig, to reach the tenant")
	if sa, _ := inTenant(t, "delete-no-way"); !sa || gone(t, cc) {
		t.Fatal("a deletion without a way to the tenant let the object go")
	}
	writeOwnedSecret(t, f.cp, kubeconfig.Name, map[string][]byte{lodiav1alpha1.KubeconfigKey: f.proxy.kubeconfig(t)})
	f.pass(t, cc)
	if sa, _ := inTenant(t, "delete-no-way"); sa || !gone(t, cc) {
		t.Fatal("the deletion did not end once the tenant could be reached")
	}
}

func TestInputsAnotherControlPlaneControlsAreNotUsed(t *testing.T) {
	t.Parallel()
	kubeconfig, bundle := lodiav1alpha1.LodiaKubeconfigSecret.Name("dev"), lodiav1alpha1.CABundleSecret.Name("dev")
	for _, input := range []string{kubeconfig, bundle} {
		t.Run(input, func(t *testing.T) {
			f := newCredentialTenant(t, "cc-elsewhere-"+input)
			cc := newCredential(t, f.cp, "elsewhere", "")
			f.pass(t, cc)
			s := &corev1.Secret{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: f.cp.Namespace, Name: input}, s); err != nil {
				t.Fatal(err)
			}
			s.OwnerReferences = []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: f.cp.Name, UID: "another", Controller: new(true)}}
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			requests := f.proxy.requests.Load()
			f.pass(t, cc)
			expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonWaitingForAccess,
				"Secret dev.elsewhere.kubeconfig holds a token of kube-system/lodia-elsewhere; waiting for Lodia's kubeconfig, Secret "+kubeconfig+", and the CA bundle, Secret "+bundle)
			if input == kubeconfig {
				deleteAndPass(t, f, cc)
				expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonDeleting,
					"Secret dev.elsewhere.kubeconfig holds a token of kube-system/lodia-elsewhere; waiting for Lodia's kubeconfig, Secret "+kubeconfig+", to reach the tenant")
			}
			if f.proxy.requests.Load() != requests {
				t.Error("a pass or a deletion reached the tenant through another ControlPlane's Secret")
			}
		})
	}
}

func TestADeletionAfterItsControlPlaneIsGoneLetsTheObjectGoAtOnce(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-delete-orphan")
	cc := newCredential(t, f.cp, "delete-orphan", "")
	f.pass(t, cc)
	if err := k8s.Delete(t.Context(), f.cp); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		return apierrors.IsNotFound(k8s.Get(t.Context(), client.ObjectKeyFromObject(f.cp), &lodiav1alpha1.ControlPlane{}))
	})
	requests := f.proxy.requests.Load()
	deleteAndPass(t, f, cc)
	if !gone(t, cc) || f.proxy.requests.Load() != requests {
		t.Fatal("a credential of a ControlPlane that is gone stays, or its pass reached for the tenant")
	}
}

func TestACredentialThatNeverReachedATenantGoesAtOnce(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-never")
	setAccessReady(t, f.cp, metav1.ConditionFalse, f.cp.Generation)
	for _, c := range []struct {
		controlPlane, reason, detail string
		requeue                      time.Duration
	}{
		{"dev", lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True", time.Minute},
		{"none", lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane none in this namespace", 0},
	} {
		t.Run(c.reason, func(t *testing.T) {
			cc := &lodiav1alpha1.ComponentCredential{ObjectMeta: metav1.ObjectMeta{Name: c.controlPlane + ".never", Namespace: f.cp.Namespace}}
			if err := k8s.Create(t.Context(), cc); err != nil {
				t.Fatal(err)
			}
			if result := f.pass(t, cc); result.RequeueAfter != c.requeue {
				t.Errorf("the pass comes back in %s, want %s", result.RequeueAfter, c.requeue)
			}
			expectCredential(t, cc, metav1.ConditionFalse, c.reason, "Secret "+c.controlPlane+".never.kubeconfig holds no working token of kube-system/lodia-never; "+c.detail)
			if err := k8s.Delete(t.Context(), cc); err != nil {
				t.Fatal(err)
			}
			if !gone(t, cc) || f.proxy.requests.Load() != 0 {
				t.Fatal("a credential that never reached its tenant waits for a pass to go, or reached the tenant")
			}
		})
	}
}

func TestARefusalWithholdsOnlyAFirstToken(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-first-refused")
	refuseInTenant(t, "", "serviceaccounts", admissionregistrationv1.Create, "lodia-first-refused", func() bool {
		_, err := tenantAdmin.CoreV1().ServiceAccounts(metav1.NamespaceSystem).Create(t.Context(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "lodia-first-refused"}}, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil
	})
	cc := newCredential(t, f.cp, "first-refused", "")
	f.pass(t, cc)
	expectCredentialTold(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused,
		"Secret dev.first-refused.kubeconfig holds no working token of kube-system/lodia-first-refused; ServiceAccount kube-system/lodia-first-refused is refused by the tenant's API server: ", "refuse-create-lodia-first-refused")
	if credentialSecret(t, cc) != nil {
		t.Error("a credential whose ServiceAccount the tenant refused got a first token")
	}
}

func TestATenantThatHangsEndsThePassWithinTenSeconds(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-hang")
	cc := newCredential(t, f.cp, "hang", "")
	f.pass(t, cc)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	f.proxy.use(func(_ http.ResponseWriter, r *http.Request) bool {
		select {
		case <-release:
		case <-r.Context().Done():
		case <-time.After(30 * time.Second):
		}
		return false
	})
	started := time.Now()
	f.pass(t, cc)
	if took := time.Since(started); took > 15*time.Second {
		t.Errorf("a pass over a tenant that hangs took %s", took)
	}
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonWaitingForAccess, "")
}

func (f *credentialTenant) release(t *testing.T) {
	t.Helper()
	fresh := freshControlPlane(t, f.cp)
	fresh.Spec.RestoreFrom.Release = lodiav1alpha1.RestoreReleased
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

func (f *credentialTenant) restored(t *testing.T) {
	t.Helper()
	applyStatusAs(t, f.cp, "test/restore", map[string]any{"restore": map[string]any{
		"backupRef":      map[string]any{"name": "prod-1", "uid": "0b6c2f4e-8d1a-4c3e-9f57-2a6e1d0c7b90"},
		"sourceRef":      map[string]any{"name": "prod", "uid": "0b6c2f4e-8d1a-4c3e-9f57-2a6e1d0c7b91"},
		"completionTime": time.Now().UTC().Format(time.RFC3339),
	}})
}

func TestTheGateHoldsARestoredCopysCredential(t *testing.T) {
	t.Parallel()
	f := newCredentialTenant(t, "cc-gate", func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "prod-1"}, Release: lodiav1alpha1.RestorePending}
	})
	cc := newCredential(t, f.cp, "gate", "")
	if result := f.pass(t, cc); result.RequeueAfter != time.Minute {
		t.Errorf("a gated credential comes back in %s, want 1m", result.RequeueAfter)
	}
	expectCredential(t, cc, metav1.ConditionFalse, lodiav1alpha1.ReasonAwaitingRelease,
		"Secret dev.gate.kubeconfig holds no working token of kube-system/lodia-gate; nothing is issued while spec.restoreFrom.release is Pending; the restore is not complete")
	if credentialSecret(t, cc) != nil || f.proxy.requests.Load() != 0 || slices.Contains(freshCredential(t, cc).Finalizers, lodiav1alpha1.ComponentCredentialFinalizer) {
		t.Fatal("a gated credential has a Secret, a finalizer, or reached the tenant")
	}

	f.release(t)
	f.restored(t)
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "")

	applyStatusAs(t, f.cp, "test/restore", map[string]any{})
	written, requests := credentialSecret(t, cc).ResourceVersion, f.proxy.requests.Load()
	f.step(day + time.Second)
	f.pass(t, cc)
	expectCredential(t, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonAwaitingRelease,
		"Secret dev.gate.kubeconfig holds a token of kube-system/lodia-gate; nothing is issued while the restore is not complete")
	if credentialSecret(t, cc).ResourceVersion != written || f.proxy.requests.Load() != requests {
		t.Error("a released copy whose status.restore is cleared wrote its Secret or reached the tenant")
	}
}
