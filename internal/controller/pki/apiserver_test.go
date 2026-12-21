// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func TestATenantAPIServerStartedFromTheCertificates(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-apiserver")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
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

	enforce(t)
	for _, access := range []lodiav1alpha1.KubeconfigAccess{"", "ClusterAdmin", "View"} {
		username := "lodia:user:" + requesterName(t)
		groups := []string{"system:authenticated"}
		switch access {
		case "ClusterAdmin":
			bindToClusterAdmin(t, admin, rbacv1.GroupKind, "lodia:cluster-admins")
			groups = []string{"lodia:cluster-admins", "system:authenticated"}
		case "View":
			bindToClusterAdmin(t, admin, rbacv1.UserKind, username)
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
}

func bindToClusterAdmin(t *testing.T, admin *kubernetes.Clientset, kind, name string) {
	t.Helper()
	if _, err := admin.RbacV1().ClusterRoleBindings().Create(t.Context(), &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: kind, Name: name}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	spec := authorizationv1.SubjectAccessReviewSpec{User: name, ResourceAttributes: &authorizationv1.ResourceAttributes{Verb: "list", Resource: "nodes"}}
	if kind == rbacv1.GroupKind {
		spec.User, spec.Groups = "", []string{name}
	}
	waitFor(t, 10*time.Second, func() bool {
		review, err := admin.AuthorizationV1().SubjectAccessReviews().Create(t.Context(), &authorizationv1.SubjectAccessReview{Spec: spec}, metav1.CreateOptions{})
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
			cfg, clusterAdmin, bundleFile := tenantReading(t, secrets)
			bindToClusterAdmin(t, clusterAdmin, rbacv1.UserKind, "lodia:operator")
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
