// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	externaljwtv1 "k8s.io/externaljwt/apis/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/signer"
)

func TestTheDocumentsAreKubeAPIServersOwnAndAKeptIssuersTokenPasses(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
	const audience = "https://kubernetes.default.svc.cluster.local"
	signing := discovery.Issuer(base, uid)
	kept := "https://kubernetes.default.svc.cluster.local"

	keysDir := t.TempDir()
	files := keyFiles(t)
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(keysDir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	socketDir, err := os.MkdirTemp("", "discovery")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socket := filepath.Join(socketDir, "s.sock")
	s := signer.New(keysDir, 8760*time.Hour, time.Minute, slog.New(slog.NewTextHandler(t.Output(), nil)))
	s.Reload()
	if !s.Ready() {
		t.Fatal("no key set loaded")
	}
	lis, err := signer.Listen(socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- s.Serve(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Error(err)
		}
	})

	env := &envtest.Environment{UseExistingCluster: new(false)}
	env.ControlPlane.GetAPIServer().Configure().
		Disable("service-account-key-file").
		Disable("service-account-signing-key-file").
		Set("service-account-signing-endpoint", socket).
		Set("service-account-issuer", signing, kept).
		Set("service-account-jwks-uri", discovery.JWKSURI(signing)).
		Set("api-audiences", audience)
	cfg, err := env.Start()
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	k8s, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}

	want, err := discovery.Render(signing, loadSet(t, files).Keys)
	if err != nil {
		t.Fatal(err)
	}
	for path, key := range map[string]string{discovery.ConfigurationPath: discovery.ConfigurationKey, discovery.JWKSPath: discovery.JWKSKey} {
		got, err := k8s.CoreV1().RESTClient().Get().AbsPath(path).DoRaw(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want[key] {
			t.Errorf("kube-apiserver serves %s as\n%s\nthe render is\n%s", path, got, want[key])
		}
	}

	sa, err := k8s.CoreV1().ServiceAccounts("default").Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "tenant"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tr, err := k8s.CoreV1().ServiceAccounts(sa.Namespace).CreateToken(ctx, sa.Name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](600)}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	authenticated := func(token string) bool {
		t.Helper()
		review, err := k8s.AuthenticationV1().TokenReviews().Create(ctx,
			&authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if review.Status.Authenticated && review.Status.User.Username != "system:serviceaccount:default:tenant" {
			t.Fatalf("authenticated as %q", review.Status.User.Username)
		}
		return review.Status.Authenticated
	}
	_, claims, _ := strings.Cut(tr.Status.Token, ".")
	claims, _, _ = strings.Cut(claims, ".")
	if iss := issuerOf(t, claims); iss != signing {
		t.Fatalf("a TokenRequest's token names the issuer %q", iss)
	}
	if !authenticated(tr.Status.Token) {
		t.Fatal("the signing issuer's token is refused")
	}
	if !authenticated(resigned(ctx, t, s, claims, kept)) {
		t.Fatal("the kept issuer's token is refused")
	}
	if authenticated(resigned(ctx, t, s, claims, "https://unlisted.lodia.test")) {
		t.Fatal("an unlisted issuer's token is authenticated")
	}
}

func issuerOf(t *testing.T, claims string) string {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(claims)
	if err != nil {
		t.Fatal(err)
	}
	var c struct {
		Iss string `json:"iss"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	return c.Iss
}

func resigned(ctx context.Context, t *testing.T, s *signer.Signer, claims, issuer string) string {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(claims)
	if err != nil {
		t.Fatal(err)
	}
	var c map[string]any
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	c["iss"] = issuer
	raw, err = json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString(raw)
	resp, err := s.Sign(ctx, &externaljwtv1.SignJWTRequest{Claims: payload})
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetHeader() + "." + payload + "." + resp.GetSignature()
}
