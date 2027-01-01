// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"crypto/x509"
	"maps"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
)

const (
	day              = 24 * time.Hour
	apiHost          = "api.dev.example.test"
	konnectivityHost = "konnectivity.dev.example.test"
	tunnelHost       = "tunnel.dev.example.test"
)

func gatewayEndpoint() lodiav1alpha1.Endpoint {
	return lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
		ParentRef: lodiav1alpha1.ParentReference{Name: "edge", Namespace: "gateways", SectionName: "tls"},
		Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: apiHost, Konnectivity: konnectivityHost, Tunnel: tunnelHost},
	}}
}

func hostPort(host string, port int64) map[string]any {
	return map[string]any{"host": host, "port": port}
}

func publishGatewayEndpoint(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	applyStatus(t, cp, map[string]any{"endpoint": map[string]any{
		"apiServer":    hostPort(apiHost, 443),
		"konnectivity": hostPort(konnectivityHost, 443),
		"inCluster":    hostPort(lodiav1alpha1.DefaultAdvertiseAddress, 6443),
		"tunnel":       hostPort(tunnelHost, 443),
	}})
}

func longLived() *pki.Part {
	r := newReconciler(365 * day)
	r.CALifetime = 30 * 365 * day
	return r
}

func hasIP(c *x509.Certificate, want string) bool {
	return slices.ContainsFunc(c.IPAddresses, func(ip net.IP) bool { return ip.String() == want })
}

func TestTheFourCAsGetCALifetimeAndTheKubeletSignerAndTheRequestCALeafLifetime(t *testing.T) {
	now := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock = now
	cp := controlPlaneAt(t, "pki-lifetimes", gatewayEndpoint())
	publishGatewayEndpoint(t, cp)
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)
	for name, lifetime := range map[string]time.Duration{
		"dev-cakey-cluster":             r.CALifetime,
		"dev-cakey-client":              r.CALifetime,
		"dev-cakey-front-proxy":         r.CALifetime,
		"dev-cakey-etcd":                r.CALifetime,
		"dev-kubelet-signer":            r.LeafLifetime,
		"dev-cakey-kubeconfig-requests": r.LeafLifetime,
	} {
		if got, want := parseTLS(t, secrets[name]).Cert.NotAfter, now.Now().Add(lifetime).Truncate(time.Second); !got.Equal(want) {
			t.Errorf("%s ends at %s, want %s", name, got, want)
		}
	}
}

func TestAGatewayControlPlaneGetsTheTunnelsCertificate(t *testing.T) {
	now := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock = now
	cp := controlPlaneAt(t, "pki-tunnel-secrets", gatewayEndpoint())
	publishGatewayEndpoint(t, cp)
	reconcile(t, r, cp)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)

	secrets := secretsOf(t, cp)
	if want := len(secretTable(cp.Name)) + 1; len(secrets) != want {
		t.Errorf("%d Secrets, want %d: %v", len(secrets), want, slices.Sorted(maps.Keys(secrets)))
	}
	s := secrets["dev-tunnel-serving"]
	if s == nil {
		t.Fatal("dev-tunnel-serving is missing")
	}
	if keys := slices.Sorted(maps.Keys(s.Data)); s.Type != corev1.SecretTypeTLS || !slices.Equal(keys, []string{lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey}) {
		t.Errorf("dev-tunnel-serving is of type %s with the keys %v", s.Type, keys)
	}
	if !metav1.IsControlledBy(s, cp) || immutable(s) {
		t.Errorf("dev-tunnel-serving has the owners %+v and is immutable: %t", s.OwnerReferences, immutable(s))
	}
	c := parseTLS(t, s).Cert
	if err := certs.Verify(c, parseTLS(t, secrets["dev-cakey-cluster"]).Cert, now.Now()); err != nil {
		t.Errorf("dev-tunnel-serving: %v", err)
	}
	if want := (certs.Profile{CommonName: "tunnel", DNSNames: []string{tunnelHost}, Usages: serverAuth}); !certs.Matches(c, want) || c.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		t.Errorf("dev-tunnel-serving is %s %v %v %v, CA:%t, want %+v", c.Subject, c.DNSNames, c.IPAddresses, c.ExtKeyUsage, c.IsCA, want)
	}
	if want := now.Now().Add(r.LeafLifetime).Truncate(time.Second); !c.NotAfter.Equal(want) {
		t.Errorf("dev-tunnel-serving ends at %s, want %s", c.NotAfter, want)
	}

	serving := parseTLS(t, secrets["dev-apiserver-serving"]).Cert
	if !hasIP(serving, lodiav1alpha1.DefaultAdvertiseAddress) || !slices.Contains(serving.DNSNames, apiHost) {
		t.Errorf("the API server's serving certificate names %v %v, want %s and %s", serving.DNSNames, serving.IPAddresses, lodiav1alpha1.DefaultAdvertiseAddress, apiHost)
	}
	if slices.Contains(serving.DNSNames, tunnelHost) {
		t.Errorf("the API server's serving certificate names the tunnel's host: %v", serving.DNSNames)
	}
	konnectivity := parseTLS(t, secrets["dev-konnectivity-server"]).Cert
	if !slices.Equal(slices.Sorted(slices.Values(konnectivity.DNSNames)), []string{konnectivityHost, "localhost"}) || len(konnectivity.IPAddresses) != 1 || !hasIP(konnectivity, "127.0.0.1") {
		t.Errorf("the konnectivity server's certificate names %v %v", konnectivity.DNSNames, konnectivity.IPAddresses)
	}
}

func TestAGatewayEndpointWithoutItsTunnelStillWaits(t *testing.T) {
	r := longLived()
	cp := controlPlaneAt(t, "pki-tunnel-partial", gatewayEndpoint())
	applyStatus(t, cp, map[string]any{"endpoint": map[string]any{
		"apiServer":    hostPort(apiHost, 443),
		"konnectivity": hostPort(konnectivityHost, 443),
		"inCluster":    hostPort(lodiav1alpha1.DefaultAdvertiseAddress, 6443),
	}})
	reconcile(t, r, cp)
	expectCertificatesReady(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	if secretsOf(t, cp)["dev-tunnel-serving"] != nil {
		t.Error("dev-tunnel-serving issued without status.endpoint.tunnel")
	}

	publishGatewayEndpoint(t, cp)
	reconcile(t, r, cp)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	if secretsOf(t, cp)["dev-tunnel-serving"] == nil {
		t.Error("dev-tunnel-serving not issued once status.endpoint.tunnel exists")
	}
}

func TestAnEndpointThatNamesATunnelInAnotherModeChangesNoSecret(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlaneAt(t, "pki-other-mode", lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}})
	endpoint := map[string]any{"apiServer": hostPort(endpointHost, 31443), "konnectivity": hostPort(endpointHost, 8132), "inCluster": hostPort(endpointHost, 31443)}
	applyStatus(t, cp, map[string]any{"endpoint": endpoint})
	reconcile(t, r, cp)
	before := namespaceSecrets(t, cp.Namespace)
	endpoint["tunnel"] = hostPort(tunnelHost, 443)
	applyStatus(t, cp, map[string]any{"endpoint": endpoint})
	reconcile(t, r, cp)
	if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
		t.Errorf("an endpoint that names a tunnel changed the Secrets: %v, then %v", before, after)
	}
}

func TestACertificateOfAnotherProfileIsIssuedAgain(t *testing.T) {
	both := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	client := certs.Profile{CommonName: contract.FrontProxyClientCommonName, Usages: clientAuth}
	serving := certs.Profile{CommonName: "tunnel", DNSNames: []string{tunnelHost}, Usages: serverAuth}
	for name, c := range map[string]struct {
		secret, signer, ca string
		want, stored       certs.Profile
	}{
		"a client for servers too": {"dev-front-proxy-client", "dev-cakey-front-proxy", "dev-cakey-front-proxy", client, certs.Profile{CommonName: client.CommonName, Usages: both}},
		"a client in a group":      {"dev-front-proxy-client", "dev-cakey-front-proxy", "dev-cakey-front-proxy", client, certs.Profile{CommonName: client.CommonName, Organizations: []string{"lodia:cluster-admins"}, Usages: clientAuth}},
		"a client of another name": {"dev-front-proxy-client", "dev-cakey-front-proxy", "dev-cakey-front-proxy", client, certs.Profile{CommonName: "someone", Usages: clientAuth}},
		"a client that is a CA":    {"dev-front-proxy-client", "dev-cakey-front-proxy", "dev-cakey-front-proxy", client, certs.Profile{CommonName: client.CommonName, Usages: clientAuth, CA: true}},
		"a client of another CA":   {"dev-front-proxy-client", "dev-cakey-cluster", "dev-cakey-front-proxy", client, client},
		"a server of another SAN":  {"dev-tunnel-serving", "dev-cakey-cluster", "dev-cakey-cluster", serving, certs.Profile{CommonName: serving.CommonName, DNSNames: []string{tunnelHost, apiHost}, Usages: serverAuth}},
		"a server for clients too": {"dev-tunnel-serving", "dev-cakey-cluster", "dev-cakey-cluster", serving, certs.Profile{CommonName: serving.CommonName, DNSNames: serving.DNSNames, Usages: both}},
		"a server of another CA":   {"dev-tunnel-serving", "dev-cakey-front-proxy", "dev-cakey-cluster", serving, serving},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r := longLived()
			cp := controlPlaneAt(t, "pki-profile-"+strings.ToLower(strings.ReplaceAll(name, " ", "-")), gatewayEndpoint())
			publishGatewayEndpoint(t, cp)
			reconcile(t, r, cp)
			first := secretsOf(t, cp)
			stored, err := parseTLS(t, first[c.signer]).Issue(c.stored, time.Now(), 30*day)
			if err != nil {
				t.Fatal(err)
			}
			secret := first[c.secret]
			if secret.Data[lodiav1alpha1.TLSCertKey], err = certs.CertPEM(stored.Cert); err != nil {
				t.Fatal(err)
			}
			if secret.Data[lodiav1alpha1.TLSPrivateKeyKey], err = certs.KeyPEM(stored.Key); err != nil {
				t.Fatal(err)
			}
			if err := k8s.Update(ctx, secret); err != nil {
				t.Fatal(err)
			}

			reconcile(t, r, cp)
			expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			after := parseTLS(t, secretOf(t, cp, c.secret)).Cert
			if after.SerialNumber.Cmp(stored.Cert.SerialNumber) == 0 {
				t.Fatal("the certificate of another profile stayed")
			}
			if !certs.Matches(after, c.want) {
				t.Errorf("issued again as %s %v %v %v", after.Subject, after.DNSNames, after.ExtKeyUsage, after.IsCA)
			}
			if err := after.CheckSignatureFrom(parseTLS(t, secretOf(t, cp, c.ca)).Cert); err != nil {
				t.Errorf("not signed by %s: %v", c.ca, err)
			}
		})
	}
}
