// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package certs_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"

	"go.lodia.io/lodia/internal/certs"
)

func TestALeafLivesWithinItsCAAndIsBackdated(t *testing.T) {
	before := time.Now()
	ca, err := certs.NewCA("cluster-ca@1", before, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue(certs.Profile{CommonName: "kube-apiserver", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, before, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]*x509.Certificate{"the CA": ca.Cert, "the leaf": leaf.Cert} {
		if issued := c.NotBefore.Add(certs.Backdate); issued.After(time.Now()) || issued.Before(before.Add(-time.Second)) {
			t.Errorf("%s is valid from %s, want five minutes before its issuance", name, c.NotBefore)
		}
	}
	if !leaf.Cert.NotAfter.Equal(ca.Cert.NotAfter) {
		t.Errorf("the leaf expires at %s, want the CA's %s", leaf.Cert.NotAfter, ca.Cert.NotAfter)
	}
	issued := leaf.Cert.NotBefore.Add(certs.Backdate)
	if due := certs.RenewalTime(leaf.Cert); due.Sub(issued) < 39*time.Minute || due.Sub(issued) > 41*time.Minute {
		t.Errorf("renewal %s after issuance, want two thirds of the hour the CA leaves", due.Sub(issued))
	}
	if err := certs.Verify(leaf.Cert, ca.Cert, before); err != nil {
		t.Fatal(err)
	}
}

func TestOnePassIssuesFromOneClock(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 999_999_999, time.UTC)
	ca, err := certs.NewCA("cluster-ca@1", now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue(certs.Profile{CommonName: "kube-apiserver", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, now, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	notBefore := now.Add(-certs.Backdate).Truncate(time.Second)
	if !ca.Cert.NotBefore.Equal(notBefore) || !leaf.Cert.NotBefore.Equal(notBefore) {
		t.Errorf("the CA is valid from %s and the leaf from %s, want both from %s", ca.Cert.NotBefore, leaf.Cert.NotBefore, notBefore)
	}
	if want := now.Add(30 * time.Minute).Truncate(time.Second); !leaf.Cert.NotAfter.Equal(want) {
		t.Errorf("the leaf ends at %s, want %s", leaf.Cert.NotAfter, want)
	}
	if err := certs.Verify(leaf.Cert, ca.Cert, now); err != nil {
		t.Errorf("the leaf does not verify at the time it was issued: %v", err)
	}
	if err := certs.Verify(leaf.Cert, ca.Cert, leaf.Cert.NotAfter.Add(time.Second)); err == nil {
		t.Error("the leaf verifies after it expired")
	}
}

func TestABundleDoesNotDependOnOrder(t *testing.T) {
	var all []*x509.Certificate
	for _, name := range []string{"a", "b", "c"} {
		ca, err := certs.NewCA(name, time.Now(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, ca.Cert)
	}
	a, b, c := all[0], all[1], all[2]
	want, err := certs.Bundle(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	for _, order := range [][]*x509.Certificate{{c, b, a}, {b, a, c, a}, {c, c, a, b, b}} {
		got, err := certs.Bundle(order...)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("the bundle of %d certificates differs from the sorted set", len(order))
		}
	}
	parsed, err := certs.ParseCerts(want)
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) != 3 {
		t.Errorf("the bundle holds %d certificates, want 3", len(parsed))
	}
	for i := 1; i < len(parsed); i++ {
		if bytes.Compare(parsed[i-1].Raw, parsed[i].Raw) >= 0 {
			t.Error("the bundle is not in DER order")
		}
	}
}

func TestACASignsAKeyItDoesNotHoldWithinItsOwnLifetime(t *testing.T) {
	now := time.Now()
	ca, err := certs.NewCA("kubeconfig-requests-ca@1", now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	c, err := ca.Sign(certs.Profile{CommonName: "lodia:user:alice", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, &key.PublicKey, now, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !key.PublicKey.Equal(c.PublicKey) {
		t.Error("the certificate is not for the given key")
	}
	if err := certs.Verify(c, ca.Cert, now); err != nil {
		t.Fatal(err)
	}
	if _, err := ca.Sign(certs.Profile{CommonName: "lodia:user:alice"}, &key.PublicKey, ca.Cert.NotAfter, time.Minute); err == nil {
		t.Error("the CA signed at its NotAfter")
	}
}

func TestACertifiedCAVerifiesWhatItSignedUnderTheOtherUntilTheSoonerEnd(t *testing.T) {
	now := time.Now()
	ca := func(name string, lifetime time.Duration) *certs.Certificate {
		t.Helper()
		c, err := certs.NewCA(name, now.Add(-time.Hour), lifetime)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	short, long := ca("client-ca@1", 24*time.Hour), ca("client-ca@2", 48*time.Hour)
	for _, c := range []struct{ by, of *certs.Certificate }{{short, long}, {long, short}} {
		link, err := c.by.Certify(c.of.Cert)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(link.RawSubject, c.of.Cert.RawSubject) || !bytes.Equal(link.SubjectKeyId, c.of.Cert.SubjectKeyId) || !link.NotBefore.Equal(c.of.Cert.NotBefore) || !link.IsCA || link.SerialNumber.Cmp(c.of.Cert.SerialNumber) == 0 {
			t.Errorf("the certificate is not that of %s under a new serial: %+v", c.of.Cert.Subject.CommonName, link)
		}
		if !link.NotAfter.Equal(short.Cert.NotAfter) {
			t.Errorf("the certificate of %s ends at %s, want %s", c.of.Cert.Subject.CommonName, link.NotAfter, short.Cert.NotAfter)
		}
		leaf, err := c.of.Issue(certs.Profile{CommonName: "lodia:operator", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, now, 47*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := certs.Verify(leaf.Cert, c.by.Cert, now, link); err != nil {
			t.Errorf("what %s signed does not verify under %s: %v", c.of.Cert.Subject.CommonName, c.by.Cert.Subject.CommonName, err)
		}
		if err := certs.Verify(leaf.Cert, c.by.Cert, short.Cert.NotAfter.Add(time.Second), link); err == nil {
			t.Error("a certificate verified past the end of the link")
		}
	}
}

func TestParseTakesTheFirstCertificateWithItsP256KeyAndTheRestAsLinks(t *testing.T) {
	now := time.Now()
	var cas []*certs.Certificate
	for _, name := range []string{"client-ca@1", "client-ca@2"} {
		ca, err := certs.NewCA(name, now, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		cas = append(cas, ca)
	}
	p384Key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p384, err := cas[0].Sign(certs.Profile{CommonName: "kube-apiserver"}, &p384Key.PublicKey, now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		certs []*x509.Certificate
		key   *ecdsa.PrivateKey
		taken bool
	}{
		{"a certificate and its key", []*x509.Certificate{cas[0].Cert}, cas[0].Key, true},
		{"two certificates and the first one's key", []*x509.Certificate{cas[0].Cert, cas[1].Cert}, cas[0].Key, true},
		{"two certificates and the second one's key", []*x509.Certificate{cas[0].Cert, cas[1].Cert}, cas[1].Key, false},
		{"another certificate's key", []*x509.Certificate{cas[0].Cert}, cas[1].Key, false},
		{"a P-384 key", []*x509.Certificate{p384}, p384Key, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var certPEM []byte
			for _, cert := range c.certs {
				encoded, err := certs.CertPEM(cert)
				if err != nil {
					t.Fatal(err)
				}
				certPEM = append(certPEM, encoded...)
			}
			keyPEM, err := certs.KeyPEM(c.key)
			if err != nil {
				t.Fatal(err)
			}
			parsed, err := certs.Parse(certPEM, keyPEM)
			if (err == nil) != c.taken {
				t.Fatalf("Parse took %s: %t (%v), want %t", c.name, err == nil, err, c.taken)
			}
			if err == nil && (!parsed.Cert.Equal(c.certs[0]) || !slices.EqualFunc(parsed.Links, c.certs[1:], (*x509.Certificate).Equal)) {
				t.Errorf("Parse of %s gave %s with %d links", c.name, parsed.Cert.Subject.CommonName, len(parsed.Links))
			}
		})
	}
}

func TestAnEmbeddedPairIsFoundBesideANullUser(t *testing.T) {
	const kubeconfig = `{"kind": "Config", "apiVersion": "__internal", "users": {"null": null%s}}`
	cert, key, err := certs.Embedded(fmt.Appendf(nil, kubeconfig, `, "lodia": {"client-certificate-data": "Y2VydA==", "client-key-data": "a2V5"}`))
	if err != nil || string(cert) != "cert" || string(key) != "key" {
		t.Errorf("Embedded returned %q, %q and the error %v, want the pair of the user lodia", cert, key, err)
	}
	if cert, key, err := certs.Embedded(fmt.Appendf(nil, kubeconfig, "")); err == nil {
		t.Errorf("Embedded returned %q and %q, want an error where the only user is null", cert, key)
	}
}

func TestSANHoldsADNSNameOnce(t *testing.T) {
	var p certs.Profile
	for _, host := range []string{"api.example.test", "api.example.test", "API.Example.test"} {
		p.SAN(host)
	}
	if want := []string{"api.example.test"}; !slices.Equal(p.DNSNames, want) {
		t.Errorf("the DNS names are %v, want %v", p.DNSNames, want)
	}
}

func TestTheLongestRequestIsTheSchemas(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "api", "crds", "lodia.io_kubeconfigrequests.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := yaml.Unmarshal(raw, crd); err != nil {
		t.Fatal(err)
	}
	maximum := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["expirationSeconds"].Maximum
	if maximum == nil || *maximum != certs.KubeconfigRequestLifetime.Seconds() {
		t.Errorf("spec.expirationSeconds is at most %v, want KubeconfigRequestLifetime's %v seconds", maximum, certs.KubeconfigRequestLifetime.Seconds())
	}
}
