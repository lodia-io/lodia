// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	externaljwtv1 "k8s.io/externaljwt/apis/v1"

	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/signer"
)

const (
	base = "https://oidc.lodia.test/tenants"
	uid  = "3f0c9a52-6b1e-4d7a-9c3e-2a8f5b7d1e40"
	uid2 = "9b2e4c71-0d3f-4a8b-8e6c-5f1a2b3c4d5e"
)

var (
	rsaKey       = mustRSA(2048)
	p256Key      = mustECDSA(elliptic.P256())
	otherP256Key = mustECDSA(elliptic.P256())
	p384Key      = mustECDSA(elliptic.P384())
)

func mustRSA(bits int) *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		panic(err)
	}
	return k
}

func mustECDSA(c elliptic.Curve) *ecdsa.PrivateKey {
	k, err := ecdsa.GenerateKey(c, rand.Reader)
	if err != nil {
		panic(err)
	}
	return k
}

func privatePEM(t *testing.T, key crypto.Signer) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func publicPEM(t *testing.T, key crypto.Signer) []byte {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

func kid(t *testing.T, key crypto.Signer) string {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func keyFiles(t *testing.T) map[string][]byte {
	t.Helper()
	return map[string][]byte{
		"signing.key":   privatePEM(t, rsaKey),
		"verify-a.pub":  publicPEM(t, p256Key),
		"verify-b.pub":  publicPEM(t, p384Key),
		"verify-c.pub":  publicPEM(t, p256Key),
		"verify-e.pub":  publicPEM(t, otherP256Key),
		"verify-d.pem":  []byte("ignored"),
		"not-a-key.txt": []byte("ignored"),
	}
}

func loadSet(t *testing.T, files map[string][]byte) *sakeys.Set {
	t.Helper()
	set, err := sakeys.Load(files)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

func render(t *testing.T, issuer string) map[string]string {
	t.Helper()
	data, err := discovery.Render(issuer, loadSet(t, keyFiles(t)))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestValidateURL(t *testing.T) {
	long := "https://oidc.lodia.test/" + strings.Repeat("a", 218-len("https://oidc.lodia.test/"))
	for _, raw := range []string{
		"https://oidc.lodia.test",
		"https://oidc.lodia.test/tenants",
		"https://oidc.lodia.test/a/B/0-._~/x..y/.z",
		"https://localhost",
		"https://a",
		long,
	} {
		t.Run("admits "+raw, func(t *testing.T) {
			if err := discovery.ValidateURL(raw); err != nil {
				t.Fatal(err)
			}
			u, err := url.Parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			if u.String() != raw || u.Port() != "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
				t.Fatalf("parses to %q, port %q, user %v, query %q, fragment %q", u.String(), u.Port(), u.User, u.RawQuery, u.Fragment)
			}
			if u.Path != "" && path.Clean(u.Path) != u.Path {
				t.Fatalf("path.Clean changes the path %q to %q", u.Path, path.Clean(u.Path))
			}
			if issuer := discovery.Issuer(raw, uid); len(issuer) > 255 {
				t.Fatalf("the issuer %q is %d characters", issuer, len(issuer))
			}
		})
	}
	if len(long) != 218 {
		t.Fatalf("the longest admitted URL is %d characters", len(long))
	}
	for name, raw := range map[string]string{
		"219 characters":           long + "a",
		"empty":                    "",
		"http":                     "http://oidc.lodia.test",
		"upper-case scheme":        "HTTPS://oidc.lodia.test",
		"no host":                  "https://",
		"no host, a path":          "https:///tenants",
		"an upper-case host":       "https://OIDC.lodia.test",
		"a port":                   "https://oidc.lodia.test:443",
		"a port and a path":        "https://oidc.lodia.test:8443/tenants",
		"userinfo":                 "https://user@oidc.lodia.test",
		"userinfo with a password": "https://user:secret@oidc.lodia.test/tenants",
		"a query":                  "https://oidc.lodia.test?x=1",
		"a query after a path":     "https://oidc.lodia.test/tenants?x=1",
		"an empty query":           "https://oidc.lodia.test/tenants?",
		"a fragment":               "https://oidc.lodia.test#x",
		"a fragment after a path":  "https://oidc.lodia.test/tenants#x",
		"a trailing /":             "https://oidc.lodia.test/",
		"a trailing / on a path":   "https://oidc.lodia.test/tenants/",
		"an empty segment":         "https://oidc.lodia.test//tenants",
		"a . segment":              "https://oidc.lodia.test/./tenants",
		"a .. segment":             "https://oidc.lodia.test/a/../tenants",
		"a last . segment":         "https://oidc.lodia.test/tenants/.",
		"a last .. segment":        "https://oidc.lodia.test/tenants/..",
		"a percent-encoded .":      "https://oidc.lodia.test/%2e/tenants",
		"a percent-encoded byte":   "https://oidc.lodia.test/a%20b",
		"a reserved character":     "https://oidc.lodia.test/a:b",
		"an @ in the path":         "https://oidc.lodia.test/a@b",
		"a space":                  "https://oidc.lodia.test/a b",
		"a non-ASCII rune":         "https://oidc.lodia.test/é",
		"an IPv4 host":             "https://192.0.2.1",
		"an IPv6 host":             "https://[2001:db8::1]",
		"a host ending in .":       "https://oidc.lodia.test.",
		"an underscore in a host":  "https://oidc_lodia.test",
		"a backslash":              `https://oidc.lodia.test\tenants`,
	} {
		t.Run("refuses "+name, func(t *testing.T) {
			if err := discovery.ValidateURL(raw); err == nil {
				t.Fatalf("admits %q", raw)
			}
		})
	}
}

func TestTheIssuerAndItsKeySetURL(t *testing.T) {
	if got := discovery.Issuer(base, uid); got != base+"/"+uid {
		t.Fatalf("Issuer = %q", got)
	}
	for issuer, want := range map[string]string{
		"https://oidc.lodia.test/" + uid:                   "https://oidc.lodia.test/" + uid + "/openid/v1/jwks",
		"https://kubernetes.default.svc.cluster.local":     "https://kubernetes.default.svc.cluster.local/openid/v1/jwks",
		"https://issuer.example.com/":                      "https://issuer.example.com/openid/v1/jwks",
		"https://issuer.example.com/path/":                 "https://issuer.example.com/path/openid/v1/jwks",
		"https://kubernetes.default.svc.cluster.local:443": "https://kubernetes.default.svc.cluster.local:443/openid/v1/jwks",
	} {
		if got := discovery.JWKSURI(issuer); got != want {
			t.Errorf("JWKSURI(%q) = %q, want %q", issuer, got, want)
		}
	}
}

type renderedConfiguration struct {
	Issuer        string   `json:"issuer"`
	JWKSURI       string   `json:"jwks_uri"`
	ResponseTypes []string `json:"response_types_supported"`
	SubjectTypes  []string `json:"subject_types_supported"`
	SigningAlgs   []string `json:"id_token_signing_alg_values_supported"`
}

func TestTheDocumentsHoldTheIssuerAndEveryPublicKeyOfTheSet(t *testing.T) {
	issuer := discovery.Issuer(base, uid)
	data := render(t, issuer)
	if len(data) != 2 {
		t.Fatalf("data holds %d keys", len(data))
	}
	var doc renderedConfiguration
	dec := json.NewDecoder(strings.NewReader(data[discovery.ConfigurationKey]))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		t.Fatal(err)
	}
	want := renderedConfiguration{
		Issuer:        issuer,
		JWKSURI:       issuer + "/openid/v1/jwks",
		ResponseTypes: []string{"id_token"},
		SubjectTypes:  []string{"public"},
		SigningAlgs:   []string{"ES256", "ES384", "RS256"},
	}
	if !equalConfiguration(doc, want) {
		t.Fatalf("configuration = %+v, want %+v", doc, want)
	}

	var set jose.JSONWebKeySet
	if err := json.Unmarshal([]byte(data[discovery.JWKSKey]), &set); err != nil {
		t.Fatal(err)
	}
	var kids []string
	for _, k := range set.Keys {
		kids = append(kids, k.KeyID)
		if !k.IsPublic() || k.Use != "sig" {
			t.Fatalf("key %s: public %t, use %q", k.KeyID, k.IsPublic(), k.Use)
		}
	}
	wantKIDs := []string{kid(t, rsaKey), kid(t, p256Key), kid(t, otherP256Key), kid(t, p384Key)}
	slices.Sort(wantKIDs)
	if !slices.Equal(kids, wantKIDs) {
		t.Fatalf("kids = %v, want %v", kids, wantKIDs)
	}
	if strings.Contains(data[discovery.JWKSKey], `"d"`) {
		t.Fatalf("the key set holds a private member: %s", data[discovery.JWKSKey])
	}
	if err := discovery.Check(data, issuer); err != nil {
		t.Fatalf("the checks refuse the render: %v", err)
	}
}

func equalConfiguration(a, b renderedConfiguration) bool {
	return a.Issuer == b.Issuer && a.JWKSURI == b.JWKSURI &&
		slices.Equal(a.ResponseTypes, b.ResponseTypes) && slices.Equal(a.SubjectTypes, b.SubjectTypes) && slices.Equal(a.SigningAlgs, b.SigningAlgs)
}

func TestTheKeySetNamesEachKeyAsTheSignerDoes(t *testing.T) {
	dir := t.TempDir()
	files := keyFiles(t)
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s := signer.New(dir, 8760*time.Hour, time.Minute, slog.New(slog.NewTextHandler(t.Output(), nil)))
	s.Reload()
	resp, err := s.FetchKeys(context.Background(), &externaljwtv1.FetchKeysRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var fetched []string
	for _, k := range resp.GetKeys() {
		fetched = append(fetched, k.GetKeyId())
	}

	var set jose.JSONWebKeySet
	if err := json.Unmarshal([]byte(render(t, discovery.Issuer(base, uid))[discovery.JWKSKey]), &set); err != nil {
		t.Fatal(err)
	}
	var published []string
	for _, k := range set.Keys {
		published = append(published, k.KeyID)
	}
	if !slices.Equal(published, fetched) {
		t.Fatalf("the key set names %v, the signer %v", published, fetched)
	}
}

func jwk(t *testing.T, key any, kid, alg string) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(jose.JSONWebKey{Key: key, KeyID: kid, Algorithm: alg, Use: "sig"})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func withMember(t *testing.T, key json.RawMessage, name string, value any) json.RawMessage {
	t.Helper()
	var members map[string]any
	if err := json.Unmarshal(key, &members); err != nil {
		t.Fatal(err)
	}
	members[name] = value
	raw, err := json.Marshal(members)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func keySet(t *testing.T, keys ...json.RawMessage) string {
	t.Helper()
	raw, err := json.Marshal(map[string][]json.RawMessage{"keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestTheChecksRefuse(t *testing.T) {
	issuer := discovery.Issuer(base, uid)
	good := render(t, issuer)
	public := jwk(t, rsaKey.Public(), kid(t, rsaKey), "RS256")
	rsaPrimes := withMember(t, withMember(t, public, "p", base64.RawURLEncoding.EncodeToString(rsaKey.Primes[0].Bytes())),
		"q", base64.RawURLEncoding.EncodeToString(rsaKey.Primes[1].Bytes()))
	small := mustRSA(1024)

	withJWKS := func(jwks string) map[string]string {
		return map[string]string{discovery.ConfigurationKey: good[discovery.ConfigurationKey], discovery.JWKSKey: jwks}
	}
	withConfiguration := func(change func(*renderedConfiguration)) map[string]string {
		var doc renderedConfiguration
		if err := json.Unmarshal([]byte(good[discovery.ConfigurationKey]), &doc); err != nil {
			t.Fatal(err)
		}
		change(&doc)
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{discovery.ConfigurationKey: string(raw), discovery.JWKSKey: good[discovery.JWKSKey]}
	}

	for name, data := range map[string]map[string]string{
		"the documents of another UID": render(t, discovery.Issuer(base, uid2)),
		"the issuer of another UID":    withConfiguration(func(d *renderedConfiguration) { d.Issuer = discovery.Issuer(base, uid2) }),
		"the documents of another URL": render(t, discovery.Issuer("https://other.lodia.test/tenants", uid)),
		"the issuer with a trailing /": withConfiguration(func(d *renderedConfiguration) { d.Issuer += "/" }),
		"a key set of another issuer": withConfiguration(func(d *renderedConfiguration) {
			d.JWKSURI = discovery.JWKSURI(discovery.Issuer(base, uid2))
		}),
		"a key set elsewhere":          withConfiguration(func(d *renderedConfiguration) { d.JWKSURI = "https://keys.example.com/jwks" }),
		"no key set URL":               withConfiguration(func(d *renderedConfiguration) { d.JWKSURI = "" }),
		"no discovery document":        {discovery.JWKSKey: good[discovery.JWKSKey]},
		"a discovery document of junk": {discovery.ConfigurationKey: "{", discovery.JWKSKey: good[discovery.JWKSKey]},
		"no key set":                   {discovery.ConfigurationKey: good[discovery.ConfigurationKey]},
		"a key set of junk":            withJWKS("{"),
		"a key set and junk after it":  withJWKS(good[discovery.JWKSKey] + "{"),
		"a key set of no key":          withJWKS(`{"keys":[]}`),
		"a null key set":               withJWKS(`null`),
		"a private RSA key":            withJWKS(keySet(t, jwk(t, rsaKey, kid(t, rsaKey), "RS256"))),
		"a private ECDSA key":          withJWKS(keySet(t, jwk(t, p256Key, kid(t, p256Key), "ES256"))),
		"an RSA key with its primes":   withJWKS(keySet(t, rsaPrimes)),
		"a private exponent alone":     withJWKS(keySet(t, withMember(t, public, "d", "AQAB"))),
		"a symmetric key":              withJWKS(keySet(t, jwk(t, []byte("0123456789abcdef0123456789abcdef"), "k", "HS256"))),
		"a public key beside a private": withJWKS(keySet(t, public,
			jwk(t, p256Key, kid(t, p256Key), "ES256"))),
		"an RSA key of 1024 bits":    withJWKS(keySet(t, jwk(t, small.Public(), kid(t, small), "RS256"))),
		"an RSA key named ES256":     withJWKS(keySet(t, jwk(t, rsaKey.Public(), kid(t, rsaKey), "ES256"))),
		"an ECDSA key named ES384":   withJWKS(keySet(t, jwk(t, p256Key.Public(), kid(t, p256Key), "ES384"))),
		"a key with no algorithm":    withJWKS(keySet(t, jwk(t, rsaKey.Public(), kid(t, rsaKey), ""))),
		"a key with a certificate":   withJWKS(keySet(t, withMember(t, public, "x5c", []string{"AAAA"}))),
		"a member beside the keys":   withJWKS(`{"keys":[` + string(public) + `],"private":"x"}`),
		"a key of an unknown type":   withJWKS(keySet(t, json.RawMessage(`{"kty":"XYZ","kid":"x","alg":"RS256"}`))),
		"a key with an unknown name": withJWKS(keySet(t, withMember(t, public, "secret", "x"))),
	} {
		t.Run(name, func(t *testing.T) {
			if err := discovery.Check(data, issuer); err == nil {
				t.Fatalf("admits %v", data)
			}
		})
	}

	if err := discovery.Check(withJWKS(keySet(t, public)), issuer); err != nil {
		t.Fatalf("refuses a key set of one public key: %v", err)
	}
	if err := discovery.Check(withConfiguration(func(d *renderedConfiguration) { d.SigningAlgs = nil }), issuer); err != nil {
		t.Fatalf("refuses a discovery document by a member it does not check: %v", err)
	}
}

func TestItLinksNeitherControllerRuntimeNorTypedClients(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", "go.lodia.io/lodia/internal/discovery").Output()
	if err != nil {
		t.Fatal(err)
	}
	var seen int
	for dep := range strings.Lines(string(out)) {
		dep = strings.TrimSpace(dep)
		seen++
		if strings.HasPrefix(dep, "sigs.k8s.io/controller-runtime") || strings.HasPrefix(dep, "k8s.io/client-go/kubernetes") {
			t.Errorf("internal/discovery links %s", dep)
		}
	}
	if seen == 0 {
		t.Fatal("go list found no package")
	}
}
