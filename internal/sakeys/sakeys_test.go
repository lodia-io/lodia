// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package sakeys_test

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"slices"
	"testing"

	"github.com/go-jose/go-jose/v4"

	"go.lodia.io/lodia/internal/sakeys"
)

var (
	rsaKey  = mustRSA(2048)
	p256Key = mustECDSA(elliptic.P256())
	p384Key = mustECDSA(elliptic.P384())
	p521Key = mustECDSA(elliptic.P521())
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

func pkix(t *testing.T, key crypto.Signer) []byte {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func publicPEM(t *testing.T, key crypto.Signer) []byte {
	t.Helper()
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pkix(t, key)})
}

func kid(t *testing.T, key crypto.Signer) string {
	t.Helper()
	sum := sha256.Sum256(pkix(t, key))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func ids(keys []sakeys.Key) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.ID
	}
	return out
}

func sorted(ids ...string) []string {
	slices.Sort(ids)
	return ids
}

func TestEachKeyHasKubeAPIServersIDAndItsAlgorithm(t *testing.T) {
	for _, c := range []struct {
		name string
		key  crypto.Signer
		alg  jose.SignatureAlgorithm
	}{
		{"RSA", rsaKey, jose.RS256},
		{"P-256", p256Key, jose.ES256},
		{"P-384", p384Key, jose.ES384},
		{"P-521", p521Key, jose.ES512},
	} {
		t.Run(c.name, func(t *testing.T) {
			set, err := sakeys.Load(map[string][]byte{"signing.key": privatePEM(t, c.key)})
			if err != nil {
				t.Fatal(err)
			}
			want := sakeys.Key{ID: kid(t, c.key), Algorithm: c.alg, Public: c.key.Public(), PKIX: pkix(t, c.key)}
			got := set.SigningKey
			if got.ID != want.ID || got.Algorithm != want.Algorithm || !bytes.Equal(got.PKIX, want.PKIX) {
				t.Fatalf("signing key = %s %s, want %s %s", got.ID, got.Algorithm, want.ID, want.Algorithm)
			}
			if !c.key.Public().(interface{ Equal(crypto.PublicKey) bool }).Equal(got.Public) {
				t.Fatal("the signing key's public key is not the private key's")
			}
			if !c.key.Public().(interface{ Equal(crypto.PublicKey) bool }).Equal(set.Signing.Public()) {
				t.Fatal("Signing is not the private key")
			}
			if len(set.Keys) != 1 || set.Keys[0].ID != want.ID {
				t.Fatalf("keys = %v", ids(set.Keys))
			}
		})
	}
}

func TestPrivateKeyFormats(t *testing.T) {
	sec1, err := x509.MarshalECPrivateKey(p384Key)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		pem  []byte
		key  crypto.Signer
	}{
		{"PKCS#8 RSA", privatePEM(t, rsaKey), rsaKey},
		{"PKCS#8 ECDSA", privatePEM(t, p256Key), p256Key},
		{"PKCS#1 RSA", pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)}), rsaKey},
		{"SEC1 ECDSA", pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1}), p384Key},
	} {
		t.Run(c.name, func(t *testing.T) {
			set, err := sakeys.Load(map[string][]byte{"signing.key": c.pem})
			if err != nil {
				t.Fatal(err)
			}
			if set.SigningKey.ID != kid(t, c.key) {
				t.Fatalf("signing key %s, want %s", set.SigningKey.ID, kid(t, c.key))
			}
		})
	}
}

func TestTheSetIsTheSigningKeyAndEveryVerificationKeyOncePerIDInIDOrder(t *testing.T) {
	set, err := sakeys.Load(map[string][]byte{
		"signing.key":    privatePEM(t, rsaKey),
		"verify-k1.pub":  publicPEM(t, rsaKey),
		"verify-k2.pub":  publicPEM(t, p256Key),
		"verify-dup.pub": publicPEM(t, p256Key),
		"verify-k3.pub":  publicPEM(t, p384Key),
		"verify-k4.pem":  []byte("ignored"),
		"k5.pub":         []byte("ignored"),
		"README":         []byte("ignored"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := sorted(kid(t, rsaKey), kid(t, p256Key), kid(t, p384Key)); !slices.Equal(ids(set.Keys), want) {
		t.Fatalf("keys = %v, want %v", ids(set.Keys), want)
	}
	if set.SigningKey.ID != kid(t, rsaKey) {
		t.Fatalf("signs with %s", set.SigningKey.ID)
	}
	for _, k := range set.Keys {
		if k.Algorithm == "" || k.Public == nil || len(k.PKIX) == 0 {
			t.Fatalf("key %s lacks its algorithm, public key or DER", k.ID)
		}
	}
}

func TestASetThatDoesNotLoad(t *testing.T) {
	ed, edPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edDER, err := x509.MarshalPKIXPublicKey(ed)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name    string
		entries map[string][]byte
	}{
		{"no signing key", map[string][]byte{"verify-k2.pub": publicPEM(t, p256Key)}},
		{"garbage signing key", map[string][]byte{"signing.key": []byte("not a key")}},
		{"two private keys", map[string][]byte{"signing.key": append(privatePEM(t, rsaKey), privatePEM(t, p256Key)...)}},
		{"public key as signing key", map[string][]byte{"signing.key": publicPEM(t, rsaKey)}},
		{"RSA 1024", map[string][]byte{"signing.key": privatePEM(t, mustRSA(1024))}},
		{"P-224", map[string][]byte{"signing.key": privatePEM(t, mustECDSA(elliptic.P224()))}},
		{"Ed25519", map[string][]byte{"signing.key": privatePEM(t, edPrivate)}},
		{"garbage verification key", map[string][]byte{"signing.key": privatePEM(t, p256Key), "verify-k1.pub": []byte("-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n")}},
		{"private key as verification key", map[string][]byte{"signing.key": privatePEM(t, p256Key), "verify-k1.pub": privatePEM(t, rsaKey)}},
		{"Ed25519 verification key", map[string][]byte{"signing.key": privatePEM(t, p256Key), "verify-k1.pub": pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: edDER})}},
		{"RSA 1024 verification key", map[string][]byte{"signing.key": privatePEM(t, p256Key), "verify-k1.pub": publicPEM(t, mustRSA(1024))}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if set, err := sakeys.Load(c.entries); err == nil {
				t.Fatalf("loaded %v", ids(set.Keys))
			}
		})
	}
}

func TestIsKeyFile(t *testing.T) {
	for name, want := range map[string]bool{
		"signing.key":   true,
		"verify-a.pub":  true,
		"verify-.pub":   true,
		"verify-a.pem":  false,
		"a.pub":         false,
		"..data":        false,
		"..signing.key": false,
		"signing.key2":  false,
	} {
		if got := sakeys.IsKeyFile(name); got != want {
			t.Errorf("IsKeyFile(%q) = %t, want %t", name, got, want)
		}
	}
}
