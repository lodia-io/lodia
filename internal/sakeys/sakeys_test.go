// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package sakeys_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"slices"
	"testing"

	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/sakeys/sakeystest"
)

var firstKey, secondKey, thirdKey = sakeystest.RSAKey(sakeys.Bits), sakeystest.RSAKey(sakeys.Bits), sakeystest.RSAKey(sakeys.Bits)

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

func TestTheSigningKeyHasKubeAPIServersID(t *testing.T) {
	set, err := sakeys.Load(map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, firstKey)})
	if err != nil {
		t.Fatal(err)
	}
	got := set.SigningKey
	if want := sakeystest.KID(t, firstKey); got.ID != want || !bytes.Equal(got.PKIX, sakeystest.PKIX(t, firstKey)) {
		t.Fatalf("signing key = %s, want %s", got.ID, want)
	}
	if !firstKey.PublicKey.Equal(got.Public) {
		t.Fatal("the signing key's public key is not the private key's")
	}
	if !firstKey.PublicKey.Equal(set.Signing.Public()) {
		t.Fatal("Signing is not the private key")
	}
	if got.Public == set.Signing.Public() {
		t.Error("the signing key's public key is a part of the private key")
	}
	if len(set.Keys) != 1 || set.Keys[0].ID != got.ID {
		t.Fatalf("keys = %v", ids(set.Keys))
	}
}

func TestTheSetIsTheSigningKeyAndEveryVerificationKeyOncePerIDInIDOrder(t *testing.T) {
	set, err := sakeys.Load(map[string][]byte{
		"signing.key":    sakeystest.PrivatePEM(t, firstKey),
		"verify-k1.pub":  sakeystest.PublicPEM(t, firstKey),
		"verify-k2.pub":  sakeystest.PublicPEM(t, secondKey),
		"verify-dup.pub": sakeystest.PublicPEM(t, secondKey),
		"verify-k3.pub":  sakeystest.PublicPEM(t, thirdKey),
		"verify-k4.pem":  []byte("ignored"),
		"k5.pub":         []byte("ignored"),
		"README":         []byte("ignored"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := sorted(sakeystest.KID(t, firstKey), sakeystest.KID(t, secondKey), sakeystest.KID(t, thirdKey)); !slices.Equal(ids(set.Keys), want) {
		t.Fatalf("keys = %v, want %v", ids(set.Keys), want)
	}
	if set.SigningKey.ID != sakeystest.KID(t, firstKey) {
		t.Fatalf("signs with %s", set.SigningKey.ID)
	}
	for _, k := range set.Keys {
		if k.Public == nil || len(k.PKIX) == 0 {
			t.Fatalf("key %s lacks its public key or DER", k.ID)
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
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name    string
		entries map[string][]byte
	}{
		{"no signing key", map[string][]byte{"verify-k2.pub": sakeystest.PublicPEM(t, secondKey)}},
		{"garbage signing key", map[string][]byte{"signing.key": []byte("not a key")}},
		{"two private keys", map[string][]byte{"signing.key": append(sakeystest.PrivatePEM(t, firstKey), sakeystest.PrivatePEM(t, secondKey)...)}},
		{"public key as signing key", map[string][]byte{"signing.key": sakeystest.PublicPEM(t, firstKey)}},
		{"RSA 1024", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, sakeystest.RSAKey(1024))}},
		{"PKCS#1", map[string][]byte{"signing.key": pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(firstKey)})}},
		{"ECDSA", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, ecKey)}},
		{"Ed25519", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, edPrivate)}},
		{"garbage verification key", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": []byte("-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n")}},
		{"private key as verification key", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": sakeystest.PrivatePEM(t, firstKey)}},
		{"ECDSA verification key", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": sakeystest.PublicPEM(t, ecKey)}},
		{"Ed25519 verification key", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: edDER})}},
		{"RSA 1024 verification key", map[string][]byte{"signing.key": sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": sakeystest.PublicPEM(t, sakeystest.RSAKey(1024))}},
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
