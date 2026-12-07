// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package sakeystest makes the keys and files of a ServiceAccount key set for
// tests, and each key's ID as kube-apiserver computes it, apart from the code
// under test. It belongs to test files.
package sakeystest

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"testing"

	"go.lodia.io/lodia/internal/certs"
)

func RSAKey(bits int) *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		panic(err)
	}
	return k
}

func ECDSAKey(c elliptic.Curve) *ecdsa.PrivateKey {
	k, err := ecdsa.GenerateKey(c, rand.Reader)
	if err != nil {
		panic(err)
	}
	return k
}

func PrivatePEM(t testing.TB, key crypto.Signer) []byte {
	t.Helper()
	out, err := certs.KeyPEM(key)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func PKIX(t testing.TB, key crypto.Signer) []byte {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func PublicPEM(t testing.TB, key crypto.Signer) []byte {
	t.Helper()
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: PKIX(t, key)})
}

// KID is kube-apiserver's key ID: the unpadded base64url SHA-256 of the
// public key's DER.
func KID(t testing.TB, key crypto.Signer) string {
	t.Helper()
	sum := sha256.Sum256(PKIX(t, key))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}
