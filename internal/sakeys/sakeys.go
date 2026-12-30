// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package sakeys reads a tenant's ServiceAccount keys from its Secret <cp>-sa-keys.
package sakeys

import (
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/go-jose/go-jose/v4"
)

const (
	// signingKeyFile repeats api/v1alpha1's SigningKeyKey, since lodia-signer does not link the API package.
	signingKeyFile   = "signing.key"
	verifyKeyPattern = "verify-*.pub"

	// Algorithm is RS256, which OIDC makes mandatory, so that every federation partner accepts it.
	Algorithm = jose.RS256
	// Bits are the least that a key has, and what Lodia makes.
	Bits = 2048
)

var errOtherKind = errors.New("must be an RSA key")

type Key struct {
	ID     string
	Public crypto.PublicKey
	PKIX   []byte
}

type Set struct {
	Signing    crypto.Signer
	SigningKey Key
	// Keys are the public keys to publish, the signing key's among them.
	Keys []Key
}

func IsKeyFile(name string) bool {
	if name == signingKeyFile {
		return true
	}
	ok, _ := path.Match(verifyKeyPattern, name)
	return ok
}

func Load(entries map[string][]byte) (*Set, error) {
	raw, ok := entries[signingKeyFile]
	if !ok {
		return nil, errors.New(signingKeyFile + " is missing")
	}
	private, err := parsePrivateKey(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", signingKeyFile, err)
	}
	signing, err := newKey(private.Public())
	if err != nil {
		return nil, fmt.Errorf("%s: %w", signingKeyFile, err)
	}

	keys := []Key{signing}
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		if name == signingKeyFile || !IsKeyFile(name) {
			continue
		}
		public, err := parsePublicKey(entries[name])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		key, err := newKey(public)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if !slices.ContainsFunc(keys, func(k Key) bool { return k.ID == key.ID }) {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b Key) int { return strings.Compare(a.ID, b.ID) })

	return &Set{Signing: private, SigningKey: signing, Keys: keys}, nil
}

// newKey gives the ID that kube-apiserver's keyIDFromPublicKey gives, so that a token of a static --service-account-signing-key-file still verifies.
func newKey(public crypto.PublicKey) (Key, error) {
	if err := Check(public); err != nil {
		return Key{}, err
	}
	der, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		return Key{}, err
	}
	// The public key that a private key gives points into it, and would keep it in memory.
	parsed, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return Key{}, err
	}
	sum := sha256.Sum256(der)
	return Key{ID: base64.RawURLEncoding.EncodeToString(sum[:]), Public: parsed, PKIX: der}, nil
}

// Check says why public signs no token.
func Check(public crypto.PublicKey) error {
	key, ok := public.(*rsa.PublicKey)
	if !ok {
		return errOtherKind
	}
	if bits := key.N.BitLen(); bits < Bits {
		return fmt.Errorf("RSA key of %d bits, want at least %d", bits, Bits)
	}
	return nil
}

func parsePrivateKey(raw []byte) (crypto.Signer, error) {
	block, err := onePEMBlock(raw)
	if err != nil {
		return nil, err
	}
	if block.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("PEM block %q is not a PKCS #8 private key", block.Type)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	signer, ok := key.(*rsa.PrivateKey)
	if !ok {
		return nil, errOtherKind
	}
	return signer, nil
}

func parsePublicKey(raw []byte) (crypto.PublicKey, error) {
	block, err := onePEMBlock(raw)
	if err != nil {
		return nil, err
	}
	if block.Type != "PUBLIC KEY" {
		return nil, fmt.Errorf("PEM block %q is not a PKIX public key", block.Type)
	}
	return x509.ParsePKIXPublicKey(block.Bytes)
}

func onePEMBlock(raw []byte) (*pem.Block, error) {
	block, rest := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("no PEM block")
	}
	if next, _ := pem.Decode(rest); next != nil {
		return nil, errors.New("more than one PEM block")
	}
	return block, nil
}
