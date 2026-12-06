// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package sakeys reads a tenant's ServiceAccount keys from the entries of its
// Secret <cp>-sa-keys: the signing key, the verification keys published beside
// it, and the key ID of each.
package sakeys

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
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
	// signingKeyFile is api/v1alpha1's SigningKeyKey, which a test pins: the
	// signer does not import the API package.
	signingKeyFile    = "signing.key"
	verifyKeyPattern  = "verify-*.pub"
	minRSAKeySizeBits = 2048
)

// Key is a public key of the set.
type Key struct {
	ID        string
	Algorithm jose.SignatureAlgorithm
	Public    crypto.PublicKey
	// PKIX is the key's DER.
	PKIX []byte
}

// Set is what the entries of <cp>-sa-keys hold.
type Set struct {
	Signing    crypto.Signer
	SigningKey Key
	// Keys holds the signing key's public key and every verification key, one
	// per ID, ordered by ID.
	Keys []Key
}

// IsKeyFile reports whether Load reads the entry of that name.
func IsKeyFile(name string) bool {
	if name == signingKeyFile {
		return true
	}
	ok, _ := path.Match(verifyKeyPattern, name)
	return ok
}

// Load reads the set from entries by name: signing.key, exactly one PEM
// private key, and every verify-*.pub, a PEM PKIX public key; any other entry
// is ignored.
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

// newKey derives the kid as kube-apiserver's keyIDFromPublicKey does, so
// tokens signed by a static --service-account-signing-key-file keep verifying.
func newKey(public crypto.PublicKey) (Key, error) {
	alg, err := Algorithm(public)
	if err != nil {
		return Key{}, err
	}
	der, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		return Key{}, err
	}
	sum := sha256.Sum256(der)
	return Key{ID: base64.RawURLEncoding.EncodeToString(sum[:]), Algorithm: alg, Public: public, PKIX: der}, nil
}

// Algorithm is the algorithm a key signs with, or why the set refuses it.
func Algorithm(public crypto.PublicKey) (jose.SignatureAlgorithm, error) {
	switch k := public.(type) {
	case *rsa.PublicKey:
		if k.N.BitLen() < minRSAKeySizeBits {
			return "", fmt.Errorf("RSA key of %d bits, want at least %d", k.N.BitLen(), minRSAKeySizeBits)
		}
		return jose.RS256, nil
	case *ecdsa.PublicKey:
		switch k.Curve {
		case elliptic.P256():
			return jose.ES256, nil
		case elliptic.P384():
			return jose.ES384, nil
		case elliptic.P521():
			return jose.ES512, nil
		default:
			return "", fmt.Errorf("unsupported ECDSA curve %s", k.Params().Name)
		}
	default:
		return "", fmt.Errorf("unsupported key type %T", public)
	}
}

func parsePrivateKey(raw []byte) (crypto.Signer, error) {
	block, err := onePEMBlock(raw)
	if err != nil {
		return nil, err
	}
	var key any
	switch block.Type {
	case "PRIVATE KEY":
		key, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	case "RSA PRIVATE KEY":
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	case "EC PRIVATE KEY":
		key, err = x509.ParseECPrivateKey(block.Bytes)
	default:
		return nil, fmt.Errorf("PEM block %q is not a private key", block.Type)
	}
	if err != nil {
		return nil, err
	}
	signer, ok := key.(crypto.Signer)
	if !ok {
		return nil, fmt.Errorf("unsupported key type %T", key)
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
