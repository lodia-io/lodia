// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package signer

import (
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/go-jose/go-jose/v4"
	externaljwtv1 "k8s.io/externaljwt/apis/v1"

	"go.lodia.io/lodia/internal/sakeys"
)

const kubeletDataLink = "..data"

type keySet struct {
	signer     jose.Signer
	signingKID string
	keys       []*externaljwtv1.Key
	loadedAt   time.Time
}

func (s *keySet) kids() []string {
	kids := make([]string, len(s.keys))
	for i, k := range s.keys {
		kids[i] = k.GetKeyId()
	}
	return kids
}

func loadKeySet(dir string) (*keySet, error) {
	// The kubelet swaps a Secret volume by pointing ..data at a new directory;
	// reading every file through one resolved ..data keeps a swap from mixing
	// two versions of the Secret.
	if resolved, err := filepath.EvalSymlinks(filepath.Join(dir, kubeletDataLink)); err == nil {
		dir = resolved
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	entries := map[string][]byte{}
	for _, e := range dirEntries {
		if !sakeys.IsKeyFile(e.Name()) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		entries[e.Name()] = raw
	}
	set, err := sakeys.Load(entries)
	if err != nil {
		return nil, err
	}

	signer, err := jose.NewSigner(
		jose.SigningKey{Algorithm: set.SigningKey.Algorithm, Key: jose.JSONWebKey{Key: set.Signing, KeyID: set.SigningKey.ID}},
		(&jose.SignerOptions{}).WithType("JWT"),
	)
	if err != nil {
		return nil, err
	}
	keys := make([]*externaljwtv1.Key, len(set.Keys))
	for i, k := range set.Keys {
		keys[i] = &externaljwtv1.Key{KeyId: k.ID, Key: k.PKIX}
	}
	return &keySet{signer: signer, signingKID: set.SigningKey.ID, keys: keys}, nil
}
