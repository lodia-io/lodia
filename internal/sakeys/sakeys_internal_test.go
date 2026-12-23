// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package sakeys

import (
	"testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestTheSetReadsTheKeyPKIWrites(t *testing.T) {
	if signingKeyFile != lodiav1alpha1.SigningKeyKey {
		t.Errorf("the set reads %s, and the signing key is written under %s", signingKeyFile, lodiav1alpha1.SigningKeyKey)
	}
}
