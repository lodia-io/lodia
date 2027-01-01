// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package contract_test

import (
	"testing"

	"go.lodia.io/lodia/internal/contract"
)

func TestEtcdCertificateSecretNamesParseBack(t *testing.T) {
	for _, role := range contract.EtcdCertificateRoles() {
		for _, generation := range []int{1, 12} {
			name := contract.EtcdCertificateSecretName("dev", role, generation)
			if g, ok := contract.ParseEtcdCertificateSecretName("dev", name); !ok || g != generation {
				t.Errorf("%s parses as %d %t", name, g, ok)
			}
		}
	}
	for _, name := range []string{"dev-etcd-ca", "dev-etcd-backup", "dev-etcd-ca-0", "dev-etcd-ca-01", "dev-etcd-ca-x", "dev-etcd-ca-1-1", "prod-etcd-ca-1", "dev-etcd-ca-"} {
		if g, ok := contract.ParseEtcdCertificateSecretName("dev", name); ok {
			t.Errorf("%s parses as %d", name, g)
		}
	}
	roles := contract.EtcdCertificateRoles()
	roles[0] = "changed"
	if contract.EtcdCertificateRoles()[0] != contract.EtcdCARole {
		t.Error("an importer changed the etcd certificate roles")
	}
}

func TestAClaimBelongsToTheMemberThatItIsNamedFor(t *testing.T) {
	for ordinal, claim := range map[int]string{0: "data-dev-etcd-0", 7: "data-dev-etcd-7", 10: "data-dev-etcd-10", 12: "data-dev-etcd-12"} {
		if got := contract.EtcdClaimName("dev", ordinal); got != claim {
			t.Errorf("the claim of member %d is %s, want %s", ordinal, got, claim)
		}
		if got, ok := contract.EtcdClaimOrdinal("dev", claim); !ok || got != ordinal {
			t.Errorf("%s belongs to member %d %t, want %d", claim, got, ok, ordinal)
		}
	}
	for _, claim := range []string{
		"data-prod-etcd-0", "data-dev-etcd-etcd-0", "data-dev-0", "dev-etcd-0", "dev-etcd-dev-etcd-0", "wal-dev-etcd-0", "0",
		"data-dev-etcd-", "data-dev-etcd-01", "data-dev-etcd--1", "data-dev-etcd-+1", "data-dev-etcd-1-1", "data-dev-etcd-x",
	} {
		if got, ok := contract.EtcdClaimOrdinal("dev", claim); ok {
			t.Errorf("%s is taken for the claim of member %d", claim, got)
		}
	}
}
