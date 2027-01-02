// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/discovery"
)

func TestTheNextKeySignsOnceWhoeverChecksItsTokensHasIt(t *testing.T) {
	t.Parallel()
	written := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	at := func(ago time.Duration) []metav1.ManagedFieldsEntry {
		return []metav1.ManagedFieldsEntry{{Time: &metav1.Time{Time: written.Add(ago)}}}
	}
	documents := func(ago time.Duration, ids string) *metav1.PartialObjectMetadata {
		return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{discovery.KeyIDsAnnotation: ids}, ManagedFields: at(ago)}}
	}
	signing, stopped := lodiav1alpha1.ServiceAccountIssuer{}, lodiav1alpha1.ServiceAccountIssuer{StoppedSigningTime: new(metav1.NewTime(written))}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{ManagedFields: at(0)}}
	for _, c := range []struct {
		name    string
		issuers Issuers
		want    time.Duration
	}{
		{"nobody outside checks one", Issuers{}, 5 * time.Minute},
		{"the owner serves the documents", Issuers{Served: []lodiav1alpha1.ServiceAccountIssuer{stopped, signing}}, 65 * time.Minute},
		{"the owner served the documents of an issuer that signs no more", Issuers{Served: []lodiav1alpha1.ServiceAccountIssuer{stopped}}, 5 * time.Minute},
		{"Lodia serves the documents", Issuers{Public: &signing, Documents: documents(time.Second, "old next")}, 65*time.Minute + time.Second},
		{"Lodia wrote the documents late", Issuers{Public: &signing, Documents: documents(2*time.Hour, "old next")}, 185 * time.Minute},
		{"the documents lack the key", Issuers{Public: &signing, Documents: documents(0, "old nextone")}, 0},
		{"there are no documents", Issuers{Public: &signing}, 0},
		{"Lodia serves the documents of an issuer that signs no more", Issuers{Public: &stopped, Documents: documents(0, "old")}, 5 * time.Minute},
		{"the Secret has been put back since the documents were written", Issuers{Public: &signing, Documents: documents(-2*time.Hour, "old next")}, 5 * time.Minute},
	} {
		want := time.Time{}
		if c.want != 0 {
			want = written.Add(time.Second + c.want)
		}
		if got := c.issuers.known(secret, "next", 5*time.Minute); !got.Equal(want) {
			t.Errorf("%s: the next key signs at %s, want %s", c.name, got, want)
		}
	}
}
