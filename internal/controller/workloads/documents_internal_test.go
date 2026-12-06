// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestAnEventOfTheWritePolicyEnqueuesTheTenantsWhosePublicIssuerIsWantedOrListed(t *testing.T) {
	const url = "https://id.example.com/lodia"
	wants := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "dev", UID: "a-dev"},
		Spec:       lodiav1alpha1.ControlPlaneSpec{ServiceAccount: &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}},
	}
	back := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "b", Name: "dev", UID: "b-dev"}}
	back.Status.ServiceAccount.Issuers = []lodiav1alpha1.ServiceAccountIssuer{
		{URL: defaultIssuer(back)},
		{URL: url + "/b-dev", StoppedSigningTime: new(metav1.NewTime(at))},
	}
	neither := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "c", Name: "dev", UID: "c-dev"}}
	neither.Status.ServiceAccount.Issuers = []lodiav1alpha1.ServiceAccountIssuer{{URL: defaultIssuer(neither)}}

	r := &Reconciler{Client: fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(wants, back, neither).Build(), DiscoveryURL: url}
	var got []string
	for _, req := range r.publishing(t.Context(), nil) {
		got = append(got, req.String())
	}
	slices.Sort(got)
	if want := []string{"a/dev", "b/dev"}; !slices.Equal(got, want) {
		t.Errorf("publishing enqueues %v, want %v", got, want)
	}
}
