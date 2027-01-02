// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	publicdiscovery "go.lodia.io/lodia/internal/discovery"
)

func TestAnEventOfTheWritePolicyEnqueuesTheTenantsWhosePublicIssuerIsWantedOrListed(t *testing.T) {
	t.Parallel()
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

	p := &Parts{Client: fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(wants, back, neither).Build(), DiscoveryURL: url}
	var got []string
	for _, req := range p.publishing(t.Context(), nil) {
		got = append(got, req.String())
	}
	slices.Sort(got)
	if want := []string{"a/dev", "b/dev"}; !slices.Equal(got, want) {
		t.Errorf("publishing enqueues %v, want %v", got, want)
	}
}

func TestPKIIsToldEachIssuerWhoseTokensSomebodyOutsideMayCheck(t *testing.T) {
	t.Parallel()
	const url = "https://oidc.example.com"
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "uid-a"}, Spec: lodiav1alpha1.ControlPlaneSpec{ServiceAccount: &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}}}
	stopped := new(metav1.Now())
	cp.Status.ServiceAccount.Issuers = []lodiav1alpha1.ServiceAccountIssuer{{URL: defaultIssuer(cp)}, {URL: "https://id.example.com", StoppedSigningTime: stopped}, {URL: url + "/uid-a", StoppedSigningTime: stopped}}
	document := func(uid string, change func(*corev1.ConfigMap)) *corev1.ConfigMap {
		doc := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: uid, Namespace: "lodia-discovery", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, publicdiscovery.ControlPlaneNamespaceLabel: cp.Namespace}}}
		change(doc)
		return doc
	}
	for _, c := range []struct {
		name, url string
		document  func(*corev1.ConfigMap)
		public    string
		documents bool
		served    []string
	}{
		{"with documents", url, func(*corev1.ConfigMap) {}, url + "/uid-a", true, []string{"https://id.example.com"}},
		{"with documents that are being deleted", url, func(doc *corev1.ConfigMap) {
			doc.Finalizers, doc.DeletionTimestamp = []string{"example.com/held"}, stopped
		}, url + "/uid-a", false, []string{"https://id.example.com"}},
		{"after the platform's URL has changed, whose issuer signs nothing yet", "https://new.example.com", func(*corev1.ConfigMap) {}, "", false, []string{"https://id.example.com", url + "/uid-a"}},
		{"without the platform's URL", "", func(*corev1.ConfigMap) {}, "", false, []string{"https://id.example.com", url + "/uid-a"}},
	} {
		p := &Parts{Client: fake.NewClientBuilder().WithObjects(document("uid-a", c.document), document("uid-of-a-predecessor", func(*corev1.ConfigMap) {})).Build(), DiscoveryURL: c.url, DiscoveryNamespace: "lodia-discovery"}
		got, err := p.Issuers(t.Context(), cp)
		if err != nil {
			t.Fatal(err)
		}
		var public string
		if got.Public != nil {
			public = got.Public.URL
		}
		var served []string
		for _, issuer := range got.Served {
			served = append(served, issuer.URL)
			if !issuer.StoppedSigningTime.Equal(stopped) {
				t.Errorf("%s: %s has stopped at %v, want %s", c.name, issuer.URL, issuer.StoppedSigningTime, stopped)
			}
		}
		if public != c.public || !slices.Equal(served, c.served) || (got.Documents != nil) != c.documents || c.documents && got.Documents.Name != "uid-a" {
			t.Errorf("%s: PKI is told the public issuer %q with %v, and %v, want %q with documents: %t, and %v", c.name, public, got.Documents, served, c.public, c.documents, c.served)
		}
	}
}
