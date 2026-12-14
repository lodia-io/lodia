// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func TestADriverWhoseTenantRefusesTheCheckIsCompletingWithTheRefusal(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	bound := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, ObservedGeneration: 1, Message: allBound}
	url, asked := stubTenant(t, answerEmpty, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden))
	tn := tenantWith(t, url, bound, stampedBundle(t, stamp), stamp)
	ca, err := certs.NewCA("client-ca@2", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	tn.cas = map[string]*certs.Certificate{clientCA: ca}
	access, err := acceptingReconciler().access(t.Context(), tn)
	if err == nil || access.Reason != lodiav1alpha1.ReasonRefused || asked() == 0 {
		t.Fatalf("AccessReady is %+v after the tenant refused the check: %v", access, err)
	}
	o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "rotate", UID: "rotate-uid"}}
	status := tn.stageOf(o, rotated{request: request{uid: o.UID, distrust: stamp}})
	if status.ready.Reason != lodiav1alpha1.ReasonCompleting || !strings.Contains(status.ready.Message, "the tenant refuses the check of its kube-system/extension-apiserver-authentication") {
		t.Errorf("the driver reads %s: %s", status.ready.Reason, status.ready.Message)
	}
}

func TestADriverOfTheRequestCAWhoseTenantRefusesTheCheckIsCompletingWithTheRefusal(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	bound := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, ObservedGeneration: 1, Message: allBound}
	url, asked := stubTenant(t, answerEmpty, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden))
	client, err := certs.NewCA("client-ca@2", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	requests, err := certs.NewCA("kubeconfig-requests-ca@2", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	bundle := stampedBundle(t, stamp)
	if bundle.Data[lodiav1alpha1.CACertKey], err = certs.Bundle(client.Cert, requests.Cert); err != nil {
		t.Fatal(err)
	}
	tn := tenantWith(t, url, bound, bundle, stamp)
	tn.cas = map[string]*certs.Certificate{clientCA: client}
	content, err := tlsContent(requests)
	if err != nil {
		t.Fatal(err)
	}
	o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "rotate", UID: "rotate-uid"}}
	q := request{uid: o.UID, distrust: stamp}
	q.into(content)
	tn.existing[tn.name("cakey-"+requestCA)] = &corev1.Secret{Data: content}
	access, err := acceptingReconciler().access(t.Context(), tn)
	if err == nil || access.Reason != lodiav1alpha1.ReasonRefused || asked() == 0 {
		t.Fatalf("AccessReady is %+v after the tenant refused the check: %v", access, err)
	}
	status := tn.requestStageOf(o, rotated{request: q})
	if status.ready.Reason != lodiav1alpha1.ReasonCompleting || !strings.Contains(status.ready.Message, "the tenant refuses the check of its kube-system/extension-apiserver-authentication") {
		t.Errorf("the driver reads %s: %s", status.ready.Reason, status.ready.Message)
	}
}

func TestAStagedClientCAIsUsedOnlyBeforeItsEndAndWithASignerOfItsOwn(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	newCA := func(name string) *certs.Certificate {
		ca, err := certs.NewCA(name, now, 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return ca
	}
	issue := func(ca *certs.Certificate, isCA bool) *certs.Certificate {
		c, err := ca.Issue(certs.Profile{CommonName: "kubelet-signer@2", CA: isCA}, now, 48*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	ca, other := newCA("client-ca@2"), newCA("client-ca@3")
	signer := issue(ca, true)
	unlimited, err := ca.Certify(other.Cert, ca.Cert.NotAfter)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		signer *certs.Certificate
		at     time.Time
		usable bool
	}{
		{"its own signer", signer, now, true},
		{"its own signer, a second before the CA's end", signer, ca.Cert.NotAfter.Add(-time.Second), true},
		{"its own signer, at the CA's end", signer, ca.Cert.NotAfter, false},
		{"its own signer, a day past the CA's end", signer, ca.Cert.NotAfter.Add(24 * time.Hour), false},
		{"a certificate that is no CA", issue(ca, false), now, false},
		{"a CA that may sign further CAs", &certs.Certificate{Cert: unlimited, Key: other.Key}, now, false},
		{"a signer of another CA", issue(other, true), now, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			content, err := tlsContent(ca)
			if err != nil {
				t.Fatal(err)
			}
			if content[signerCertKey], err = certs.CertPEM(c.signer.Cert); err != nil {
				t.Fatal(err)
			}
			if content[signerKeyKey], err = certs.KeyPEM(c.signer.Key); err != nil {
				t.Fatal(err)
			}
			staged, stagedSigner := newTenant(&lodiav1alpha1.ControlPlane{}, c.at).readStaged(&corev1.Secret{Data: content})
			if (staged != nil) != c.usable || (stagedSigner != nil) != c.usable {
				t.Errorf("the staged client CA is taken for usable: %t, its signer: %t, want %t", staged != nil, stagedSigner != nil, c.usable)
			}
		})
	}
}
