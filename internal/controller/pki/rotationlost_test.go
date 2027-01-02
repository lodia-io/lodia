// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"crypto/x509"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func expectKeyMissing(t *testing.T, cp *lodiav1alpha1.ControlPlane, part string) {
	t.Helper()
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonKeyMissing || !strings.Contains(c.Message, part) {
		t.Errorf("CertificatesReady is %s: %q, want KeyMissing naming %q", c.Reason, c.Message, part)
	}
}

func loseKey(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	updateSecret(t, cp, "dev-cakey-client", func(s *corev1.Secret) { s.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost") })
}

const (
	clientCALost   = "Secret dev-cakey-client is lost or cannot be read: put its newest copy back, or have a CredentialRotation of ClientCA with ifLost Replace, which "
	noMoreThanThat = "costs no more than a rotation of one that is there"
	signerLost     = "Secrets dev-kubelet-signer and dev-client-ca are lost or cannot be read: put the newest copy of the first back, or without one the second, or have a CredentialRotation of KubeletSigner with ifLost Replace and gracePeriodSeconds 0, which cuts every node off at once" + seeRunbook
)

func TestARotationReplacesALostClientCAAndKeepsItsNodes(t *testing.T) {
	t.Parallel()
	for _, loss := range []string{"key", "Secret"} {
		t.Run(loss, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-lost-"+strings.ToLower(loss))
			first := readClientCAs(t, cp)
			leaves := kubeconfigLeaves(t, cp)
			if loss == "key" {
				loseKey(t, cp)
			} else {
				deleteSecrets(t, cp, "dev-cakey-client")
			}
			pass(t, r, clock, cp)
			expectKeyMissing(t, cp, clientCALost)

			o := newRotation(t, cp, "rotate", 0, replacing)
			pass(t, r, clock, cp)
			b := readClientCAs(t, cp)
			if b.ca.Equal(first.ca) || len(b.replaced) != 1 || !b.replaced[0].Equal(first.ca) || !slices.Equal(uidsOn(b.key), []types.UID{o.UID}) {
				t.Fatalf("dev-cakey-client holds %s beside %v for %v, want a new client CA beside the lost one", b.ca.Subject.CommonName, subjects(b.replaced), uidsOn(b.key))
			}
			if b.key.Data["links.crt"] != nil || !containsCert(b.bundle, first.ca) || !containsCert(b.bundle, first.signer) {
				t.Errorf("beside a lost client CA the new one has the links %q and the bundle holds %v, want no link and the old ones", b.key.Data["links.crt"], subjects(b.bundle))
			}
			if got := kubeconfigLeaves(t, cp); !maps.EqualFunc(got, leaves, (*x509.Certificate).Equal) {
				t.Error("a kubeconfig has a certificate of the new client CA before the API servers have its bundle")
			}
			expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != "the old client CA leaves dev-client-ca once Lodia and the control plane's components use the new one"+slow {
				t.Errorf("while no kubeconfig has a certificate of the new client CA the object says %q", message)
			}
			taken(t, r, clock, cp)
			expectKubeconfigsUnder(t, cp, b.ca, clock.Now())
			d := drained(t, r, clock, cp)
			if len(d.replaced) != 0 || containsCert(d.bundle, first.ca) || !containsCert(d.bundle, d.ca) || !containsCert(d.bundle, first.signer) {
				t.Errorf("at the end the bundle holds %v, want the new client CA beside the kubelet signer", subjects(d.bundle))
			}
		})
	}
}

func TestAKubeconfigWhoseCertificateHasEndedDoesNotWaitForTheTrustInTheNewClientCA(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-lost-ended")
	r.SignerPropagation = 10 * 365 * 24 * time.Hour
	loseKey(t, cp)
	clock.SetTime(leafOf(t, secretOf(t, cp, "dev-lodia-kubeconfig")).Cert.NotAfter.Add(time.Minute))
	newRotation(t, cp, "rotate", 0, replacing)
	reconcileOnce(t, r, cp)
	expectKubeconfigsUnder(t, cp, readClientCAs(t, cp).ca, clock.Now())
}

func TestAClientCALostDuringItsRotationGoesOnFromItsNewestCopy(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"begun", "left"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-lost-"+step)
			o := newRotation(t, cp, "rotate", 0)
			s := begun(t, r, clock, cp, o)
			if step == "left" {
				s = drained(t, r, clock, cp)
			}
			copied := s.key.DeepCopy()
			loseKey(t, cp)
			for range 2 {
				reconcileOnce(t, r, cp)
				expectKeyMissing(t, cp, clientCALost)
				want := clientCALost + noMoreThanThat + seeRunbook
				if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
					t.Errorf("the object says %q, want %q", message, want)
				}
			}
			deleteSecrets(t, cp, "dev-cakey-client")
			putBack(t, cp, copied)
			reconcileOnce(t, r, cp)
			expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
			if again := readClientCAs(t, cp); !again.ca.Equal(s.ca) {
				t.Error("the client CA of the copy is not the one that signs")
			}
		})
	}
}

func TestAClientCALostWithItsBundleNamesWhomANewOneRefuses(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-lost-cost")
	first := readClientCAs(t, cp)
	deleteSecrets(t, cp, "dev-cakey-client", "dev-client-ca")
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	want := clientCALost + "refuses the controller manager, the scheduler and Lodia for some minutes" + seeRunbook
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object says %q, want %q", message, want)
	}
	saysReplace(t, o)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if containsCert(s.bundle, first.ca) {
		t.Error("dev-client-ca still trusts the lost client CA, so nobody is refused")
	}
	if !containsCert(s.bundle, first.signer) {
		t.Error("dev-client-ca refuses the nodes")
	}
	expectKubeconfigsUnder(t, cp, s.ca, clock.Now())
}

func TestLodiaKeepsItsKubeconfigsWhileNoBundleCanTellOfTheNewClientCA(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-lost-all")
	first, leaves, bundle := readClientCAs(t, cp), kubeconfigLeaves(t, cp), secretOf(t, cp, "dev-client-ca")
	deleteSecrets(t, cp, "dev-cakey-client", "dev-kubelet-signer", "dev-client-ca")
	o := newRotation(t, cp, "rotate", 0, replacing)
	pass(t, r, clock, cp)
	want := clientCALost + "waits for Secret dev-kubelet-signer or dev-client-ca" + seeRunbook
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object says %q, want %q", message, want)
	}
	kept := func(when string) {
		t.Helper()
		if !maps.EqualFunc(kubeconfigLeaves(t, cp), leaves, (*x509.Certificate).Equal) {
			t.Errorf("%s a kubeconfig has a certificate of a client CA that no API server is told of", when)
		}
	}
	kept("without the bundle")
	putBack(t, cp, bundle)
	reconcileOnce(t, r, cp)
	kept("when the bundle is back")
	if s := readClientCAs(t, cp); s.ca.Equal(first.ca) || !containsCert(s.bundle, s.ca) || !containsCert(s.bundle, first.ca) || !containsCert(s.bundle, first.signer) {
		t.Errorf("once the bundle is back it holds %v, want another client CA beside what it held", subjects(s.bundle))
	}
}

func TestASignerLostInTheGraceIsMadeAgainForItsObjectAndCutsNobodyOff(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-lost-signer-grace")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 7200, ofSigner)
	signerPrepared(t, r, clock, cp, o)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	copied := secretOf(t, cp, "dev-kubelet-signer")
	deleteSecrets(t, cp, "dev-kubelet-signer")
	pass(t, r, clock, cp)
	handedOver(t, r, clock, cp)
	clock.SetTime(sinceOn(t, secretOf(t, cp, "dev-kubelet-signer")).Add(2*time.Hour - time.Second))
	reconcileOnce(t, r, cp)
	s := readClientCAs(t, cp)
	if !containsCert(s.bundle, first.signer) || !containsCert(s.bundle, parseTLS(t, copied).Cert) || s.signer == nil || s.signer.Equal(first.signer) {
		t.Errorf("without its record the bundle holds %v, want every signer that a node can have a certificate of", subjects(s.bundle))
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	newRotation(t, cp, "again", 0, ofSigner)
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); containsCert(s.bundle, first.signer) || containsCert(s.bundle, parseTLS(t, copied).Cert) {
		t.Errorf("another rotation with 0 left the bundle %v", subjects(s.bundle))
	}
}

func TestWithoutTheSignerAndTheBundleOnlyARotationWithZeroThatSaysReplaceGoesOn(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-lost-signer")
	first := readClientCAs(t, cp)
	under := newRotation(t, cp, "under-way", 7200, ofSigner)
	signerBegun(t, r, clock, cp, under)
	deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
	graced := newRotation(t, cp, "graced", 3600, ofSigner)
	wait := func() {
		t.Helper()
		pass(t, r, clock, cp)
		for _, o := range []*lodiav1alpha1.CredentialRotation{under, graced} {
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != signerLost {
				t.Errorf("%s says %q, want %q", o.Name, message, signerLost)
			}
		}
		if secrets := secretsOf(t, cp); secrets["dev-kubelet-signer"] != nil || secrets["dev-client-ca"] != nil {
			t.Fatal("a rotation went on without the signer and the bundle")
		}
	}
	wait()
	silent := newRotation(t, cp, "silent", 0, ofSigner)
	wait()
	if err := k8s.Delete(t.Context(), silent); err != nil {
		t.Fatal(err)
	}

	atOnce := newRotation(t, cp, "at-once", 0, ofSigner, replacing)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if uids := uidsOn(secretOf(t, cp, "dev-kubelet-signer")); !slices.Equal(uids, []types.UID{atOnce.UID, graced.UID, under.UID}) || s.signer != nil || s.next == nil || !containsCert(s.bundle, s.next) || containsCert(s.bundle, first.signer) || !s.ca.Equal(first.ca) {
		t.Fatalf("dev-kubelet-signer is for %v and the bundle holds %v, want another signer for the three that wait, beside the same client CA", uids, subjects(s.bundle))
	}
	expectRotation(t, atOnce, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	handedOver(t, r, clock, cp)
	reportTrustLost(t, cp)
	clock.SetTime(clock.Now().Add(propagation + 2*time.Second))
	reconcileOnce(t, r, cp)
	for _, o := range []*lodiav1alpha1.CredentialRotation{atOnce, graced, under} {
		expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	}
}
