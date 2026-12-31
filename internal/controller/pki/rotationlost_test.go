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

func expectCAMissing(t *testing.T, cp *lodiav1alpha1.ControlPlane, part string) {
	t.Helper()
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonCAMissing || !strings.Contains(c.Message, part) {
		t.Errorf("CertificatesReady is %s: %q, want CAMissing naming %q", c.Reason, c.Message, part)
	}
}

func loseKey(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	updateSecret(t, cp, "dev-cakey-client", func(s *corev1.Secret) { s.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost") })
}

const clientCALost = "missing or unreadable CA key: client; nothing it signs is written; put the newest copy of dev-cakey-client back, or have a CredentialRotation of the client CA with ifLost Replace"

func TestARotationReplacesALostClientCAAndKeepsItsNodes(t *testing.T) {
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
			expectCAMissing(t, cp, clientCALost)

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
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != "the old client CA leaves dev-client-ca once the controller manager and Lodia's own clients use the new one" {
				t.Errorf("while no kubeconfig has a certificate of the new client CA the object says %q", message)
			}
			handedOver(t, r, clock, cp)
			expectKubeconfigsUnder(t, cp, b.ca, clock.Now())
			d := drained(t, r, clock, cp)
			if certified := ofKey(signedBy(d.bundle, d.ca, clock.Now()), first.signer); len(d.replaced) != 0 || containsCert(d.bundle, first.ca) || len(certified) != 1 {
				t.Errorf("at the end the bundle holds %v, want the first signer certified by the new client CA alone", subjects(d.bundle))
			}
		})
	}
}

func TestAKubeconfigWhoseCertificateHasEndedDoesNotWaitForTheTrustInTheNewClientCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-ended")
	r.SignerPropagation = 10 * 365 * 24 * time.Hour
	loseKey(t, cp)
	clock.SetTime(leafOf(t, secretOf(t, cp, "dev-lodia-kubeconfig")).Cert.NotAfter.Add(time.Minute))
	newRotation(t, cp, "rotate", 0, replacing)
	reconcileOnce(t, r, cp)
	expectKubeconfigsUnder(t, cp, readClientCAs(t, cp).ca, clock.Now())
}

func TestAClientCALostDuringItsRotationGoesOnFromItsNewestCopy(t *testing.T) {
	for _, step := range []string{"begun", "left"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-lost-"+step)
			o := newRotation(t, cp, "rotate", 0)
			s := begun(t, r, clock, cp, o)
			if step == "left" {
				handedOver(t, r, clock, cp)
				s = drained(t, r, clock, cp)
			}
			copied := s.key.DeepCopy()
			loseKey(t, cp)
			for range 2 {
				reconcileOnce(t, r, cp)
				expectCAMissing(t, cp, clientCALost)
				if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); message != recordLost {
					t.Errorf("RecordLost says %q, want %q", message, recordLost)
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

func TestAClientCALostWithItsBundleIsReplacedAtOnceButForAGrace(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-bundle")
	first := readClientCAs(t, cp)
	deleteSecrets(t, cp, "dev-cakey-client", "dev-client-ca")
	o := newRotation(t, cp, "rotate", 3600, revoking, replacing)
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-cakey-client"] != nil {
		t.Fatal("a Revoke with a grace started while the bundle was gone")
	}
	want := "Secret dev-client-ca is gone, and no node keeps its access for a grace without it: put it back, see https://docs.lodia.io/runbooks/ca-key/, or set ifLost to Replace and gracePeriodSeconds to 0, which cuts every node off at once"
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object says %q, want %q", message, want)
	}
	if marked(t, o) {
		t.Error("an object that waits for the bundle is marked")
	}
	lowerGrace(t, o, 0)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client"}
	reconcileFails(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "CertificatesReady of ControlPlane dev says what is missing" {
		t.Errorf("a Revoke of 0 whose client CA could not be written says %q", message)
	}
	r.Client = controller
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if s.ca.Equal(first.ca) || len(s.replaced) != 0 || !slices.Equal(uidsOn(s.key), []types.UID{o.UID}) {
		t.Fatalf("dev-cakey-client holds %s beside %v for %v, want a new client CA alone", s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key))
	}
	expectKubeconfigsUnder(t, cp, s.ca, clock.Now())
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

func TestAClientCALostWithItsBundleNamesWhomANewOneRefuses(t *testing.T) {
	for name, c := range map[string]struct {
		change []func(*lodiav1alpha1.CredentialRotationSpec)
		want   string
	}{
		"keep":   {nil, "Secret dev-cakey-client is lost: put its newest copy back, or set ifLost to Replace, which refuses the controller manager, the scheduler and Lodia for some minutes, see https://docs.lodia.io/runbooks/ca-key/"},
		"revoke": {[]func(*lodiav1alpha1.CredentialRotationSpec){revoking}, "Secret dev-client-ca is gone, and no node keeps its access for a grace without it: put it back, see https://docs.lodia.io/runbooks/ca-key/, or set ifLost to Replace and gracePeriodSeconds to 0, which cuts every node off at once"},
	} {
		t.Run(name, func(t *testing.T) {
			cp, r, clock := rotatingTenant(t, "rotation-lost-cost-"+name)
			first := readClientCAs(t, cp)
			deleteSecrets(t, cp, "dev-cakey-client", "dev-client-ca")
			o := newRotation(t, cp, "rotate", 0, c.change...)
			pass(t, r, clock, cp)
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != c.want {
				t.Errorf("the object says %q, want %q", message, c.want)
			}
			saysReplace(t, o)
			pass(t, r, clock, cp)
			s := readClientCAs(t, cp)
			if containsCert(s.bundle, first.ca) {
				t.Error("dev-client-ca still trusts the lost client CA, so nobody is refused")
			}
			if nodes := len(ofKey(s.bundle, first.signer)) > 0; nodes == (name == "revoke") {
				t.Errorf("dev-client-ca lets the nodes in: %t", nodes)
			}
			expectKubeconfigsUnder(t, cp, s.ca, clock.Now())
		})
	}
}

func TestLodiaKeepsItsKubeconfigsWhileNoBundleCanTellOfTheNewClientCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-all")
	first, leaves := readClientCAs(t, cp), kubeconfigLeaves(t, cp)
	deleteSecrets(t, cp, "dev-cakey-client", "dev-kubelet-signer", "dev-client-ca")
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	want := "Secret dev-client-ca is gone: put it back, see https://docs.lodia.io/runbooks/ca-key/, or have one CredentialRotation with ifLost Replace, kubeletCertificates Revoke and gracePeriodSeconds 0, which cuts every node off at once"
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object says %q, want %q", message, want)
	}
	saysReplace(t, o)
	pass(t, r, clock, cp)
	if parseTLS(t, secretOf(t, cp, "dev-cakey-client")).Cert.Equal(first.ca) {
		t.Fatal("dev-cakey-client holds no new client CA")
	}
	if !maps.EqualFunc(kubeconfigLeaves(t, cp), leaves, (*x509.Certificate).Equal) {
		t.Error("a kubeconfig has a certificate of a client CA that no API server is told of")
	}
}

func TestASignerLostInTheGraceTakesPreparedBackUntilAnotherSigns(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-signer-grace")
	o := newRotation(t, cp, "rotate", 7200, revoking)
	begun(t, r, clock, cp, o)
	handedOver(t, r, clock, cp)
	since := sinceOn(t, drained(t, r, clock, cp).key)
	end := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared).Status.GraceEndTime
	deleteSecrets(t, cp, "dev-kubelet-signer")
	pass(t, r, clock, cp)
	signs := func() string {
		t.Helper()
		return stampOf(appliedAt(t, secretOf(t, cp, "dev-client-ca")).Add(propagation + 15*time.Minute + 2*time.Second))
	}
	want := "the grace runs until " + stampOf(end.Time) + ", and a node that joins again keeps its access once the controller manager is sure to sign with the new kubelet signer, at " + signs()
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); message != want {
		t.Errorf("Preparing says %q, want %q", message, want)
	}
	handedOver(t, r, clock, cp)
	if got := sinceOn(t, drained(t, r, clock, cp).key); !got.Equal(since) {
		t.Errorf("the grace counts from %s, want %s as before", got, since)
	}
	if got := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared).Status.GraceEndTime; !got.Equal(end) {
		t.Errorf("the grace ends at %s, want %s as before", got, end)
	}
	deleteSecrets(t, cp, "dev-kubelet-signer")
	lowerGrace(t, o, 0)
	reconcileOnce(t, r, cp)
	want = "the old client CA leaves dev-client-ca once the controller manager and Lodia's own clients use the new one, at " + signs() + ", and then " + cutOff + holdFirst
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != want {
		t.Errorf("once the grace is over Completing says %q, want %q", message, want)
	}
}

func TestALowerGraceIsOfferedForALostSignerAndBundleOnlyWhereItHelps(t *testing.T) {
	for _, way := range []string{"keep", "revoke-in-its-grace", "revoke-with-its-signer"} {
		t.Run(way, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-lost-signer-"+way)
			change := revoking
			if way == "keep" {
				change = func(*lodiav1alpha1.CredentialRotationSpec) {}
			}
			o := newRotation(t, cp, "rotate", 3600, change)
			begun(t, r, clock, cp, o)
			if way == "revoke-in-its-grace" {
				handedOver(t, r, clock, cp)
				drained(t, r, clock, cp)
				expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
			}
			if way == "revoke-with-its-signer" {
				deleteSecrets(t, cp, "dev-client-ca")
				r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
				reconcileFails(t, r, cp)
			} else {
				deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
				pass(t, r, clock, cp)
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "Secret dev-client-ca is gone, and the rotation goes on once it is back: CertificatesReady of ControlPlane dev says what is missing" {
				t.Errorf("the object says %q", message)
			}
		})
	}
}

const (
	bundleGone  = "Secret dev-client-ca is gone"
	threeFields = bundleGone + ": put it back, see https://docs.lodia.io/runbooks/ca-key/, or have one CredentialRotation with ifLost Replace, kubeletCertificates Revoke and gracePeriodSeconds 0, which cuts every node off at once"
)

func TestARevokeOfZeroReplacesALostSignerAndBundleOnceItSaysReplace(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-signer-word")
	first := readClientCAs(t, cp)
	deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
	o := newRotation(t, cp, "rotate", 0, revoking)
	pass(t, r, clock, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != threeFields {
		t.Errorf("a Revoke of 0 says %q, want %q", message, threeFields)
	}
	if secrets := secretsOf(t, cp); secrets["dev-kubelet-signer"] != nil || secrets["dev-client-ca"] != nil || !parseTLS(t, secrets["dev-cakey-client"]).Cert.Equal(first.ca) {
		t.Fatal("a Revoke of 0 without ifLost went on without the signer and the bundle")
	}
	saysReplace(t, o)
	pass(t, r, clock, cp)
	if s := readClientCAs(t, cp); s.ca.Equal(first.ca) || !slices.Equal(uidsOn(s.key), []types.UID{o.UID}) || containsCert(s.bundle, first.signer) {
		t.Errorf("dev-cakey-client holds %s for %v and the bundle %v, want a new client CA and none of the lost signer", s.ca.Subject.CommonName, uidsOn(s.key), subjects(s.bundle))
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

func TestWithoutTheSignerAndTheBundleOnlyARevokeOfZeroThatSaysReplaceGoesOn(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-signer")
	first := readClientCAs(t, cp)
	under := newRotation(t, cp, "under-way", 7200, revoking)
	b := begun(t, r, clock, cp, under)
	waits := newRotation(t, cp, "waits", 3600, revoking)
	pass(t, r, clock, cp)
	expectRotation(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
	graced, keeps := newRotation(t, cp, "graced", 3600, revoking, replacing), newRotation(t, cp, "keeps", 0, replacing)
	pass(t, r, clock, cp)
	for _, c := range []struct {
		o               *lodiav1alpha1.CredentialRotation
		reason, message string
	}{
		{under, lodiav1alpha1.ReasonWaitingForCertificates, bundleGone + ", and the rotation goes on once it is back: CertificatesReady of ControlPlane dev says what is missing; with gracePeriodSeconds 0 it goes on without, and every node is cut off at once"},
		{waits, lodiav1alpha1.ReasonWaitingForCertificates, threeFields},
		{graced, lodiav1alpha1.ReasonWaitingForCertificates, threeFields},
		{keeps, lodiav1alpha1.ReasonWaitingForCertificates, threeFields},
	} {
		if message := readyMessage(t, c.o, metav1.ConditionFalse, c.reason); message != c.message {
			t.Errorf("%s says %q, want %q", c.o.Name, message, c.message)
		}
	}
	if secrets := secretsOf(t, cp); secrets["dev-kubelet-signer"] != nil || secrets["dev-client-ca"] != nil || !parseTLS(t, secrets["dev-cakey-client"]).Cert.Equal(b.ca) {
		t.Fatal("a rotation went on without the signer and the bundle")
	}

	atOnce := newRotation(t, cp, "at-once", 0, revoking, replacing)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if s.ca.Equal(b.ca) || !slices.Equal(uidsOn(s.key), []types.UID{atOnce.UID, graced.UID, keeps.UID, waits.UID}) || s.signer != nil || s.next == nil || !containsCert(s.bundle, s.next) || containsCert(s.bundle, first.signer) {
		t.Fatalf("dev-cakey-client holds %s for %v and the bundle %v, want a new client CA for the four that wait, whose signer waits", s.ca.Subject.CommonName, uidsOn(s.key), subjects(s.bundle))
	}
	expectRotation(t, atOnce, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	handedOver(t, r, clock, cp)
	if d := drained(t, r, clock, cp); len(d.replaced) != 0 {
		t.Errorf("dev-cakey-client still records %v", subjects(d.replaced))
	}
}
