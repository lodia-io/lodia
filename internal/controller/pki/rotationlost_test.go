// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"crypto/x509"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func expectMessage(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType, reason, part string) {
	t.Helper()
	if c := condition(t, cp, conditionType); c.Reason != reason || !strings.Contains(c.Message, part) {
		t.Errorf("%s is %s: %q, want %s naming %q", conditionType, c.Reason, c.Message, reason, part)
	}
}

func stagedPair(t *testing.T, cp *lodiav1alpha1.ControlPlane) (*x509.Certificate, *x509.Certificate) {
	t.Helper()
	next := secretOf(t, cp, "dev-cakey-client-next")
	signer, err := certs.Parse(next.Data["signer.crt"], next.Data["signer.key"])
	if err != nil {
		t.Fatal(err)
	}
	return parseTLS(t, next).Cert, signer.Cert
}

func TestARotationReplacesALostClientCAKeyAndKeepsItsNodes(t *testing.T) {
	for _, loss := range []string{"key", "Secret"} {
		t.Run(loss, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-lost-"+strings.ToLower(loss))
			first := readClientCAs(t, cp)
			switch loss {
			case "key":
				s := first.key.DeepCopy()
				s.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
				if err := k8s.Update(t.Context(), s); err != nil {
					t.Fatal(err)
				}
			default:
				deleteSecrets(t, cp, "dev-cakey-client")
			}
			pass(t, r, clock, cp)
			expectMessage(t, cp, lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonCAMissing, "; a CredentialRotation of the client CA replaces it, and a copy of dev-cakey-client taken before its last rotation is not the way back")
			before := reductionOf(t, cp)

			o := newRotation(t, cp, "rotate", 0)
			pass(t, r, clock, cp)
			staged, signer := stagedPair(t, cp)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
			for _, conditionType := range []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionCAValidityAcceptable} {
				expectMessage(t, cp, conditionType, lodiav1alpha1.ReasonCAMissing, "; the rotation of the client CA under way replaces it, and a copy of dev-cakey-client taken before its last rotation is not the way back")
			}
			pass(t, r, clock, cp)
			trusted := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
			if !bytes.Equal(mustBundle(t, trusted...), mustBundle(t, append(slices.Clone(first.bundle), staged, signer)...)) {
				t.Fatalf("the bundle holds %v, want %v as stored and the staged CA and signer", subjects(trusted), subjects(first.bundle))
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)

			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
			pass(t, r, clock, cp)
			p := readClientCAs(t, cp)
			if !p.ca.Equal(staged) || p.next != nil || !p.signer.Equal(signer) {
				t.Fatal("the staged CA was not promoted in place of the lost one")
			}
			if len(p.replaced) != 1 || !p.replaced[0].Equal(first.ca) {
				t.Errorf("dev-cakey-client records %v as replaced, want %s", subjects(p.replaced), first.ca.Subject.CommonName)
			}
			certified := ofKey(signedBy(p.record, p.ca, clock.Now()), first.signer)
			for name, list := range map[string][]*x509.Certificate{"bundle": p.bundle, "record": p.record} {
				if !containsCert(list, first.signer) || len(certified) != 1 || !containsCert(list, certified[0]) {
					t.Errorf("the %s holds %v, want the first signer under both client CAs", name, subjects(list))
				}
			}
			if !containsCert(p.bundle, first.ca) {
				t.Error("the bundle dropped the old client CA at the promotion")
			}
			if got := reductionOf(t, cp); got != before {
				t.Errorf("the rotation moved the bundle's stamp from %s to %s before the old CA left", before, got)
			}
			expectKubeconfigsUnder(t, cp, p.ca, clock.Now())
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)

			clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
			reconcileOnce(t, r, cp)
			d := readClientCAs(t, cp)
			if containsCert(d.bundle, first.ca) || containsCert(d.bundle, first.signer) {
				t.Errorf("the bundle holds %v, want neither the old client CA nor its first signer after it left", subjects(d.bundle))
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
		})
	}
}

func TestARotationReplacesAnExpiredClientCAAndKeepsNothing(t *testing.T) {
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, "rotation-expired")
	expiring, err := certs.NewCA("client-ca@1", time.Now(), 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-client", Namespace: cp.Namespace}, Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expiring.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expiring.Key)}}); err != nil {
		t.Fatal(err)
	}
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	first := readClientCAs(t, cp)
	clock.SetTime(time.Now().Add(3 * time.Hour))
	reconcileOnce(t, r, cp)
	expectMessage(t, cp, lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonCAExpired, "expired CA: client; nothing it signs is written; a CredentialRotation of the client CA replaces it, and every node joins again")
	before := reductionOf(t, cp)

	o := newRotation(t, cp, "rotate", 0)
	reconcileOnce(t, r, cp)
	staged, signer := stagedPair(t, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); !strings.Contains(message, "nothing of the old client CA is kept") || !strings.Contains(message, "set spec.health.holdControllerManager to false before the promotion") || !strings.Contains(message, refusedUntilRejoined) {
		t.Errorf("Preparing says %q, want nothing kept, the way back and the hold's step", message)
	}
	expectMessage(t, cp, lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonCAExpired, "expired CA: client; nothing it signs is written; the rotation of the client CA under way replaces it, and every node joins again")
	reconcileOnce(t, r, cp)
	if trusted := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey); !bytes.Equal(mustBundle(t, trusted...), mustBundle(t, append(slices.Clone(first.bundle), staged, signer)...)) {
		t.Fatalf("the bundle holds %v, want %v as stored and the staged CA and signer", subjects(trusted), subjects(first.bundle))
	}
	if got := reductionOf(t, cp); got != before {
		t.Errorf("the trust pass moved the bundle's stamp from %s to %s", before, got)
	}

	clock.SetTime(clock.Now().Add(10 * time.Minute))
	reconcileOnce(t, r, cp)
	promotion := clock.Now().UTC().Truncate(time.Second)
	p := readClientCAs(t, cp)
	if !p.ca.Equal(staged) || p.next != nil || !p.signer.Equal(signer) {
		t.Fatal("the staged CA was not promoted in place of the expired one")
	}
	if _, ok := p.key.Data["replaced.crt"]; ok {
		t.Errorf("dev-cakey-client records %v, want nothing of the expired CA", subjects(p.replaced))
	}
	if got := distrustOn(t, p.key); !got.Equal(promotion) {
		t.Errorf("the time on dev-cakey-client is %s, want the promotion's, %s", got, promotion)
	}
	for name, list := range map[string][]*x509.Certificate{"bundle": p.bundle, "record": p.record} {
		if containsCert(list, first.ca) || len(ofKey(list, first.signer)) > 0 {
			t.Errorf("the %s holds %v, want nothing of the expired CA", name, subjects(list))
		}
	}
	if !containsCert(p.bundle, staged) || !containsCert(p.bundle, signer) {
		t.Errorf("the bundle holds %v, want the new client CA and its signer", subjects(p.bundle))
	}
	if got := reductionOf(t, cp); got == before {
		t.Error("the expired CA left the bundle and its stamp stayed")
	}
	expectKubeconfigsUnder(t, cp, p.ca, clock.Now())
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	fresh := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	if fresh.Status.DistrustTime == nil || !fresh.Status.DistrustTime.Time.Equal(promotion) {
		t.Errorf("distrustTime is %v, want the promotion's time %s", fresh.Status.DistrustTime, promotion)
	}
	if want := staged.NotBefore.Add(certs.Backdate); fresh.Status.StartTime == nil || !fresh.Status.StartTime.Time.Equal(want) {
		t.Errorf("startTime is %v, want %s", fresh.Status.StartTime, want)
	}
	if got := string(p.key.Data["rotation-kubelet-certificates"]); got != string(lodiav1alpha1.KubeletCertificatesRevoke) {
		t.Errorf("dev-cakey-client carries kubelet certificates %q, want Revoke, since nothing of the old CA was kept", got)
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.Contains(message, "set spec.health.holdControllerManager to false if it is not") {
		t.Errorf("Completing says %q, want the hold's step", message)
	}
	stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(stamp.Add(time.Second)))
	reconcileOnce(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted); !strings.Contains(message, "spec.health.holdControllerManager goes back to true") {
		t.Errorf("Completed says %q, want Revoke's, with the hold's end", message)
	}
	if got := string(readClientCAs(t, cp).key.Data["rotation-kubelet-certificates"]); got != string(lodiav1alpha1.KubeletCertificatesRevoke) {
		t.Errorf("a pass after the promotion left dev-cakey-client carrying kubelet certificates %q, want Revoke", got)
	}
}

func TestAHalfDonePromotionThatKeepsNothingNamesTheHoldsStep(t *testing.T) {
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, "rotation-expired-half")
	expiring, err := certs.NewCA("client-ca@1", time.Now(), 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-client", Namespace: cp.Namespace}, Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expiring.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expiring.Key)}}); err != nil {
		t.Fatal(err)
	}
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	clock.SetTime(time.Now().Add(3 * time.Hour))
	reconcileOnce(t, r, cp)
	o := newRotation(t, cp, "rotate", 0)
	reconcileOnce(t, r, cp)
	staged, _ := stagedPair(t, cp)
	reconcileOnce(t, r, cp)
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	r.Client = controller
	if half := readClientCAs(t, cp); !half.ca.Equal(staged) || half.next == nil {
		t.Fatal("the refused signer write did not leave the promotion half done")
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); !strings.Contains(message, "nothing of the old client CA is kept") || !strings.Contains(message, "set spec.health.holdControllerManager to false before the promotion") {
		t.Errorf("Preparing says %q while the promotion is half done, want nothing kept and the hold's step", message)
	}
}

func TestAPromotionThatKeepsNothingWithItsBundleWriteRefusedIsCompletedOnlyOnceTheBundleIsChecked(t *testing.T) {
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, "rotation-expired-refused")
	expiring, err := certs.NewCA("client-ca@1", time.Now(), 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-client", Namespace: cp.Namespace}, Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expiring.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expiring.Key)}}); err != nil {
		t.Fatal(err)
	}
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	first := readClientCAs(t, cp)
	stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(stamp.Add(time.Second)))
	clock.SetTime(time.Now().Add(3 * time.Hour))
	reconcileOnce(t, r, cp)
	o := newRotation(t, cp, "rotate", 0)
	reconcileOnce(t, r, cp)
	reconcileOnce(t, r, cp)
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	r.Client = controller
	if p := readClientCAs(t, cp); p.next != nil || !containsCert(p.bundle, first.ca) {
		t.Fatal("the refused bundle write did not leave the promotion done and the expired CA in the bundle")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	reconcileOnce(t, r, cp)
	if containsCert(readClientCAs(t, cp).bundle, first.ca) {
		t.Fatal("the next pass left the expired client CA in the bundle")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	moved, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(moved.Add(time.Second)))
	reconcileOnce(t, r, cp)
	fresh := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	if fresh.Status.CompletionTime == nil || !fresh.Status.CompletionTime.After(fresh.Status.StartTime.Time) {
		t.Errorf("completionTime is %v, want after startTime %v", fresh.Status.CompletionTime, fresh.Status.StartTime)
	}
}

func TestCAExpiringOffersARotationOfTheClientCAAloneAndNamesTheOneUnderWay(t *testing.T) {
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, "rotation-expiring-messages")
	ends := map[string]string{}
	for _, name := range []string{"cluster", "client"} {
		expiring, err := certs.NewCA(name+"-ca@1", time.Now(), 300*day)
		if err != nil {
			t.Fatal(err)
		}
		if err := k8s.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-" + name, Namespace: cp.Namespace}, Type: corev1.SecretTypeTLS,
			Data: map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expiring.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expiring.Key)}}); err != nil {
			t.Fatal(err)
		}
		ends[name] = expiring.Cert.NotAfter.UTC().Format(time.RFC3339)
	}
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	listed := "expiring within 8760h0m0s: cluster CA at " + ends["cluster"] + ", client CA at " + ends["client"]
	if c := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); c.Reason != lodiav1alpha1.ReasonCAExpiring || c.Message != listed+"; a CredentialRotation of the client CA replaces it" {
		t.Errorf("CAValidityAcceptable is %s: %q, want CAExpiring offering a rotation of the client CA alone", c.Reason, c.Message)
	}
	o := newRotation(t, cp, "rotate", 0)
	r.CALifetime = 300 * day
	s := staged(t, r, clock, cp, o)
	if c := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); c.Message != listed+"; the rotation of the client CA under way replaces it" {
		t.Errorf("CAValidityAcceptable says %q while a rotation is staged, want the rotation under way named", c.Message)
	}
	p := promoted(t, r, clock, cp, s)
	later := "expiring within 8760h0m0s: cluster CA at " + ends["cluster"] + ", client CA at " + p.ca.NotAfter.UTC().Format(time.RFC3339) + "; a CredentialRotation of the client CA replaces it once the rotation under way has ended"
	if c := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); c.Message != later {
		t.Errorf("CAValidityAcceptable says %q past the promotion, want another rotation offered once the one under way has ended", c.Message)
	}
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	if c := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); c.Message != later {
		t.Errorf("CAValidityAcceptable says %q while the rotation reads Completing, want another rotation offered once it has ended", c.Message)
	}
	stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(stamp.Add(time.Second)))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	reconcileOnce(t, r, cp)
	again := "expiring within 8760h0m0s: cluster CA at " + ends["cluster"] + ", client CA at " + p.ca.NotAfter.UTC().Format(time.RFC3339) + "; a CredentialRotation of the client CA replaces it"
	if c := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); c.Reason != lodiav1alpha1.ReasonCAExpiring || c.Message != again {
		t.Errorf("CAValidityAcceptable is %s: %q once the rotation is Completed, want CAExpiring offering a new rotation of the client CA", c.Reason, c.Message)
	}
}

func TestALostKeyBesideAnObjectThatReadsPreparedNamesTheCopyTakenThen(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-prepared-lost-key")
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	lost := readClientCAs(t, cp).key.DeepCopy()
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	for _, conditionType := range []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionCAValidityAcceptable} {
		expectMessage(t, cp, conditionType, lodiav1alpha1.ReasonCAMissing, "missing or unreadable CA key: client; restore it, nothing it signs is written; the rotation of the client CA under way waits for the copy of dev-cakey-client taken once it held replaced.crt, when the rotation read Prepared: put that copy back, and a copy of dev-cakey-client taken before its last rotation is not the way back")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
}

func TestALostKeyAfterACompletedRotationIsOfferedANewOne(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-completed-lost-key")
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(stamp.Add(time.Second)))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	lost := readClientCAs(t, cp).key.DeepCopy()
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	expectMessage(t, cp, lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonCAMissing, "missing or unreadable CA key: client; restore it, nothing it signs is written; a CredentialRotation of the client CA replaces it, and a copy of dev-cakey-client taken before its last rotation is not the way back")
	again := newRotation(t, cp, "again", 0)
	reconcileOnce(t, r, cp)
	expectRotation(t, again, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if secretsOf(t, cp)["dev-cakey-client-next"] == nil {
		t.Error("the new object staged nothing")
	}
}

func TestALostKeyBesideAnObjectThatReadsCompletingNamesTheCopyTakenThen(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-completing-lost-key")
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	copied := readClientCAs(t, cp).key
	if _, ok := copied.Data["replaced.crt"]; ok {
		t.Fatal("dev-cakey-client still records the old client CA once the rotation reads Completing")
	}
	lost := copied.DeepCopy()
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	for _, conditionType := range []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionCAValidityAcceptable} {
		expectMessage(t, cp, conditionType, lodiav1alpha1.ReasonCAMissing, "missing or unreadable CA key: client; restore it, nothing it signs is written; the rotation of the client CA, which CredentialRotation rotate drives, waits for the copy of dev-cakey-client taken once it held the new client CA and no replaced.crt, when the rotation read Completing: put that copy back, and a copy of dev-cakey-client taken before its last rotation is not the way back")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: copied.Name, Labels: copied.Labels}, Type: copied.Type, Data: copied.Data})
	reconcileOnce(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

func TestNoRotationIsStagedForALostClientCAWhileTheBundleIsGone(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-bundle")
	first := readClientCAs(t, cp)
	deleteSecrets(t, cp, "dev-cakey-client", "dev-client-ca")
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-cakey-client-next"] != nil {
		t.Fatal("a rotation was staged while the bundle was gone")
	}
	expectMessage(t, cp, lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonCAMissing, "; a CredentialRotation of the client CA replaces it once dev-client-ca is back")
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "dev-client-ca was gone") {
		t.Errorf("the object says %q, want the bundle named", message)
	}
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: mustBundle(t, first.bundle...)}})
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-cakey-client-next"] == nil {
		t.Fatal("no rotation was staged once the bundle was back")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
}

func TestAClientCAKeyAnApplyCannotOverwriteIsDeletedBeforeTheNewCAIsWritten(t *testing.T) {
	for _, how := range []string{"immutable", "Opaque"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-key-"+strings.ToLower(how))
			first := readClientCAs(t, cp)
			lost := first.key.DeepCopy()
			lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
			switch how {
			case "immutable":
				lost.Immutable = new(true)
				if err := k8s.Update(t.Context(), lost); err != nil {
					t.Fatal(err)
				}
			default:
				deleteSecrets(t, cp, "dev-cakey-client")
				putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-client"}, Type: corev1.SecretTypeOpaque, Data: lost.Data})
			}
			held := secretOf(t, cp, "dev-cakey-client")
			o := newRotation(t, cp, "rotate", 0)
			pass(t, r, clock, cp)
			staged, _ := stagedPair(t, cp)
			pass(t, r, clock, cp)
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
			pass(t, r, clock, cp)
			key := secretOf(t, cp, "dev-cakey-client")
			if key.UID == held.UID || key.Type != corev1.SecretTypeTLS || immutable(key) || !parseTLS(t, key).Cert.Equal(staged) {
				t.Errorf("dev-cakey-client is %s, type %s, immutable %t, want a new Secret holding the staged CA", key.UID, key.Type, immutable(key))
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		})
	}
}

func TestAPromotionOverAnUnoverwritableKeyWhoseWriteFailsRecordsTheOldCAFromTheBundle(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-key-refused")
	first := readClientCAs(t, cp)
	lost := first.key.DeepCopy()
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	lost.Immutable = new(true)
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	staged, _ := stagedPair(t, cp)
	pass(t, r, clock, cp)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes, refuse: "dev-cakey-client"}
	reconcileFails(t, r, cp)
	r.Client = controller
	if secretsOf(t, cp)["dev-cakey-client"] != nil || secretsOf(t, cp)["dev-cakey-client-next"] == nil {
		t.Fatal("a refused write after the delete did not leave dev-cakey-client gone and the staged Secret in place")
	}
	pass(t, r, clock, cp)
	p := readClientCAs(t, cp)
	if !p.ca.Equal(staged) || len(p.replaced) != 1 || !p.replaced[0].Equal(first.ca) {
		t.Fatalf("dev-cakey-client holds %s recording %v, want the staged CA recording %s", p.ca.Subject.CommonName, subjects(p.replaced), first.ca.Subject.CommonName)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}
