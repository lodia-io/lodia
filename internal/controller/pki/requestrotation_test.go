// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"crypto/x509"
	"errors"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
)

func ofRequestCA(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential = lodiav1alpha1.RotationCredentialKubeconfigRequestCA
}

type requestCAs struct {
	ca             *x509.Certificate
	record, bundle []*x509.Certificate
	secret         *corev1.Secret
}

func readRequestCAs(t *testing.T, cp *lodiav1alpha1.ControlPlane) requestCAs {
	t.Helper()
	s := secretOf(t, cp, "dev-cakey-kubeconfig-requests")
	return requestCAs{
		ca:     parseTLS(t, s).Cert,
		record: certificatesIn(t, cp, "dev-cakey-kubeconfig-requests", "replaced.crt"),
		bundle: certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey),
		secret: s,
	}
}

func timed(s *corev1.Secret) bool {
	_, ok := s.Data["rotation-distrust-time"]
	return ok
}

func startOf(ca *x509.Certificate) time.Time {
	return ca.NotBefore.Add(certs.Backdate)
}

func startedRequestRotation(t *testing.T, r *pki.Reconciler, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) (*x509.Certificate, *x509.Certificate) {
	t.Helper()
	before := readRequestCAs(t, cp)
	pass(t, r, clock, cp)
	s := readRequestCAs(t, cp)
	if s.ca.Equal(before.ca) {
		t.Fatal("the pass started no rotation of the request CA")
	}
	if uidOn(t, s.secret) != o.UID {
		t.Fatalf("the new request CA names %q, want %s", uidOn(t, s.secret), o.UID)
	}
	if !containsCert(s.record, before.ca) || !containsCert(s.bundle, before.ca) || containsCert(s.bundle, s.ca) {
		t.Fatalf("after the start the record holds %v and the bundle %v, want the old request CA in both and the new one in neither", subjects(s.record), subjects(s.bundle))
	}
	if _, ok := s.secret.Data["rotation-kubelet-certificates"]; ok {
		t.Error("the request CA's Secret carries rotation-kubelet-certificates")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, o)
	return before.ca, s.ca
}

func TestARequestCARotationRunsFromItsStartToCompleted(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-whole")
	client := readClientCAs(t, cp)
	leaves := kubeconfigLeaves(t, cp)
	stamp := reductionOf(t, cp)
	o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	start := startOf(fresh)
	if got := distrustOn(t, readRequestCAs(t, cp).secret); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("the time on the request CA's Secret is %s, want the start plus the grace, %s", got, start.Add(time.Hour))
	}
	if f := freshRotation(t, o); f.Status.StartTime == nil || !f.Status.StartTime.Time.Equal(start) {
		t.Errorf("startTime is %v, want %s", f.Status.StartTime, start)
	}
	pass(t, r, clock, cp)
	if s := readRequestCAs(t, cp); !containsCert(s.bundle, fresh) || !containsCert(s.bundle, old) || !containsCert(s.record, old) {
		t.Fatalf("the pass after the start left the bundle holding %v and the record %v", subjects(s.bundle), subjects(s.record))
	}
	prepared := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if prepared.Status.DistrustTime == nil || !prepared.Status.DistrustTime.Time.Equal(start.Add(time.Hour)) {
		t.Errorf("Prepared with distrustTime %v, want %s", prepared.Status.DistrustTime, start.Add(time.Hour))
	}
	if got := reductionOf(t, cp); got != stamp {
		t.Errorf("the bundle's stamp moved from %s to %s before the old request CA left", stamp, got)
	}
	clock.SetTime(start.Add(time.Hour - 2*time.Second))
	reconcileOnce(t, r, cp)
	if s := readRequestCAs(t, cp); !containsCert(s.bundle, old) || !containsCert(s.record, old) {
		t.Fatal("the old request CA left before the time on its Secret")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	clock.SetTime(start.Add(time.Hour + 2*time.Second))
	reconcileOnce(t, r, cp)
	left := clock.Now().UTC().Truncate(time.Second)
	d := readRequestCAs(t, cp)
	if containsCert(d.bundle, old) || len(d.record) != 0 || !containsCert(d.bundle, fresh) {
		t.Fatalf("once the time came the bundle holds %v and the record %v", subjects(d.bundle), subjects(d.record))
	}
	if got := distrustOn(t, d.secret); !got.Equal(left) {
		t.Errorf("the time on the request CA's Secret is %s, want the time the old request CA left, %s", got, left)
	}
	moved, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil || moved.Before(left) {
		t.Fatalf("the bundle's stamp %q is not at the old request CA's drop %s", reductionOf(t, cp), left)
	}
	completing := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	if completing.Status.DistrustTime == nil || !completing.Status.DistrustTime.Time.Equal(left) {
		t.Errorf("distrustTime is %v, want %s", completing.Status.DistrustTime, left)
	}
	if c := readClientCAs(t, cp); !c.ca.Equal(client.ca) || c.next != nil || !c.signer.Equal(client.signer) {
		t.Error("a rotation of the request CA changed the client CA or its signer")
	}
	for name, leaf := range kubeconfigLeaves(t, cp) {
		if !leaf.Equal(leaves[name]) {
			t.Errorf("a rotation of the request CA issued %s again", name)
		}
	}
	setPublished(t, cp, stampOf(moved))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	published := moved.Add(time.Second)
	setPublished(t, cp, stampOf(published))
	reconcileOnce(t, r, cp)
	done := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	if done.Status.CompletionTime == nil || !done.Status.CompletionTime.Time.Equal(published) {
		t.Errorf("completionTime is %v, want %s", done.Status.CompletionTime, published)
	}
	clock.SetTime(clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	if got := reductionOf(t, cp); got != stampOf(moved) {
		t.Errorf("a pass after the end moved the stamp from %s to %s", stampOf(moved), got)
	}
	if s := readRequestCAs(t, cp); !s.ca.Equal(fresh) || !distrustOn(t, s.secret).Equal(left) {
		t.Error("a pass after the end changed the request CA's Secret")
	}
}

func TestAPreparedRequestCARotationRequeuesForTheTimeOnItsSecret(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-wake")
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	_, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	clock.SetTime(startOf(fresh).Add(9 * time.Minute))
	if result := reconcileOnce(t, r, cp); result.RequeueAfter > time.Minute {
		t.Errorf("the Prepared pass a minute before the time on the request CA's Secret requeues after %s, want at most 1m0s", result.RequeueAfter)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestEveryStageOfARequestCARotationIsReadFromTheSecretsAlone(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-status")
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	_, fresh := startedRequestRotation(t, r, clock, cp, o)
	start := startOf(fresh)
	wrong := map[string]any{"startTime": "2000-01-01T00:00:00Z"}
	rebuilt := func(reason string, distrust time.Time) {
		t.Helper()
		got := expectRotation(t, o, metav1.ConditionFalse, reason)
		if got.Status.StartTime == nil || !got.Status.StartTime.Time.Equal(start) || got.Status.DistrustTime == nil || !got.Status.DistrustTime.Time.Equal(distrust) {
			t.Errorf("%s was written again with startTime %v and distrustTime %v, want %s and %s", reason, got.Status.StartTime, got.Status.DistrustTime, start, distrust)
		}
	}
	applyRotationStatus(t, o, wrong)
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	r.Client = controller
	rebuilt(lodiav1alpha1.ReasonPreparing, start.Add(10*time.Minute))
	applyRotationStatus(t, o, wrong)
	pass(t, r, clock, cp)
	rebuilt(lodiav1alpha1.ReasonPrepared, start.Add(10*time.Minute))
	clock.SetTime(start.Add(10*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	left := clock.Now().UTC().Truncate(time.Second)
	applyRotationStatus(t, o, wrong)
	reconcileOnce(t, r, cp)
	rebuilt(lodiav1alpha1.ReasonCompleting, left)
}

func TestARequestCARotationWithNoGraceDropsTheOldRequestCAsInTheWriteThatTrustsTheNewOne(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-no-grace")
	stamp := reductionOf(t, cp)
	o := newRotation(t, cp, "rotate", 0, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	s := readRequestCAs(t, cp)
	if !containsCert(s.bundle, fresh) || containsCert(s.bundle, old) || len(s.record) != 0 {
		t.Fatalf("the bundle holds %v and the record %v, want the new request CA alone", subjects(s.bundle), subjects(s.record))
	}
	if reductionOf(t, cp) == stamp {
		t.Error("the write that dropped the old request CA left the bundle's stamp")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

func TestAnEndThatComesPastTheOldRequestCAsDayStillMovesTheStamp(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-late-end")
	o := newRotation(t, cp, "rotate", 86400, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	stamp := reductionOf(t, cp)
	clock.SetTime(startOf(fresh).Add(certs.KubeconfigRequestLifetime + certs.Backdate + time.Minute))
	reconcileOnce(t, r, cp)
	left := clock.Now().UTC().Truncate(time.Second)
	if d := readRequestCAs(t, cp); containsCert(d.bundle, old) || len(d.record) != 0 {
		t.Fatalf("once the time came the bundle holds %v and the record %v", subjects(d.bundle), subjects(d.record))
	}
	moved, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil || moved.Before(left) {
		t.Errorf("the write that dropped the old request CA past its day left the bundle's stamp at %q, from %s, want it at %s at least", reductionOf(t, cp), stamp, left)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

func TestADropOfTheOldRequestCAsWhoseBundleWriteFailsIsCompletedOnlyOnceTheBundleWithoutThemIsChecked(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-drop-refused")
	stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(stamp.Add(time.Second)))
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	clock.SetTime(startOf(fresh).Add(10*time.Minute + 2*time.Second))
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	r.Client = controller
	if s := readRequestCAs(t, cp); !containsCert(s.bundle, old) || !containsCert(s.record, old) {
		t.Fatalf("the refused write of the bundle left the bundle %v and the record %v", subjects(s.bundle), subjects(s.record))
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.Contains(message, "at PKI's next write of them") {
		t.Errorf("Completing says %q, want the write still owed", message)
	}
	reconcileOnce(t, r, cp)
	if d := readRequestCAs(t, cp); containsCert(d.bundle, old) || len(d.record) != 0 {
		t.Fatal("the next pass left the old request CA in the bundle or the record")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	moved, err := time.Parse(time.RFC3339, reductionOf(t, cp))
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(moved.Add(time.Second)))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
}

func TestAPassThatEmptiesARecordTheBundleOutlivedDatesTheOldRequestCAsDeparture(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-record-outlived")
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	asked := startOf(fresh).Add(10 * time.Minute)
	clock.SetTime(asked.Add(2 * time.Second))
	refused := false
	r.Client = refusedOnce{Client: failingApply{Client: controller, secret: "dev-cakey-kubeconfig-requests"}, refused: &refused, match: func(obj client.Object) bool {
		return obj.GetName() == "dev-cakey-kubeconfig-requests"
	}}
	reconcileFails(t, r, cp)
	r.Client = controller
	if s := readRequestCAs(t, cp); containsCert(s.bundle, old) || !containsCert(s.record, old) || !distrustOn(t, s.secret).Equal(asked) {
		t.Fatalf("after the refused write of the request CA's Secret the bundle holds %v, the record %v and the time is %s, want the old request CA on the record alone and the time asked, %s", subjects(s.bundle), subjects(s.record), distrustOn(t, s.secret), asked)
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.Contains(message, "the old request CAs have left dev-client-ca: every KubeconfigRequest certificate signed before the start is refused once the API servers have loaded it, about a minute after its write") || !strings.Contains(message, "they leave the record of dev-cakey-kubeconfig-requests at PKI's next write of it") {
		t.Errorf("Completing says %q, want the old request CAs gone from the bundle and leaving the record at PKI's next write of it", message)
	}
	clock.SetTime(clock.Now().Add(time.Minute))
	reconcileOnce(t, r, cp)
	left := clock.Now().UTC().Truncate(time.Second)
	s := readRequestCAs(t, cp)
	if len(s.record) != 0 {
		t.Fatalf("the next pass left the record holding %v", subjects(s.record))
	}
	if got := distrustOn(t, s.secret); !got.Equal(left) {
		t.Errorf("the write that emptied the record left the time at %s, want the pass's, %s", got, left)
	}
	if got := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); got.Status.DistrustTime == nil || !got.Status.DistrustTime.Time.Equal(left) {
		t.Errorf("distrustTime is %v, want the time the old request CA left the record, %s", got.Status.DistrustTime, left)
	}
}

func TestNoRotationOfTheRequestCAStartsWhileTheClientCACannotSignOrTheBundleIsGone(t *testing.T) {
	expired, err := certs.NewCA("client-ca@1", time.Now().Add(-2*time.Hour), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		lose func(*corev1.Secret)
	}{
		{"its key unreadable", func(s *corev1.Secret) { s.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost") }},
		{"expired", func(s *corev1.Secret) {
			s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expired.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expired.Key)}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, clock := rotatingTenant(t, "request-rotation-no-client-ca-"+strings.ReplaceAll(c.name, " ", "-"))
			before := readRequestCAs(t, cp)
			key := secretOf(t, cp, "dev-cakey-client")
			saved := maps.Clone(key.Data)
			c.lose(key)
			if err := k8s.Update(t.Context(), key); err != nil {
				t.Fatal(err)
			}
			o := newRotation(t, cp, "rotate", 0, ofRequestCA)
			pass(t, r, clock, cp)
			if s := readRequestCAs(t, cp); s.secret.ResourceVersion != before.secret.ResourceVersion {
				t.Fatal("PKI wrote the request CA while the client CA could not sign")
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "the client CA cannot sign") {
				t.Errorf("the object says %q, want the client CA named", message)
			}
			if marked(t, o) {
				t.Error("an object that started nothing was marked")
			}
			key = secretOf(t, cp, "dev-cakey-client")
			key.Data = saved
			if err := k8s.Update(t.Context(), key); err != nil {
				t.Fatal(err)
			}
			startedRequestRotation(t, r, clock, cp, o)
		})
	}
	t.Run("the bundle gone", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-no-bundle")
		before := readRequestCAs(t, cp)
		deleteSecrets(t, cp, "dev-client-ca")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		pass(t, r, clock, cp)
		if s := secretOf(t, cp, "dev-cakey-kubeconfig-requests"); uidOn(t, s) != "" || !parseTLS(t, s).Cert.Equal(before.ca) {
			t.Fatal("a rotation of the request CA started while the bundle was gone")
		}
		if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "dev-client-ca was gone") {
			t.Errorf("the object says %q, want the bundle the pass found gone named", message)
		}
		if marked(t, o) {
			t.Error("an object that started nothing was marked")
		}
		startedRequestRotation(t, r, clock, cp, o)
	})
}

func TestATakeOverOfTheRequestCAsRotationOnlyLowersTheTime(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-take-over")
	o := newRotation(t, cp, "rotate", 7200, ofRequestCA)
	_, fresh := startedRequestRotation(t, r, clock, cp, o)
	start := startOf(fresh)
	lowerGrace(t, o, 3600)
	pass(t, r, clock, cp)
	if got := distrustOn(t, readRequestCAs(t, cp).secret); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("a lowered grace left the time at %s, want %s", got, start.Add(time.Hour))
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	setDistrust(t, cp, "dev-cakey-kubeconfig-requests", start.Add(3*time.Hour))
	pass(t, r, clock, cp)
	if got := distrustOn(t, readRequestCAs(t, cp).secret); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("a time put back later is %s, want the driver's grace again, %s", got, start.Add(time.Hour))
	}
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "; a rotation of the request CA is under way that no CredentialRotation drives: it runs to its end from dev-cakey-kubeconfig-requests") {
		t.Errorf("CertificatesReady is %s: %s, want the rotation that nothing drives named", c.Status, c.Message)
	}
	hurry := newRotation(t, cp, "hurry", 600, ofRequestCA)
	pass(t, r, clock, cp)
	s := readRequestCAs(t, cp)
	if uidOn(t, s.secret) != hurry.UID || !distrustOn(t, s.secret).Equal(start.Add(10*time.Minute)) {
		t.Fatalf("the take-over left UID %s and time %s, want %s and %s", uidOn(t, s.secret), distrustOn(t, s.secret), hurry.UID, start.Add(10*time.Minute))
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectMarked(t, hurry)
	if err := k8s.Delete(t.Context(), hurry); err != nil {
		t.Fatal(err)
	}
	slow := newRotation(t, cp, "slow", 9000, ofRequestCA)
	pass(t, r, clock, cp)
	s = readRequestCAs(t, cp)
	if uidOn(t, s.secret) != slow.UID || !distrustOn(t, s.secret).Equal(start.Add(10*time.Minute)) {
		t.Fatalf("a take-over with a longer grace left UID %s and time %s, want %s and %s", uidOn(t, s.secret), distrustOn(t, s.secret), slow.UID, start.Add(10*time.Minute))
	}
	if !s.ca.Equal(fresh) {
		t.Error("a take-over issued another request CA")
	}
}

func TestATimeALoweringOrATakeOverBringsIsRecordedBeforeTheOldRequestCAsLeave(t *testing.T) {
	for _, how := range []string{"lowered", "taken over"} {
		for _, write := range []string{"recorded", "refused"} {
			t.Run(how+"/"+write, func(t *testing.T) {
				t.Parallel()
				cp, r, clock := rotatingTenant(t, "request-rotation-brought-"+strings.ReplaceAll(how, " ", "-")+"-"+write)
				o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
				old, fresh := startedRequestRotation(t, r, clock, cp, o)
				pass(t, r, clock, cp)
				expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
				asked := startOf(fresh).Add(time.Hour)
				asker := o
				if how == "lowered" {
					lowerGrace(t, o, 0)
				} else {
					if err := k8s.Delete(t.Context(), o); err != nil {
						t.Fatal(err)
					}
					asker = newRotation(t, cp, "hurry", 0, ofRequestCA)
				}
				stamp := reductionOf(t, cp)
				kept := func(when string, want time.Time) {
					t.Helper()
					s := readRequestCAs(t, cp)
					if !containsCert(s.bundle, old) || !containsCert(s.record, old) || reductionOf(t, cp) != stamp {
						t.Fatalf("%s the bundle holds %v, the record %v and the stamp is %s, from %s, want the old request CA in both and the stamp unmoved", when, subjects(s.bundle), subjects(s.record), reductionOf(t, cp), stamp)
					}
					if got := distrustOn(t, s.secret); !got.Equal(want) {
						t.Fatalf("%s the time on the request CA's Secret is %s, want %s", when, got, want)
					}
				}
				left := func() {
					t.Helper()
					at := clock.Now().UTC().Truncate(time.Second)
					d := readRequestCAs(t, cp)
					if containsCert(d.bundle, old) || len(d.record) != 0 || !containsCert(d.bundle, fresh) {
						t.Fatalf("the bundle holds %v and the record %v, want the new request CA alone", subjects(d.bundle), subjects(d.record))
					}
					if got := distrustOn(t, d.secret); !got.Equal(at) {
						t.Errorf("the time on the request CA's Secret is %s, want the time the old request CA left, %s", got, at)
					}
					moved := reductionOf(t, cp)
					if moved == stamp {
						t.Fatal("the write that dropped the old request CA left the bundle's stamp")
					}
					clock.SetTime(clock.Now().Add(time.Minute))
					reconcileOnce(t, r, cp)
					if got := reductionOf(t, cp); got != moved {
						t.Errorf("the stamp moved again, from %s to %s", moved, got)
					}
				}
				if write == "recorded" {
					pass(t, r, clock, cp)
					kept("after the pass that brought the time", startOf(fresh))
					pass(t, r, clock, cp)
					left()
					return
				}
				r.Client = failingApply{Client: controller, secret: "dev-cakey-kubeconfig-requests"}
				reconcileFails(t, r, cp)
				r.Client = controller
				kept("after the pass that brought the time and could not write it", asked)
				if err := k8s.Delete(t.Context(), asker); err != nil {
					t.Fatal(err)
				}
				pass(t, r, clock, cp)
				kept("once the object that asked is deleted", asked)
				clock.SetTime(asked.Add(-2 * time.Second))
				reconcileOnce(t, r, cp)
				kept("before the time first asked", asked)
				clock.SetTime(asked.Add(2 * time.Second))
				reconcileOnce(t, r, cp)
				left()
			})
		}
	}
}

func TestATakeOverOfTheRequestCAsRotationWaitsUnmarkedWhileTheClientCACannotSign(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-take-over-wait")
	o := newRotation(t, cp, "rotate", 7200, ofRequestCA)
	_, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	key := secretOf(t, cp, "dev-cakey-client")
	saved := maps.Clone(key.Data)
	key.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 600, ofRequestCA)
	pass(t, r, clock, cp)
	if message := readyMessage(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "takes over the rotation of the request CA under way") || !strings.Contains(message, "the client CA cannot sign") {
		t.Errorf("the object that would take the rotation over says %q", message)
	}
	if marked(t, hurry) {
		t.Error("an object waiting to take the rotation over was marked")
	}
	if uidOn(t, readRequestCAs(t, cp).secret) != o.UID {
		t.Fatal("a take-over was recorded while the client CA could not sign")
	}
	key = secretOf(t, cp, "dev-cakey-client")
	key.Data = saved
	if err := k8s.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	if s := readRequestCAs(t, cp); uidOn(t, s.secret) != hurry.UID || !distrustOn(t, s.secret).Equal(startOf(fresh).Add(10*time.Minute)) {
		t.Fatalf("once the client CA signs again the Secret names %s until %s, want %s until %s", uidOn(t, s.secret), distrustOn(t, s.secret), hurry.UID, startOf(fresh).Add(10*time.Minute))
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectMarked(t, hurry)
}

func TestATakeOverOfTheRequestCAsRotationWhoseWriteFailsIsNeitherMarkedNorRefusedAndTakesOverOnTheNextPass(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-take-over-refused")
	o := newRotation(t, cp, "rotate", 7200, ofRequestCA)
	startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 600, ofRequestCA)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-kubeconfig-requests"}
	reconcileFails(t, r, cp)
	r.Client = controller
	if ready := meta.FindStatusCondition(freshRotation(t, hurry).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil || marked(t, hurry) {
		t.Fatalf("hurry reads %+v and is marked %t after the write of the take-over failed, want neither, for the next pass", ready, marked(t, hurry))
	}
	pass(t, r, clock, cp)
	if got := uidOn(t, readRequestCAs(t, cp).secret); got != hurry.UID {
		t.Fatalf("the request CA's Secret names %s, want %s", got, hurry.UID)
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectMarked(t, hurry)
}

func TestACopyOfTheRequestCAsSecretPutBackUnderWayIsLoweredByTheObjectThatTakesItOver(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-put-back")
	o := newRotation(t, cp, "rotate", 7200, ofRequestCA)
	_, fresh := startedRequestRotation(t, r, clock, cp, o)
	start := startOf(fresh)
	pass(t, r, clock, cp)
	copied := readRequestCAs(t, cp).secret
	lowerGrace(t, o, 3600)
	pass(t, r, clock, cp)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	putBackServerSide(t, copied, nil)
	pass(t, r, clock, cp)
	if got := distrustOn(t, readRequestCAs(t, cp).secret); !got.Equal(start.Add(2 * time.Hour)) {
		t.Fatalf("the copy put back holds %s, want the time it was taken with, %s", got, start.Add(2*time.Hour))
	}
	hurry := newRotation(t, cp, "hurry", 600, ofRequestCA)
	pass(t, r, clock, cp)
	if s := readRequestCAs(t, cp); uidOn(t, s.secret) != hurry.UID || !distrustOn(t, s.secret).Equal(start.Add(10*time.Minute)) {
		t.Errorf("the take-over left UID %s and time %s, want %s and %s", uidOn(t, s.secret), distrustOn(t, s.secret), hurry.UID, start.Add(10*time.Minute))
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestARenewalOfTheRequestCAAfterItsRotationKeepsTheUIDDropsTheTimeAndStampsNothing(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-renewal")
	o := newRotation(t, cp, "rotate", 0, ofRequestCA)
	_, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	completing := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	copied := readRequestCAs(t, cp).secret
	stamp := reductionOf(t, cp)
	clock.SetTime(certs.RenewalTime(fresh).Add(time.Minute))
	putBackServerSide(t, copied, nil)
	reconcileOnce(t, r, cp)
	s := readRequestCAs(t, cp)
	if s.ca.Equal(fresh) {
		t.Fatal("the request CA due for its renewal was not renewed")
	}
	if uidOn(t, s.secret) != o.UID {
		t.Errorf("the renewal names %q, want the rotation's %s carried on", uidOn(t, s.secret), o.UID)
	}
	if timed(s.secret) {
		t.Error("the renewal carried the time on, which kubectl apply --server-side held too")
	}
	if !containsCert(s.record, fresh) || !containsCert(s.bundle, fresh) {
		t.Fatalf("the renewal left the record %v and the bundle %v, want the renewed CA in both", subjects(s.record), subjects(s.bundle))
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	reconcileOnce(t, r, cp)
	s = readRequestCAs(t, cp)
	if !containsCert(s.bundle, s.ca) || !containsCert(s.bundle, fresh) || !containsCert(s.record, fresh) {
		t.Fatalf("the pass after the renewal left the bundle %v and the record %v, want the renewed CA kept its day", subjects(s.bundle), subjects(s.record))
	}
	if got := reductionOf(t, cp); got != stamp {
		t.Errorf("the renewal moved the bundle's stamp from %s to %s", stamp, got)
	}
	again := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	if !sameTimes(again.Status.StartTime, completing.Status.StartTime) || !sameTimes(again.Status.DistrustTime, completing.Status.DistrustTime) {
		t.Errorf("after the renewal the times are %+v, want %+v", again.Status, completing.Status)
	}
	at, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(at.Add(time.Second)))
	reconcileOnce(t, r, cp)
	done := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	if !sameTimes(done.Status.StartTime, completing.Status.StartTime) || !sameTimes(done.Status.DistrustTime, completing.Status.DistrustTime) {
		t.Errorf("Completed with %+v, want the times %+v", done.Status, completing.Status)
	}
}

func TestALostRequestCAEndsItsRotationAndItsDriverReadsRecordLost(t *testing.T) {
	for _, how := range []string{"deleted", "unreadable"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "request-rotation-lost-"+how)
			o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
			old, fresh := startedRequestRotation(t, r, clock, cp, o)
			pass(t, r, clock, cp)
			saved := readRequestCAs(t, cp).secret.DeepCopy()
			if how == "deleted" {
				deleteSecrets(t, cp, saved.Name)
			} else {
				lost := saved.DeepCopy()
				lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("garbage")
				if err := k8s.Update(t.Context(), lost); err != nil {
					t.Fatal(err)
				}
			}
			pass(t, r, clock, cp)
			s := readRequestCAs(t, cp)
			if s.ca.Equal(fresh) || uidOn(t, s.secret) != "" || timed(s.secret) {
				t.Fatalf("the request CA's Secret holds %s naming %q, timed %t, want a new CA with no request", s.ca.Subject.CommonName, uidOn(t, s.secret), timed(s.secret))
			}
			if !containsCert(s.bundle, fresh) || !containsCert(s.bundle, old) {
				t.Errorf("the replacement left the bundle holding %v, want both request CAs before it kept their day", subjects(s.bundle))
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); !strings.Contains(message, "no Secret of the request CA names it") || !strings.Contains(message, "a copy of dev-cakey-kubeconfig-requests naming UID "+string(o.UID)+", the one this object was decided under, put back, carries its rotation on, and where PKI has replaced the lost request CA since, it also drops that replacement from dev-client-ca") || !strings.Contains(message, "without such a copy the rotation is over, or, where its Secret was lost and is not replaced yet, is once PKI writes a request CA in its place") || strings.Contains(message, "comes back") {
				t.Errorf("RecordLost says %q, want what a copy put back does and when the rotation is over", message)
			}
			pass(t, r, clock, cp)
			if again := readRequestCAs(t, cp); !again.ca.Equal(s.ca) || uidOn(t, again.secret) != "" {
				t.Fatal("a rotation started by itself after its Secret was lost")
			}
			putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: saved.Name, Labels: saved.Labels}, Type: saved.Type, Data: saved.Data})
			pass(t, r, clock, cp)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
			back := readRequestCAs(t, cp)
			if uidOn(t, back.secret) != o.UID {
				t.Error("the Secret put back whole does not drive its object again")
			}
			if containsCert(back.bundle, s.ca) {
				t.Errorf("the copy put back left %s, which replaced the lost request CA, in the bundle %v", s.ca.Subject.CommonName, subjects(back.bundle))
			}
		})
	}
}

func TestARequestCALostWhilePKICanWriteNoneIsRecordLostUntilItsCopyComesBack(t *testing.T) {
	for i, how := range []string{"client CA key deleted", "client CA expired", "kubelet signer and bundle deleted"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			expired, err := certs.NewCA("client-ca@1", time.Now().Add(-2*time.Hour), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			cp, r, clock := rotatingTenant(t, "request-rotation-lost-unwritten-"+strconv.Itoa(i))
			o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
			old, fresh := startedRequestRotation(t, r, clock, cp, o)
			pass(t, r, clock, cp)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
			key := secretOf(t, cp, "dev-cakey-client")
			keyData := maps.Clone(key.Data)
			bundle := secretOf(t, cp, "dev-client-ca").DeepCopy()
			saved := readRequestCAs(t, cp).secret.DeepCopy()
			switch how {
			case "client CA key deleted":
				deleteSecrets(t, cp, key.Name)
			case "client CA expired":
				key.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expired.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expired.Key)}
				if err := k8s.Update(t.Context(), key); err != nil {
					t.Fatal(err)
				}
			default:
				deleteSecrets(t, cp, bundle.Name, "dev-kubelet-signer")
			}
			deleteSecrets(t, cp, saved.Name)
			reconcileOnce(t, r, cp)
			if _, written := secretsOf(t, cp)[saved.Name]; written {
				t.Fatal("a request CA was written while PKI can write none")
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); !strings.Contains(message, "a copy of dev-cakey-kubeconfig-requests naming UID "+string(o.UID)+", the one this object was decided under, put back, carries its rotation on, and where PKI has replaced the lost request CA since, it also drops that replacement from dev-client-ca") || !strings.Contains(message, "without such a copy the rotation is over, or, where its Secret was lost and is not replaced yet, is once PKI writes a request CA in its place") {
				t.Errorf("RecordLost says %q, want what a copy put back does and when the rotation is over", message)
			}
			putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: saved.Name, Labels: saved.Labels}, Type: saved.Type, Data: saved.Data})
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
			if back := secretOf(t, cp, saved.Name); uidOn(t, back) != o.UID || !parseTLS(t, back).Cert.Equal(fresh) {
				t.Fatalf("the copy put back left the Secret naming %q, want the object named and the rotation's request CA", uidOn(t, back))
			}
			switch how {
			case "client CA key deleted":
				putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Labels: key.Labels}, Type: key.Type, Data: keyData})
			case "client CA expired":
				key = secretOf(t, cp, "dev-cakey-client")
				key.Data = keyData
				if err := k8s.Update(t.Context(), key); err != nil {
					t.Fatal(err)
				}
			default:
				putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: bundle.Name, Labels: bundle.Labels, Annotations: bundle.Annotations}, Type: bundle.Type, Data: bundle.Data})
			}
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
			if s := readRequestCAs(t, cp); uidOn(t, s.secret) != o.UID || !containsCert(s.bundle, fresh) || !containsCert(s.bundle, old) {
				t.Fatalf("once PKI can write again the Secret names %q and the bundle holds %v, want the rotation carried on with both request CAs", uidOn(t, s.secret), subjects(s.bundle))
			}
		})
	}
}

func TestACopyOfARotationsSecretPutBackAfterItsReplacementIsLostCarriesItOnAndDropsTheReplacement(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-replacement-lost")
	o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	saved := readRequestCAs(t, cp).secret.DeepCopy()
	deleteSecrets(t, cp, saved.Name)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	replaced := readRequestCAs(t, cp)
	if replaced.ca.Equal(fresh) || !containsCert(replaced.bundle, replaced.ca) {
		t.Fatalf("the lost request CA was replaced by %s, the bundle holding %v, want a new CA in the bundle", replaced.ca.Subject.CommonName, subjects(replaced.bundle))
	}
	key := secretOf(t, cp, "dev-cakey-client").DeepCopy()
	deleteSecrets(t, cp, key.Name, saved.Name)
	reconcileOnce(t, r, cp)
	if _, written := secretsOf(t, cp)[saved.Name]; written {
		t.Fatal("a request CA was written while the client CA cannot sign")
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); !strings.Contains(message, "a copy of dev-cakey-kubeconfig-requests naming UID "+string(o.UID)+", the one this object was decided under, put back, carries its rotation on, and where PKI has replaced the lost request CA since, it also drops that replacement from dev-client-ca") {
		t.Errorf("RecordLost says %q, want what a copy put back does", message)
	}
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: saved.Name, Labels: saved.Labels}, Type: saved.Type, Data: saved.Data})
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Labels: key.Labels}, Type: key.Type, Data: key.Data})
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if s := readRequestCAs(t, cp); uidOn(t, s.secret) != o.UID || containsCert(s.bundle, replaced.ca) || !containsCert(s.bundle, fresh) || !containsCert(s.bundle, old) {
		t.Fatalf("the copy put back left the Secret naming %q and the bundle holding %v, want the rotation carried on and the replacement %s dropped", uidOn(t, s.secret), subjects(s.bundle), replaced.ca.Subject.CommonName)
	}
}

func TestARestoredDriverWhoseRotationsSecretIsLostReadsTheUIDACopyMustName(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-restored-lost")
	o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	saved := readRequestCAs(t, cp).secret.DeepCopy()
	copied := restoredCopy(t, o)
	pass(t, r, clock, cp)
	deleteSecrets(t, cp, saved.Name)
	pass(t, r, clock, cp)
	replacement := readRequestCAs(t, cp).ca
	if message := readyMessage(t, copied, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); !strings.Contains(message, "a copy of dev-cakey-kubeconfig-requests naming UID "+string(o.UID)+", the one this object was decided under, put back, carries its rotation on") || strings.Contains(message, string(copied.UID)) {
		t.Errorf("RecordLost of the restored driver says %q, want the copy named by the UID in its mark, %s", message, o.UID)
	}
	putBack(t, cp, saved)
	pass(t, r, clock, cp)
	if s := readRequestCAs(t, cp); uidOn(t, s.secret) != o.UID || !s.ca.Equal(fresh) || containsCert(s.bundle, replacement) || !containsCert(s.bundle, old) {
		t.Fatalf("the copy naming %s put back left the Secret naming %q and the bundle holding %v, want the rotation carried on and the replacement %s dropped", o.UID, uidOn(t, s.secret), subjects(s.bundle), replacement.Subject.CommonName)
	}
	expectRecordLostUnderWay(t, copied, "the request CA", "dev-cakey-kubeconfig-requests")
}

func TestAnObjectOfTheRequestCANoSecretNamesBesideARotationUnderWayIsRecordLostWhileTheRotationRunsOn(t *testing.T) {
	t.Run("a copy of the driver", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "request-rotation-copy-under-way")
		o := newRotation(t, cp, "rotate", 600, ofRequestCA)
		old, fresh := startedRequestRotation(t, r, clock, cp, o)
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		copied := restoredCopy(t, o)
		pass(t, r, clock, cp)
		expectRecordLostUnderWay(t, copied, "the request CA", "dev-cakey-kubeconfig-requests")
		clock.SetTime(startOf(fresh).Add(10*time.Minute + 2*time.Second))
		reconcileOnce(t, r, cp)
		if d := readRequestCAs(t, cp); containsCert(d.bundle, old) || len(d.record) != 0 || uidOn(t, d.secret) != o.UID {
			t.Fatalf("the rotation did not run to its end: the Secret names %s, the bundle holds %v and the record %v", uidOn(t, d.secret), subjects(d.bundle), subjects(d.record))
		}
	})
	t.Run("a refused object whose status is lost", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "request-rotation-refused-status-lost")
		o := newRotation(t, cp, "zz-rotate", 600, ofRequestCA)
		time.Sleep(time.Until(o.CreationTimestamp.Add(1100 * time.Millisecond)))
		other := newRotation(t, cp, "aa-other", 600, ofRequestCA)
		old, fresh := startedRequestRotation(t, r, clock, cp, o)
		expectRotation(t, other, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
		applyRotationStatus(t, other, map[string]any{})
		pass(t, r, clock, cp)
		expectRecordLostUnderWay(t, other, "the request CA", "dev-cakey-kubeconfig-requests")
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		clock.SetTime(startOf(fresh).Add(10*time.Minute + 2*time.Second))
		reconcileOnce(t, r, cp)
		if d := readRequestCAs(t, cp); containsCert(d.bundle, old) || len(d.record) != 0 || uidOn(t, d.secret) != o.UID {
			t.Fatalf("the rotation did not run to its end: the Secret names %s, the bundle holds %v and the record %v", uidOn(t, d.secret), subjects(d.bundle), subjects(d.record))
		}
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	})
}

func TestARequestCALostInThePassACandidateStartsIsReplacedByTheRotationsOneCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-lost-start")
	first := newRotation(t, cp, "first", 3600, ofRequestCA)
	old, fresh := startedRequestRotation(t, r, clock, cp, first)
	deleteSecrets(t, cp, "dev-cakey-kubeconfig-requests")
	second := newRotation(t, cp, "second", 0, ofRequestCA)
	pass(t, r, clock, cp)
	s := readRequestCAs(t, cp)
	if uidOn(t, s.secret) != second.UID || s.ca.Equal(fresh) {
		t.Fatalf("the Secret holds %s naming %s, want a new CA naming %s", s.ca.Subject.CommonName, uidOn(t, s.secret), second.UID)
	}
	expectRotation(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectRotation(t, first, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	pass(t, r, clock, cp)
	d := readRequestCAs(t, cp)
	if !d.ca.Equal(s.ca) || !containsCert(d.bundle, s.ca) || containsCert(d.bundle, fresh) || containsCert(d.bundle, old) || len(d.record) != 0 {
		t.Fatalf("the bundle holds %v and the record %v, want the rotation's one CA alone", subjects(d.bundle), subjects(d.record))
	}
	expectRotation(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

func TestDeletingARequestCARotationsObjectAtAnyStageChangesNothing(t *testing.T) {
	for _, stage := range []string{"started", "prepared", "ended"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "request-rotation-deleted-"+stage)
			o := newRotation(t, cp, "rotate", 600, ofRequestCA)
			at := func(here string) {
				t.Helper()
				if here != stage {
					return
				}
				if err := k8s.Delete(t.Context(), o); err != nil {
					t.Fatal(err)
				}
				if here == "ended" {
					return
				}
				reconcileOnce(t, r, cp)
				if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "a rotation of the request CA is under way that no CredentialRotation drives") {
					t.Errorf("CertificatesReady is %s: %s, want a rotation under way that nothing drives named", c.Status, c.Message)
				}
			}
			old, fresh := startedRequestRotation(t, r, clock, cp, o)
			at("started")
			pass(t, r, clock, cp)
			at("prepared")
			clock.SetTime(startOf(fresh).Add(10*time.Minute + 2*time.Second))
			reconcileOnce(t, r, cp)
			at("ended")
			d := readRequestCAs(t, cp)
			if containsCert(d.bundle, old) || len(d.record) != 0 || !containsCert(d.bundle, fresh) || uidOn(t, d.secret) != o.UID {
				t.Fatal("the rotation did not run to its end")
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); strings.Contains(c.Message, "a rotation of the request CA") {
				t.Errorf("CertificatesReady names a rotation after its end: %s", c.Message)
			}
			clock.SetTime(clock.Now().Add(time.Hour))
			reconcileOnce(t, r, cp)
			if again := readRequestCAs(t, cp); !again.ca.Equal(fresh) || !distrustOn(t, again.secret).Equal(distrustOn(t, d.secret)) || containsCert(again.bundle, old) {
				t.Error("a pass after the end changed the request CA's record")
			}
		})
	}
}

func TestARotationOfTheRequestCAWaitsAtEachStageWhileTheClientCACannotSign(t *testing.T) {
	expired, err := certs.NewCA("client-ca@1", time.Now().Add(-2*time.Hour), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"started", "prepared", "ended"} {
		for _, loss := range []string{"unreadable", "expired"} {
			t.Run(stage+"/"+loss, func(t *testing.T) {
				t.Parallel()
				cp, r, clock := rotatingTenant(t, "request-rotation-wait-"+stage+"-"+loss)
				o := newRotation(t, cp, "rotate", 600, ofRequestCA)
				old, fresh := startedRequestRotation(t, r, clock, cp, o)
				end := startOf(fresh).Add(10*time.Minute + 2*time.Second)
				want := lodiav1alpha1.ReasonPreparing
				if stage != "started" {
					pass(t, r, clock, cp)
					want = lodiav1alpha1.ReasonPrepared
				}
				if stage == "ended" {
					clock.SetTime(end)
					reconcileOnce(t, r, cp)
					want = lodiav1alpha1.ReasonCompleting
				}
				before := readRequestCAs(t, cp)
				bundle := secretOf(t, cp, "dev-client-ca").ResourceVersion
				key := secretOf(t, cp, "dev-cakey-client")
				saved := maps.Clone(key.Data)
				if loss == "unreadable" {
					key.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
				} else {
					key.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expired.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expired.Key)}
				}
				if err := k8s.Update(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				if stage == "prepared" {
					clock.SetTime(end)
				}
				reconcileOnce(t, r, cp)
				if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "the client CA cannot sign") {
					t.Errorf("the driver says %q, want the client CA named", message)
				}
				if secretOf(t, cp, "dev-cakey-kubeconfig-requests").ResourceVersion != before.secret.ResourceVersion || secretOf(t, cp, "dev-client-ca").ResourceVersion != bundle {
					t.Fatal("PKI wrote the request CA or the bundle while the client CA could not sign")
				}
				key = secretOf(t, cp, "dev-cakey-client")
				key.Data = saved
				if err := k8s.Update(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				reconcileOnce(t, r, cp)
				switch stage {
				case "started":
					want = lodiav1alpha1.ReasonPrepared
				case "prepared":
					want = lodiav1alpha1.ReasonCompleting
				}
				expectRotation(t, o, metav1.ConditionFalse, want)
				if s := readRequestCAs(t, cp); containsCert(s.bundle, old) != (want != lodiav1alpha1.ReasonCompleting) {
					t.Errorf("once the client CA signs again the bundle holds %v, at %s", subjects(s.bundle), want)
				}
			})
		}
	}
}

func TestARotationOfTheRequestCAGoesOnWhereTheBundleIsLost(t *testing.T) {
	for _, stage := range []string{"started", "prepared", "ended"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "request-rotation-bundle-lost-"+stage)
			o := newRotation(t, cp, "rotate", 600, ofRequestCA)
			old, fresh := startedRequestRotation(t, r, clock, cp, o)
			end := startOf(fresh).Add(10*time.Minute + 2*time.Second)
			if stage != "started" {
				pass(t, r, clock, cp)
			}
			if stage == "ended" {
				clock.SetTime(end)
				reconcileOnce(t, r, cp)
			}
			deleteSecrets(t, cp, "dev-client-ca")
			if stage == "prepared" {
				clock.SetTime(end)
			}
			reconcileOnce(t, r, cp)
			s := readRequestCAs(t, cp)
			come := stage != "started"
			if !containsCert(s.bundle, fresh) || containsCert(s.bundle, old) == come || containsCert(s.record, old) == come {
				t.Fatalf("the bundle written again holds %v and the record %v, the time come: %t", subjects(s.bundle), subjects(s.record), come)
			}
			want := lodiav1alpha1.ReasonPrepared
			if come {
				want = lodiav1alpha1.ReasonCompleting
			}
			expectRotation(t, o, metav1.ConditionFalse, want)
		})
	}
}

func TestAnObjectOfOneCredentialBesideADriverOfTheOtherStartsItsOwnRotation(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-beside")
	requests := newRotation(t, cp, "requests", 3600, ofRequestCA)
	pass(t, r, clock, cp)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if readClientCAs(t, cp).next != nil {
		t.Fatal("an object of the request CA staged a client CA")
	}
	client := newRotation(t, cp, "client", 3600)
	pass(t, r, clock, cp)
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if got := uidOn(t, readClientCAs(t, cp).next); got != client.UID {
		t.Fatalf("the staged client CA names %s, want %s", got, client.UID)
	}
	moreRequests := newRotation(t, cp, "more-requests", 0, ofRequestCA)
	moreClient := newRotation(t, cp, "more-client", 0)
	pass(t, r, clock, cp)
	if message := readyMessage(t, moreRequests, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); !strings.Contains(message, "a rotation of the request CA is under way, which CredentialRotation requests drives") {
		t.Errorf("the second object of the request CA says %q", message)
	}
	if message := readyMessage(t, moreClient, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); !strings.Contains(message, "a rotation of the client CA is under way, which CredentialRotation client drives") {
		t.Errorf("the second object of the client CA says %q", message)
	}
	if uidOn(t, readRequestCAs(t, cp).secret) != requests.UID || uidOn(t, readClientCAs(t, cp).next) != client.UID {
		t.Error("a refused object changed a rotation")
	}
}

func TestBothCredentialsRotateAtOnceAndTheirOldOnesLeaveInOneStampedWrite(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-both")
	first := readClientCAs(t, cp)
	oldRequests := readRequestCAs(t, cp).ca
	client := newRotation(t, cp, "client", 0)
	requests := newRotation(t, cp, "requests", 1800, ofRequestCA)
	s := staged(t, r, clock, cp, client)
	fresh := readRequestCAs(t, cp)
	if uidOn(t, fresh.secret) != requests.UID || !containsCert(fresh.bundle, fresh.ca) {
		t.Fatal("the rotation of the request CA did not start beside the client CA's")
	}
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	promoted(t, r, clock, cp, s)
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	before := reductionOf(t, cp)
	clock.SetTime(later(startOf(fresh.ca).Add(30*time.Minute+2*time.Second), time.Now().Add(15*time.Minute+2*time.Second)))
	reconcileOnce(t, r, cp)
	d, q := readClientCAs(t, cp), readRequestCAs(t, cp)
	if containsCert(d.bundle, first.ca) || len(d.replaced) != 0 || containsCert(q.bundle, oldRequests) || len(q.record) != 0 {
		t.Fatalf("one pass left the old client CA on %v and the old request CA on %v", subjects(d.replaced), subjects(q.record))
	}
	moved := reductionOf(t, cp)
	if moved == before {
		t.Fatal("the old CAs left and the bundle's stamp stayed")
	}
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	reconcileOnce(t, r, cp)
	if got := reductionOf(t, cp); got != moved {
		t.Errorf("the stamp moved again, from %s to %s", moved, got)
	}
	at, err := time.Parse(time.RFC3339, moved)
	if err != nil {
		t.Fatal(err)
	}
	setPublished(t, cp, stampOf(at.Add(time.Second)))
	reconcileOnce(t, r, cp)
	expectRotation(t, client, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	expectRotation(t, requests, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
}

func TestTheEndOfARequestCARotationKeepsTheSignersOfAPreparedClientCARotation(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-end-keeps-signers")
	first := readClientCAs(t, cp)
	client := newRotation(t, cp, "client", 3600)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, client))
	pass(t, r, clock, cp)
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	held := readClientCAs(t, cp).bundle
	if len(ofKey(held, first.signer)) < 2 {
		t.Fatalf("under Keep the bundle holds %v, want the old signer and its certificate under the new CA", subjects(held))
	}
	requests := newRotation(t, cp, "requests", 0, ofRequestCA)
	old, _ := startedRequestRotation(t, r, clock, cp, requests)
	pass(t, r, clock, cp)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	after := readClientCAs(t, cp).bundle
	if containsCert(after, old) {
		t.Fatal("the request CA's end left the old request CA in the bundle")
	}
	for _, c := range held {
		if !c.Equal(old) && !containsCert(after, c) {
			t.Errorf("the request CA's end dropped %s, issued by %s, from the bundle", c.Subject.CommonName, c.Issuer.CommonName)
		}
	}
	if !containsCert(after, first.ca) || !containsCert(after, first.signer) || !containsCert(after, p.signer) {
		t.Error("the request CA's end dropped the old client CA, its signer or the new CA's signer")
	}
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestARenewalOfTheKubeletSignerAfterARequestCARotationKeepsTheSignerItReplaced(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-then-signer-renewal")
	clock.SetTime(clock.Now().Add(100 * 24 * time.Hour))
	reconcileOnce(t, r, cp)
	o := newRotation(t, cp, "rotate", 0, ofRequestCA)
	startedRequestRotation(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	signer := readClientCAs(t, cp).signer
	clock.SetTime(certs.RenewalTime(signer).Add(time.Minute))
	for range 4 {
		clock.SetTime(clock.Now().Add(propagation + 2*time.Second))
		reconcileOnce(t, r, cp)
	}
	c := readClientCAs(t, cp)
	if c.signer.Equal(signer) {
		t.Fatal("the kubelet signer was not renewed")
	}
	if !timed(readRequestCAs(t, cp).secret) {
		t.Fatal("the request CA's Secret holds no time, so its rotation's end is not in force")
	}
	if !containsCert(c.bundle, signer) || !containsCert(c.record, signer) {
		t.Errorf("the renewal of the kubelet signer after a rotation of the request CA left the bundle %v and the record %v, want the replaced signer %s in both, unexpired", subjects(c.bundle), subjects(c.record), signer.Subject.CommonName)
	}
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func TestARotationOfTheRequestCAWaitsForTheClientCAsPromotionWhereItsOldKeyIsLost(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-lost-client-key")
	lost := secretOf(t, cp, "dev-cakey-client")
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	before := readRequestCAs(t, cp)
	client := newRotation(t, cp, "client", 0)
	requests := newRotation(t, cp, "requests", 0, ofRequestCA)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if s := readRequestCAs(t, cp); s.secret.ResourceVersion != before.secret.ResourceVersion {
		t.Fatal("PKI wrote the request CA before the client CA's promotion")
	}
	if message := readyMessage(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "the client CA cannot sign") {
		t.Errorf("the object of the request CA says %q", message)
	}
	if marked(t, requests) {
		t.Error("an object that started nothing was marked")
	}
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	pass(t, r, clock, cp)
	if c := readClientCAs(t, cp); c.next != nil {
		t.Fatal("the client CA was not promoted")
	}
	if s := readRequestCAs(t, cp); uidOn(t, s.secret) != requests.UID || s.ca.Equal(before.ca) {
		t.Fatal("the rotation of the request CA did not start with the client CA's promotion")
	}
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, requests)
}

func TestRequestCARotationObjectsAreDecidedAsTheClientCAsAre(t *testing.T) {
	t.Run("two at once", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-two")
		older := newRotation(t, cp, "zz-older", 0, ofRequestCA)
		time.Sleep(time.Until(older.CreationTimestamp.Add(1100 * time.Millisecond)))
		newer := newRotation(t, cp, "aa-newer", 0, ofRequestCA)
		startedRequestRotation(t, r, clock, cp, older)
		expectRotation(t, newer, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
		expectMarked(t, newer)
	})
	t.Run("older than its ControlPlane", func(t *testing.T) {
		if err := client.IgnoreAlreadyExists(k8s.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "request-rotation-older"}})); err != nil {
			t.Fatal(err)
		}
		o := newRotation(t, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "request-rotation-older"}}, "rotate", 0, ofRequestCA)
		time.Sleep(time.Until(o.CreationTimestamp.Add(1100 * time.Millisecond)))
		cp, r, clock := rotatingTenant(t, "request-rotation-older")
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
		expectMarked(t, o)
		if uidOn(t, readRequestCAs(t, cp).secret) != "" {
			t.Fatal("an object older than its ControlPlane started a rotation")
		}
	})
	t.Run("a copy of another UID and a wiped status", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-restored")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		startedRequestRotation(t, r, clock, cp, o)
		pass(t, r, clock, cp)
		stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp))
		if err != nil {
			t.Fatal(err)
		}
		setPublished(t, cp, stampOf(stamp.Add(time.Second)))
		reconcileOnce(t, r, cp)
		done := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
		ca := readRequestCAs(t, cp).ca
		copied := newRotation(t, cp, "copied", 0, ofRequestCA)
		fresh := freshRotation(t, copied)
		fresh.Annotations = map[string]string{lodiav1alpha1.DecidedUIDAnnotation: string(o.UID)}
		if err := k8s.Update(t.Context(), fresh); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, cp)
		expectRotation(t, copied, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
		applyRotationStatus(t, o, map[string]any{"startTime": done.Status.StartTime.UTC().Format(time.RFC3339)})
		reconcileOnce(t, r, cp)
		again := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
		if !sameTimes(again.Status.StartTime, done.Status.StartTime) || !sameTimes(again.Status.DistrustTime, done.Status.DistrustTime) || !sameTimes(again.Status.CompletionTime, done.Status.CompletionTime) {
			t.Errorf("a wiped status was written again as %+v, want %+v", again.Status, done.Status)
		}
		if !readRequestCAs(t, cp).ca.Equal(ca) {
			t.Error("a copy or a wiped status started a rotation")
		}
	})
	t.Run("the policy", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-policy")
		driver := newRotation(t, cp, "driver", 600, ofRequestCA)
		_, fresh := startedRequestRotation(t, r, clock, cp, driver)
		r.Reader = withoutPolicy{Reader: apiReader}
		candidate := newRotation(t, cp, "candidate", 0, ofRequestCA)
		pass(t, r, clock, cp)
		expectRotation(t, driver, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		expectRotation(t, candidate, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
		if err := k8s.Delete(t.Context(), driver); err != nil {
			t.Fatal(err)
		}
		late := newRotation(t, cp, "late", 0, ofRequestCA)
		pass(t, r, clock, cp)
		expectRotation(t, late, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced)
		if s := readRequestCAs(t, cp); uidOn(t, s.secret) != driver.UID || !s.ca.Equal(fresh) {
			t.Fatal("an object the policy may not have checked took the rotation over")
		}
	})
}

func TestTheMarkOfARequestCARotationFollowsTheSecretThatNamesIt(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-mark")
	before := readRequestCAs(t, cp)
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	refused := false
	r.Client = refusedOnce{Client: controller, refused: &refused, match: func(obj client.Object) bool { return obj.GetName() == o.Name }}
	reconcileFails(t, r, cp)
	r.Client = controller
	s := readRequestCAs(t, cp)
	if uidOn(t, s.secret) != o.UID || s.ca.Equal(before.ca) || marked(t, o) {
		t.Fatal("a refused mark left no new request CA naming the object, or a mark")
	}
	pass(t, r, clock, cp)
	expectMarked(t, o)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if again := readRequestCAs(t, cp); !again.ca.Equal(s.ca) || uidOn(t, again.secret) != o.UID {
		t.Error("the pass after a refused mark started another rotation")
	}
}

func TestTheRequestCAsSecretNeverCarriesKubeletCertificates(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-kubelet-certificates")
	o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
	startedRequestRotation(t, r, clock, cp, o)
	putBackServerSide(t, readRequestCAs(t, cp).secret, map[string][]byte{"rotation-kubelet-certificates": []byte(lodiav1alpha1.KubeletCertificatesRevoke)})
	pass(t, r, clock, cp)
	if _, ok := readRequestCAs(t, cp).secret.Data["rotation-kubelet-certificates"]; ok {
		t.Error("rotation-kubelet-certificates put on the request CA's Secret stayed")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestWhereThePassReturnsEarlyTheObjectsOfTheRequestCASayWhy(t *testing.T) {
	t.Run("paused", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-paused")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		fresh := freshControlPlane(t, cp)
		fresh.Spec.Paused = new(true)
		if err := k8s.Update(t.Context(), fresh); err != nil {
			t.Fatal(err)
		}
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
	})
	t.Run("blocked", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-blocked")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		holdSecret(t, cp, "dev-sa-keys", []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "other", UID: "other-uid", Controller: new(true)}})
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	})
	t.Run("missing from the cache alone", func(t *testing.T) {
		cp, r, _ := rotatingTenant(t, "request-rotation-cache-miss")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		r.Client = missingFromTheCache{Client: controller}
		reconcileOnce(t, r, cp)
		if ready := meta.FindStatusCondition(freshRotation(t, o).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
			t.Fatalf("a ControlPlane missing from the cache alone wrote %s", ready.Reason)
		}
	})
	t.Run("gone", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "request-rotation-gone")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		if err := k8s.Delete(t.Context(), cp); err != nil {
			t.Fatal(err)
		}
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
	})
}

type refusingNthWrite struct {
	refusingNth
}

func (c refusingNthWrite) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*corev1.Secret); ok && c.refused() {
		return errors.New("the API server refused the patch")
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestARotationOfTheRequestCASurvivesEachRefusedWrite(t *testing.T) {
	writes := rotateRequestCARefusing(t, "request-rotation-refused", 0)
	for nth := 1; nth <= writes; nth++ {
		t.Run(strconv.Itoa(nth), func(t *testing.T) {
			t.Parallel()
			rotateRequestCARefusing(t, "request-rotation-refused-"+strconv.Itoa(nth), nth)
		})
	}
}

func rotateRequestCARefusing(t *testing.T, namespace string, nth int) int {
	t.Helper()
	cp, r, clock := rotatingTenant(t, namespace)
	old := readRequestCAs(t, cp).ca
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	writes := 0
	r.Client = refusingNthWrite{refusingNth{Client: controller, writes: &writes, nth: nth}}
	var rotated *x509.Certificate
	for p := 1; ; p++ {
		if p > 20 {
			t.Fatal("the rotation did not end in 20 passes")
		}
		if now := time.Now(); now.After(clock.Now()) {
			clock.SetTime(now)
		}
		before := readRequestCAs(t, cp)
		stamp := reductionOf(t, cp)
		previous := writes
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil && (nth <= previous || nth > writes) {
			t.Fatalf("pass %d failed though it refused no write: %v", p, err)
		}
		now := clock.Now()
		after := readRequestCAs(t, cp)
		if uidOn(t, after.secret) == o.UID {
			if rotated == nil {
				rotated = after.ca
			} else if !after.ca.Equal(rotated) {
				t.Errorf("pass %d issued a second request CA for one object", p)
			}
		}
		if containsCert(before.bundle, old) && !containsCert(after.bundle, old) {
			if at, err := time.Parse(time.RFC3339, string(before.secret.Data["rotation-distrust-time"])); err != nil || now.Before(at) {
				t.Errorf("pass %d dropped the old request CA before the time on its Secret", p)
			}
			if reductionOf(t, cp) == stamp {
				t.Errorf("pass %d dropped the old request CA and left the bundle's stamp", p)
			}
		}
		if rotated != nil && containsCert(after.bundle, old) && !containsCert(after.record, old) {
			t.Errorf("after pass %d the record lost the old request CA the bundle still holds", p)
		}
		if rotated != nil && !containsCert(after.bundle, old) && !containsCert(after.record, old) {
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
			if at := distrustOn(t, after.secret); now.Before(at) {
				t.Errorf("the rotation ended with the time %s on its Secret, after the pass at %s", at, now)
			}
			return writes
		}
		if rotated != nil && containsCert(after.bundle, rotated) {
			clock.SetTime(later(now, startOf(rotated).Add(10*time.Minute+2*time.Second)))
		}
	}
}
