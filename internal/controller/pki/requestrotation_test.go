// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"crypto/x509"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
)

func ofRequestCA(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential = lodiav1alpha1.RotationCredentialKubeconfigRequestCA
}

type requestCAs struct {
	ca               *x509.Certificate
	replaced, bundle []*x509.Certificate
	key              *corev1.Secret
}

func readRequestCAs(t *testing.T, cp *lodiav1alpha1.ControlPlane) requestCAs {
	t.Helper()
	s := secretOf(t, cp, "dev-cakey-kubeconfig-requests")
	return requestCAs{
		ca:       parseTLS(t, s).Cert,
		replaced: certificatesIn(t, cp, s.Name, "replaced.crt"),
		bundle:   certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey),
		key:      s,
	}
}

func startOf(ca *x509.Certificate) time.Time {
	return ca.NotBefore.Add(certs.Backdate)
}

func requestsBegun(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, uids ...types.UID) requestCAs {
	t.Helper()
	before := readRequestCAs(t, cp)
	pass(t, r, clock, cp)
	s := readRequestCAs(t, cp)
	if s.ca.Equal(before.ca) || len(s.replaced) != 1 || !s.replaced[0].Equal(before.ca) || !slices.Equal(uidsOn(s.key), uids) {
		t.Fatalf("%s holds %s beside %v for %v, want a new request CA beside %s for %v", s.key.Name, s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key), before.ca.Subject.CommonName, uids)
	}
	if !containsCert(s.bundle, before.ca) || !containsCert(s.bundle, s.ca) {
		t.Fatalf("the bundle holds %v, want both request CAs", subjects(s.bundle))
	}
	clock.SetTime(later(clock.Now(), startOf(s.ca)))
	return s
}

func askedFor(t *testing.T, cp *lodiav1alpha1.ControlPlane, clock *clocktesting.FakePassiveClock) func(bundle []*x509.Certificate) bool {
	t.Helper()
	kr := kubeconfigRequest(t, cp, p256(t))
	at := clocktesting.NewFakePassiveClock(later(clock.Now(), kr.CreationTimestamp.Time))
	reconcileRequest(t, requestReconciler(at), kr)
	chain, _ := issuedChain(t, freshRequest(t, kr))
	return func(bundle []*x509.Certificate) bool {
		return slices.ContainsFunc(bundle, func(root *x509.Certificate) bool { return certs.Verify(chain[0], root, at.Now(), chain[1:]...) == nil })
	}
}

func TestARequestCARotationRunsToCompleted(t *testing.T) {
	const (
		prepared  = "the new request CA signs every KubeconfigRequest: replace each kubeconfig issued before START, which is refused about a minute after END; a lower gracePeriodSeconds ends it sooner"
		next      = "the old request CAs leave dev-client-ca next, and each kubeconfig issued before START is refused about a minute after that"
		left      = "the old request CAs have left dev-client-ca, and each kubeconfig issued before START is refused about a minute after that; the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more; if that takes long, the conditions of ControlPlane dev say why"
		completed = "nothing trusts the old request CAs: each kubeconfig issued before START is refused"
	)
	for _, grace := range []time.Duration{0, time.Hour, 25 * time.Hour} {
		t.Run(grace.String(), func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "request-rotation-whole-"+grace.String())
			first, old := readClientCAs(t, cp), readRequestCAs(t, cp).ca
			leaves, stamp := kubeconfigLeaves(t, cp), reductionOf(t, cp)
			o := newRotation(t, cp, "rotate", int64(grace.Seconds()), ofRequestCA)
			r.Client = failingApply{Client: controller, secret: "dev-cakey-kubeconfig-requests"}
			reconcileFails(t, r, cp)
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "CertificatesReady of ControlPlane dev says what is missing" {
				t.Errorf("while the new request CA cannot be written the object says %q", message)
			}
			var writes []string
			r.Client = writeLog{Client: controller, writes: &writes}

			b := requestsBegun(t, r, clock, cp, o.UID)
			start := startOf(b.ca)
			end := start.Add(grace)
			says := func(reason, message string) *lodiav1alpha1.CredentialRotation {
				t.Helper()
				status := metav1.ConditionFalse
				if reason == lodiav1alpha1.ReasonCompleted {
					status = metav1.ConditionTrue
				}
				want := strings.NewReplacer("START", start.UTC().Format(time.RFC3339), "END", end.UTC().Format(time.RFC3339)).Replace(message)
				if got := readyMessage(t, o, status, reason); got != want {
					t.Errorf("%s says %q, want %q", reason, got, want)
				}
				fresh := freshRotation(t, o)
				if fresh.Status.GraceEndTime == nil || !fresh.Status.GraceEndTime.Time.Equal(end) {
					t.Errorf("the grace ends at %v in status, want %s", fresh.Status.GraceEndTime, end)
				}
				return fresh
			}
			if got := sinceOn(t, b.key); !got.Equal(start) {
				t.Errorf("the grace counts from %s, want the first write, %s", got, start)
			}
			if got := reductionOf(t, cp); got != stamp {
				t.Errorf("the bundle's stamp moved from %s to %s before the old request CA left", stamp, got)
			}
			if grace > 0 {
				says(lodiav1alpha1.ReasonPrepared, prepared)
				paused := freshControlPlane(t, cp)
				paused.Spec.Paused = new(true)
				if err := r.Wait(t.Context(), paused); err != nil {
					t.Fatal(err)
				}
				says(lodiav1alpha1.ReasonPaused, "ControlPlane dev is paused: none of its certificates and keys is written, and the rotation goes on once spec.paused is false")
				clock.SetTime(end.Add(-time.Second))
				if result := reconcileOnce(t, r, cp); result.RequeueAfter > time.Second {
					t.Errorf("a run a second before the grace is over asks for the next in %s", result.RequeueAfter)
				}
				if s := readRequestCAs(t, cp); !containsCert(s.bundle, old) {
					t.Fatal("the old request CA left before the grace was over")
				}
				clock.SetTime(end)
			} else {
				says(lodiav1alpha1.ReasonCompleting, next)
			}
			reconcileOnce(t, r, cp)
			if d := readRequestCAs(t, cp); containsCert(d.bundle, old) || !containsCert(d.bundle, b.ca) || !d.ca.Equal(b.ca) || len(d.replaced) != 0 {
				t.Fatalf("once the grace is over the bundle holds %v and the record %v", subjects(d.bundle), subjects(d.replaced))
			}
			if got := reductionOf(t, cp); got != stampOf(clock.Now()) {
				t.Errorf("the run that ended the trust in the old request CA left the stamp %s, moved from %s, want %s", got, stamp, stampOf(clock.Now()))
			}
			says(lodiav1alpha1.ReasonCompleting, left)

			reportTrustLost(t, cp)
			clock.SetTime(clock.Now().Add(time.Minute))
			reconcileOnce(t, r, cp)
			if done := says(lodiav1alpha1.ReasonCompleted, completed); done.Status.CompletionTime == nil || !done.Status.CompletionTime.Time.Equal(clock.Now().Truncate(time.Second)) {
				t.Errorf("completionTime is %v, want the time of the run after Tenant's report, %s", done.Status.CompletionTime, clock.Now())
			}
			if want := slices.Repeat([]string{"apply dev-cakey-kubeconfig-requests", "apply dev-client-ca"}, 2); !slices.Equal(writes, want) {
				t.Errorf("the rotation did %v, want %v", writes, want)
			}
			if c := readClientCAs(t, cp); !c.ca.Equal(first.ca) || !c.signer.Equal(first.signer) || !maps.EqualFunc(kubeconfigLeaves(t, cp), leaves, (*x509.Certificate).Equal) {
				t.Error("a rotation of the request CA changed the client CA, its signer or a kubeconfig of Lodia's")
			}
		})
	}
}

func TestARotationOfTheRequestCARefusesNoNewKubeconfigWhereverTheOperatorStops(t *testing.T) {
	for _, rest := range []bool{false, true} {
		name := fmt.Sprintf("request-rotation-stopped-%t", rest)
		writes := rotateRequestCARefusing(t, name, 0, rest)
		for nth := 1; nth <= writes; nth++ {
			t.Run(fmt.Sprintf("write %d, and the rest of the run: %t", nth, rest), func(t *testing.T) {
				t.Parallel()
				rotateRequestCARefusing(t, name+"-"+strconv.Itoa(nth), nth, rest)
			})
		}
	}
}

func rotateRequestCARefusing(t *testing.T, namespace string, nth int, rest bool) int {
	t.Helper()
	enforce(t)
	cp, r, clock := rotatingTenant(t, namespace)
	old := readRequestCAs(t, cp).ca
	accepted := askedFor(t, cp, clock)
	o := newRotation(t, cp, "rotate", 600, ofRequestCA)
	writes := 0
	r.Client = refusingNth{Client: controller, writes: &writes, nth: nth, rest: rest && nth > 0}
	for p := 1; ; p++ {
		if p > 20 {
			t.Fatal("the rotation did not end in 20 runs")
		}
		if now := time.Now(); now.After(clock.Now()) {
			clock.SetTime(now)
		}
		before := readRequestCAs(t, cp)
		stamp, previous := reductionOf(t, cp), writes
		_, err := attempt(t, r, cp)
		if err != nil && (nth <= previous || nth > writes) {
			t.Fatalf("run %d failed though it refused no write: %v", p, err)
		}
		if rest && writes >= nth {
			r.Client = refusingNth{Client: controller, writes: &writes}
		}
		after := readRequestCAs(t, cp)
		over := !before.ca.Equal(old) && !clock.Now().Before(startOf(before.ca).Add(10*time.Minute))
		if !over && !accepted(after.bundle) {
			t.Errorf("after run %d an API server with the bundle %v refuses a kubeconfig from before the rotation within its grace", p, subjects(after.bundle))
		}
		if over && containsCert(after.bundle, old) {
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
		}
		if again := askedFor(t, cp, clock); !again(before.bundle) || !again(after.bundle) {
			t.Errorf("after run %d an API server with the bundle %v or %v refuses a new kubeconfig", p, subjects(before.bundle), subjects(after.bundle))
		}
		if !containsCert(after.bundle, old) {
			if len(after.replaced) != 0 {
				t.Errorf("after run %d the bundle has lost the old request CA, which its Secret still records", p)
			}
			if reductionOf(t, cp) == stamp {
				t.Errorf("run %d ended the trust in the old request CA and left the bundle's stamp", p)
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
			reportTrustLost(t, cp)
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			return writes
		}
		if err == nil && !after.ca.Equal(old) {
			clock.SetTime(later(clock.Now(), startOf(after.ca).Add(10*time.Minute)))
		}
	}
}

func TestAnOperatorWhoseClockIsBehindEndsARotationOfTheRequestCAThatAnotherHasBegunToEnd(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-behind")
	old := readRequestCAs(t, cp).ca
	o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
	b := requestsBegun(t, r, clock, cp, o.UID)
	reportTrustLost(t, cp)
	stamp := reductionOf(t, cp)
	clock.SetTime(startOf(b.ca).Add(time.Hour))
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	if s := readRequestCAs(t, cp); len(s.replaced) != 0 || !containsCert(s.bundle, old) {
		t.Fatal("the run did not stop between the record and the bundle")
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.HasPrefix(message, "the old request CAs leave dev-client-ca next") {
		t.Errorf("Completing says %q, want the bundle's write still owed", message)
	}

	other := longLived()
	other.SignerPropagation, other.Clock = propagation, clocktesting.NewFakePassiveClock(time.Now())
	reconcileOnce(t, other, cp)
	if s := readRequestCAs(t, cp); containsCert(s.bundle, old) || len(s.replaced) != 0 {
		t.Fatalf("an operator whose clock is before the end of the grace left the bundle %v", subjects(s.bundle))
	}
	if got := reductionOf(t, cp); got <= stamp {
		t.Errorf("the bundle has the stamp %s, want one after %s, for which the API servers restart", got, stamp)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	reportTrustLost(t, cp)
	reconcileOnce(t, other, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
}

func TestARotationOfTheRequestCAWithoutAGraceIsNeverPrepared(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-no-grace")
	old := readRequestCAs(t, cp).ca
	o := newRotation(t, cp, "rotate", 0, ofRequestCA)
	clock.SetTime(startOf(old).Add(-time.Hour))
	reconcileOnce(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.HasPrefix(message, "the old request CAs leave dev-client-ca once every API server trusts the new one, at ") {
		t.Errorf("Completing says %q", message)
	}
}

func TestAnObjectOfTheRequestCAThatWaitsLowersTheGraceAndIsNext(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-queue")
	first := newRotation(t, cp, "first", 3600, ofRequestCA)
	b := requestsBegun(t, r, clock, cp, first.UID)
	second := newRotation(t, cp, "second", 600, ofRequestCA)
	pass(t, r, clock, cp)
	end := startOf(b.ca).Add(10 * time.Minute)
	if message, want := readyMessage(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress), "CredentialRotation first is rotating the request CA, with a grace until "+end.UTC().Format(time.RFC3339)+"; the rotation for this object starts by itself after that"; message != want {
		t.Errorf("the object that waits says %q, want %q", message, want)
	}
	clock.SetTime(end)
	reconcileOnce(t, r, cp)
	if s := readRequestCAs(t, cp); !s.ca.Equal(b.ca) || len(s.replaced) != 0 || !slices.Equal(uidsOn(s.key), []types.UID{first.UID}) {
		t.Fatalf("the Secret holds %s beside %v for %v, want the end of the rotation of the first object", s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key))
	}
	third := newRotation(t, cp, "third", 3600, ofRequestCA)
	reconcileOnce(t, r, cp)
	if uids := uidsOn(readRequestCAs(t, cp).key); !slices.Equal(uids, []types.UID{first.UID}) {
		t.Fatalf("before every API server has restarted for the first object the Secret names %v", uids)
	}
	expectRotation(t, first, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	for _, o := range []*lodiav1alpha1.CredentialRotation{second, third} {
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	}
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, first, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	requestsBegun(t, r, clock, cp, second.UID, third.UID)
}

func TestARenewalOfTheRequestCAThatAnObjectEndsSoonerRestartsTheAPIServers(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-ended-sooner")
	clock.SetTime(certs.RenewalTime(readRequestCAs(t, cp).ca))
	old := readRequestCAs(t, cp).ca
	b := requestsBegun(t, r, clock, cp)
	waits := newRotation(t, cp, "waits", 3600, ofRequestCA)
	pass(t, r, clock, cp)
	if message, want := readyMessage(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress), "a rotation of the request CA is under way, which no CredentialRotation asks for, with a grace until "+stampOf(startOf(b.ca).Add(time.Hour))+"; the rotation for this object starts by itself after that"; message != want {
		t.Errorf("the object that waits for the renewal says %q, want %q", message, want)
	}
	stamp := reductionOf(t, cp)
	newRotation(t, cp, "rotate", 0, ofRequestCA)
	pass(t, r, clock, cp)
	if s := readRequestCAs(t, cp); containsCert(s.bundle, old) || !containsCert(s.bundle, b.ca) || reductionOf(t, cp) <= stamp {
		t.Errorf("the bundle holds %v with the stamp %s, want it without the old request CA and a stamp after %s", subjects(s.bundle), reductionOf(t, cp), stamp)
	}
}

func TestTheRequestCAIsRenewedOnceTheRotationBeforeItIsCompleted(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-renewed")
	o := newRotation(t, cp, "rotate", 0, ofRequestCA)
	first := requestsBegun(t, r, clock, cp, o.UID)
	clock.SetTime(certs.RenewalTime(first.ca))
	reconcileOnce(t, r, cp)
	reconcileOnce(t, r, cp)
	if s := readRequestCAs(t, cp); !s.ca.Equal(first.ca) || len(s.replaced) != 0 {
		t.Fatalf("while an object is Completing the Secret holds %s beside %v, want %s alone", s.ca.Subject.CommonName, subjects(s.replaced), first.ca.Subject.CommonName)
	}
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	requestsBegun(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
}

func TestALostRequestCAIsReplacedAtOnceAndSignsOnceEveryAPIServerTrustsIt(t *testing.T) {
	for _, c := range []struct {
		name  string
		lose  func(*testing.T, *lodiav1alpha1.ControlPlane, *corev1.Secret)
		waits *int64
	}{
		{"deleted", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, s *corev1.Secret) { deleteSecrets(t, cp, s.Name) }, nil},
		{"unreadable", func(t *testing.T, _ *lodiav1alpha1.ControlPlane, s *corev1.Secret) {
			s.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("garbage")
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"deleted-beside-an-object-that-waits", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, s *corev1.Secret) { deleteSecrets(t, cp, s.Name) }, new(int64(600))},
		{"deleted-beside-an-object-without-a-grace", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, s *corev1.Secret) { deleteSecrets(t, cp, s.Name) }, new(int64(0))},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			enforce(t)
			cp, r, clock := rotatingTenant(t, "request-rotation-lost-"+c.name)
			old := readRequestCAs(t, cp).ca
			o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
			b := requestsBegun(t, r, clock, cp, o.UID)
			accepted := askedFor(t, cp, clock)
			var next *lodiav1alpha1.CredentialRotation
			uids, under := []types.UID{o.UID}, lodiav1alpha1.ReasonPreparing
			if c.waits != nil {
				next = newRotation(t, cp, "next", *c.waits, ofRequestCA)
				uids = []types.UID{next.UID, o.UID}
				if *c.waits == 0 {
					under = lodiav1alpha1.ReasonCompleting
				}
			}
			c.lose(t, cp, b.key)
			kr := kubeconfigRequest(t, cp, p256(t))
			if c.waits != nil && *c.waits > 0 {
				r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
				reconcileFails(t, r, cp)
				if message := readyMessage(t, next, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); message != "the new request CA signs KubeconfigRequests once every API server trusts it" {
					t.Errorf("while the bundle cannot be written Preparing says %q", message)
				}
				reconcileRequest(t, requestReconciler(clocktesting.NewFakePassiveClock(time.Now())), kr)
				if message := meta.FindStatusCondition(freshRequest(t, kr).Status.Conditions, lodiav1alpha1.ConditionReady).Message; message != "waiting for every API server to trust the request CA" {
					t.Errorf("while the bundle cannot be written the request says %q", message)
				}
				r.Client = controller
			}
			pass(t, r, clock, cp)
			s := readRequestCAs(t, cp)
			if s.ca.Equal(b.ca) || !slices.Equal(uidsOn(s.key), uids) || len(s.replaced) != 2 || !containsCert(s.replaced, old) || !containsCert(s.replaced, b.ca) || !accepted(s.bundle) {
				t.Fatalf("the Secret holds %s beside %v for %v and the bundle %v, want a new request CA beside the two before", s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key), subjects(s.bundle))
			}
			expectRotation(t, o, metav1.ConditionFalse, under)

			taken := appliedAt(t, secretOf(t, cp, "dev-client-ca")).Add(propagation + time.Second)
			at := clocktesting.NewFakePassiveClock(taken.Add(-time.Second))
			signer := requestReconciler(at)
			if result := reconcileRequest(t, signer, kr); result.RequeueAfter != time.Second {
				t.Errorf("a request that waits for the new request CA comes back in %s, want a second", result.RequeueAfter)
			}
			trusted := taken.UTC().Format(time.RFC3339)
			fresh := freshRequest(t, kr)
			expectReady(t, fresh, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
			if message := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReady).Message; message != "waiting for every API server to trust the request CA, at "+trusted {
				t.Errorf("the request says %q", message)
			}
			if c.waits != nil {
				clock.SetTime(later(time.Now(), startOf(s.ca)))
				reconcileOnce(t, r, cp)
				reason, want := lodiav1alpha1.ReasonPreparing, "the new request CA signs KubeconfigRequests once every API server trusts it, at "+trusted
				if *c.waits == 0 {
					reason, want = lodiav1alpha1.ReasonCompleting, "the old request CAs leave dev-client-ca once every API server trusts the new one, at "+trusted+", and each kubeconfig issued before "+stampOf(startOf(s.ca))+" is refused about a minute after that"
				}
				if message := readyMessage(t, next, metav1.ConditionFalse, reason); message != want {
					t.Errorf("%s says %q, want %q", reason, message, want)
				}
			}
			at.SetTime(taken)
			reconcileRequest(t, signer, kr)
			issuedChain(t, freshRequest(t, kr))
			if c.waits != nil {
				clock.SetTime(taken)
				reconcileOnce(t, r, cp)
				if *c.waits > 0 {
					expectRotation(t, next, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
				} else if s := readRequestCAs(t, cp); len(s.replaced) != 0 {
					t.Errorf("once every API server trusts the new request CA the Secret still holds %v", subjects(s.replaced))
				}
			}
		})
	}
}

func TestTheEndOfAGraceStandsWhateverTheNextObjectNames(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-ended")
	o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
	requestsBegun(t, r, clock, cp, o.UID)
	clock.SetTime(clock.Now().Add(time.Hour + propagation))
	reconcileOnce(t, r, cp)
	ended := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting).Status.GraceEndTime
	newRotation(t, cp, "next", 0, ofRequestCA)
	reconcileOnce(t, r, cp)
	if at := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting).Status.GraceEndTime; !at.Equal(ended) {
		t.Errorf("the grace that ended at %s ends at %s once another object waits", ended, at)
	}
}

func TestAnOldCopyOfTheRequestCA(t *testing.T) {
	t.Run("from before, in the middle", func(t *testing.T) {
		t.Parallel()
		enforce(t)
		cp, r, clock := rotatingTenant(t, "request-rotation-copy-middle")
		copied := readRequestCAs(t, cp)
		o := newRotation(t, cp, "rotate", 90000, ofRequestCA)
		b := requestsBegun(t, r, clock, cp, o.UID)
		accepted := askedFor(t, cp, clock)
		deleteSecrets(t, cp, copied.key.Name)
		putBack(t, cp, copied.key)
		r.Client = failingApply{Client: controller, secret: copied.key.Name}
		reconcileFails(t, r, cp)
		if s := readRequestCAs(t, cp); !accepted(s.bundle) {
			t.Fatalf("a run that could not take the copy back left the bundle %v", subjects(s.bundle))
		}
		r.Client = controller
		pass(t, r, clock, cp)
		stamp := reductionOf(t, cp)
		s := readRequestCAs(t, cp)
		if !s.ca.Equal(copied.ca) || len(s.replaced) != 1 || !s.replaced[0].Equal(b.ca) || len(uidsOn(s.key)) != 0 || !accepted(s.bundle) {
			t.Fatalf("the Secret holds %s beside %v for %v, want the request CA of the copy beside the newer one, for nobody", s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key))
		}
		want := "a rotation of the request CA is under way, which no CredentialRotation asks for, with a grace until " + stampOf(sinceOn(t, s.key).Add(25*time.Hour)) + "; the rotation for this object starts by itself after that"
		if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); message != want {
			t.Errorf("the object says %q, want %q", message, want)
		}
		clock.SetTime(sinceOn(t, s.key).Add(25*time.Hour - time.Second))
		reconcileOnce(t, r, cp)
		if s := readRequestCAs(t, cp); !containsCert(s.bundle, b.ca) {
			t.Error("the newer request CA left while a kubeconfig that it signed may be valid")
		}
		clock.SetTime(clock.Now().Add(time.Second))
		reconcileOnce(t, r, cp)
		if s := readRequestCAs(t, cp); containsCert(s.bundle, b.ca) || len(s.replaced) != 0 || !containsCert(s.bundle, copied.ca) || reductionOf(t, cp) != stamp {
			t.Errorf("a day later the bundle holds %v and its stamp moved: %t, want the request CA of the copy alone and no restart", subjects(s.bundle), reductionOf(t, cp) != stamp)
		}
	})
	t.Run("from before, after the end", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "request-rotation-copy-end")
		copied := readRequestCAs(t, cp)
		b := requestsBegun(t, r, clock, cp, newRotation(t, cp, "rotate", 0, ofRequestCA).UID)
		pass(t, r, clock, cp)
		deleteSecrets(t, cp, copied.key.Name)
		putBack(t, cp, copied.key)
		for range 2 {
			pass(t, r, clock, cp)
			if s := readRequestCAs(t, cp); s.ca.Equal(copied.ca) || containsCert(s.bundle, copied.ca) || !containsCert(s.bundle, b.ca) || !containsCert(s.bundle, s.ca) {
				t.Fatalf("the Secret holds %s and the bundle %v, want another request CA beside the last one, and none that the rotation has ended", s.ca.Subject.CommonName, subjects(s.bundle))
			}
		}
	})
	t.Run("from the middle, after the end", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "request-rotation-copy-of-the-middle")
		o := newRotation(t, cp, "rotate", 3600, ofRequestCA)
		b := requestsBegun(t, r, clock, cp, o.UID)
		lowerGrace(t, o, 0)
		pass(t, r, clock, cp)
		bundle := readRequestCAs(t, cp).bundle
		deleteSecrets(t, cp, b.key.Name)
		putBack(t, cp, b.key)
		pass(t, r, clock, cp)
		if s := readRequestCAs(t, cp); !s.ca.Equal(b.ca) || len(s.replaced) != 0 || !slices.EqualFunc(s.bundle, bundle, (*x509.Certificate).Equal) {
			t.Errorf("the Secret holds %s beside %v and the bundle %v, want all as the rotation left it", s.ca.Subject.CommonName, subjects(s.replaced), subjects(s.bundle))
		}
	})
}

func TestARotationOfTheRequestCAGoesOnWithoutTheClientCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-no-client-ca")
	first, old := readClientCAs(t, cp), readRequestCAs(t, cp).ca
	loseKey(t, cp)
	b := requestsBegun(t, r, clock, cp, newRotation(t, cp, "rotate", 0, ofRequestCA).UID)
	pass(t, r, clock, cp)
	want := []*x509.Certificate{first.ca, first.signer, b.ca}
	expectBundle(t, cp, want...)
	if got := readRequestCAs(t, cp).replaced; len(got) != 0 {
		t.Errorf("the record still holds %v, want %s gone", subjects(got), old.Subject.CommonName)
	}
}

func TestALostBundleLeavesTheRotationOfTheRequestCAToItsRecord(t *testing.T) {
	t.Run("in the middle", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "request-rotation-bundle-lost")
		old := readRequestCAs(t, cp).ca
		o := newRotation(t, cp, "rotate", 600, ofRequestCA)
		b := requestsBegun(t, r, clock, cp, o.UID)
		deleteSecrets(t, cp, "dev-client-ca")
		pass(t, r, clock, cp)
		if s := readRequestCAs(t, cp); !containsCert(s.bundle, old) || !containsCert(s.bundle, b.ca) {
			t.Errorf("the bundle written again holds %v, want both request CAs", subjects(s.bundle))
		}
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	})
	t.Run("and the client CA with it", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "request-rotation-bundle-and-client-ca-lost")
		under := newRotation(t, cp, "under-way", 600, ofRequestCA)
		b := requestsBegun(t, r, clock, cp, under.UID)
		before := readRequestCAs(t, cp).key
		loseKey(t, cp)
		deleteSecrets(t, cp, "dev-client-ca")
		o := newRotation(t, cp, "rotate", 0, ofRequestCA)
		pass(t, r, clock, cp)
		secrets := secretsOf(t, cp)
		if secrets["dev-client-ca"] != nil || secrets[before.Name].ResourceVersion != before.ResourceVersion {
			t.Error("the run wrote a bundle without the client CA, or a request CA that none can hold")
		}
		if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "CertificatesReady of ControlPlane dev says what is missing" {
			t.Errorf("the object says %q", message)
		}
		if message := readyMessage(t, under, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "Secret dev-client-ca is gone, and the rotation goes on once it is back: CertificatesReady of ControlPlane dev says what is missing" {
			t.Errorf("the object under way says %q", message)
		}
		if end := freshRotation(t, under).Status.GraceEndTime; end == nil || !end.Time.Equal(startOf(b.ca).Add(10*time.Minute)) {
			t.Errorf("the grace of the object under way ends at %v in status, want ten minutes after %s", end, startOf(b.ca))
		}
	})
}

func TestAnObjectOfOneCredentialBesideADriverOfTheOtherStartsItsOwnRotation(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-beside")
	requests := newRotation(t, cp, "requests", 3600, ofRequestCA)
	pass(t, r, clock, cp)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if ca := readClientCAs(t, cp); len(uidsOn(ca.key)) != 0 {
		t.Fatal("an object of the request CA started a rotation of the client CA")
	}
	client := newRotation(t, cp, "client", 0)
	pass(t, r, clock, cp)
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if ofClient, ofRequests := uidsOn(readClientCAs(t, cp).key), uidsOn(readRequestCAs(t, cp).key); !slices.Equal(ofClient, []types.UID{client.UID}) || !slices.Equal(ofRequests, []types.UID{requests.UID}) {
		t.Errorf("the client CA's Secret names %v and the request CA's %v, want an object each", ofClient, ofRequests)
	}
}

func TestBothCredentialsRotateAtOnceAndTheirOldOnesLeaveInOneStampedWrite(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-both")
	first := readClientCAs(t, cp)
	oldRequests := readRequestCAs(t, cp).ca
	client := newRotation(t, cp, "client", 0)
	requests := newRotation(t, cp, "requests", 1800, ofRequestCA)
	begun(t, r, clock, cp, client)
	fresh := readRequestCAs(t, cp)
	if !slices.Equal(uidsOn(fresh.key), []types.UID{requests.UID}) || !containsCert(fresh.bundle, fresh.ca) {
		t.Fatal("the rotation of the request CA did not start beside the client CA's")
	}
	taken(t, r, clock, cp)
	expectRotation(t, client, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	expectRotation(t, requests, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	before := reductionOf(t, cp)
	clock.SetTime(later(startOf(fresh.ca).Add(30*time.Minute+2*time.Second), time.Now().Add(15*time.Minute+2*time.Second)))
	reconcileOnce(t, r, cp)
	d, q := readClientCAs(t, cp), readRequestCAs(t, cp)
	if containsCert(d.bundle, first.ca) || len(d.replaced) != 0 || containsCert(q.bundle, oldRequests) || len(q.replaced) != 0 {
		t.Fatalf("one run left the old client CA on %v and the old request CA on %v", subjects(d.replaced), subjects(q.replaced))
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
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, client, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	expectRotation(t, requests, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
}

func TestTheEndOfARequestCARotationKeepsWhatAClientCARotationStillTrusts(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "request-rotation-end-keeps-signers")
	first := readClientCAs(t, cp)
	client := newRotation(t, cp, "client", 0)
	begun(t, r, clock, cp, client)
	taken(t, r, clock, cp)
	held := readClientCAs(t, cp).bundle
	old := readRequestCAs(t, cp).ca
	requests := newRotation(t, cp, "requests", 0, ofRequestCA)
	requestsBegun(t, r, clock, cp, requests.UID)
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
	if !containsCert(after, first.ca) || !containsCert(after, first.signer) {
		t.Error("the request CA's end dropped the old client CA or the kubelet signer")
	}
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
