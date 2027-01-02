// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"crypto/x509"
	"errors"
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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/testenv"
)

const propagation = 5 * time.Minute

func rotatingTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *pki.Part, *clocktesting.FakePassiveClock) {
	t.Helper()
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	return cp, r, clock
}

func pass(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if now := time.Now(); now.After(clock.Now()) {
		clock.SetTime(now)
	}
	reconcileOnce(t, r, cp)
}

func newRotation(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, grace int64, change ...func(*lodiav1alpha1.CredentialRotationSpec)) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	enforceRotations(t)
	o := &lodiav1alpha1.CredentialRotation{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace},
		Spec: lodiav1alpha1.CredentialRotationSpec{
			ControlPlaneRef:    lodiav1alpha1.LocalReference{Name: cp.Name},
			Credential:         lodiav1alpha1.RotationCredentialClientCA,
			RequestedBy:        requesterName(t),
			GracePeriodSeconds: &grace,
		},
	}
	for _, c := range change {
		c(&o.Spec)
	}
	if o.Spec.Credential == lodiav1alpha1.RotationCredentialClientCA ||
		o.Spec.Credential == lodiav1alpha1.RotationCredentialClusterCA && o.Spec.IfLost != lodiav1alpha1.IfLostReplace {
		o.Spec.GracePeriodSeconds = nil
	}
	if err := k8s.Create(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	return o
}

func freshRotation(t *testing.T, o *lodiav1alpha1.CredentialRotation) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	fresh := &lodiav1alpha1.CredentialRotation{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(o), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func expectRotation(t *testing.T, o *lodiav1alpha1.CredentialRotation, status metav1.ConditionStatus, reason string) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	fresh := freshRotation(t, o)
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReady)
	if c == nil {
		t.Fatalf("%s has no Ready", o.Name)
	}
	if c.Status != status || c.Reason != reason {
		t.Fatalf("%s's Ready is %s %s (%s), want %s %s", o.Name, c.Status, c.Reason, c.Message, status, reason)
	}
	if checked := c.ObservedGeneration; checked != 0 && checked != fresh.Generation {
		t.Errorf("%s's Ready observed generation %d, want %d, or 0 before it was checked", o.Name, checked, fresh.Generation)
	}
	return fresh
}

func lowerGrace(t *testing.T, o *lodiav1alpha1.CredentialRotation, grace int64) {
	t.Helper()
	fresh := freshRotation(t, o)
	fresh.Spec.GracePeriodSeconds = &grace
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

type clientCAs struct {
	ca, signer, next         *x509.Certificate
	replaced, record, bundle []*x509.Certificate
	key                      *corev1.Secret
}

func readClientCAs(t *testing.T, cp *lodiav1alpha1.ControlPlane) clientCAs {
	t.Helper()
	signer := secretOf(t, cp, "dev-kubelet-signer")
	s := clientCAs{key: secretOf(t, cp, "dev-cakey-client")}
	s.ca = parseTLS(t, s.key).Cert
	s.replaced = certificatesIn(t, cp, "dev-cakey-client", "replaced.crt")
	if len(signer.Data[lodiav1alpha1.TLSCertKey]) > 0 {
		s.signer = parseTLS(t, signer).Cert
	}
	if len(signer.Data["next.crt"]) > 0 {
		next, err := certs.Parse(signer.Data["next.crt"], signer.Data["next.key"])
		if err != nil {
			t.Fatal(err)
		}
		s.next = next.Cert
	}
	s.record = certificatesIn(t, cp, "dev-kubelet-signer", "replaced.crt")
	s.bundle = certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	return s
}

func sinceOn(t *testing.T, s *corev1.Secret) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, string(s.Data["rotation-since"]))
	if err != nil {
		t.Fatalf("%s holds no time: %v", s.Name, err)
	}
	return at
}

func uidsOn(s *corev1.Secret) []types.UID {
	var uids []types.UID
	for uid := range strings.FieldsSeq(string(s.Data["rotation-uid"])) {
		uids = append(uids, types.UID(uid))
	}
	return uids
}

func kubeconfigLeaves(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]*x509.Certificate {
	t.Helper()
	leaves := map[string]*x509.Certificate{}
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"} {
		leaves[name] = leafOf(t, secrets[name]).Cert
	}
	return leaves
}

func expectKubeconfigsUnder(t *testing.T, cp *lodiav1alpha1.ControlPlane, ca *x509.Certificate, at time.Time) {
	t.Helper()
	for name, leaf := range kubeconfigLeaves(t, cp) {
		if err := certs.Verify(leaf, ca, at); err != nil {
			t.Errorf("%s does not verify under %s: %v", name, ca.Subject.CommonName, err)
		}
	}
}

func backdateSecret(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, by time.Duration) {
	t.Helper()
	s := secretOf(t, cp, name)
	want := metav1.NewTime(appliedAt(t, s).Add(-by))
	s.ManagedFields = []metav1.ManagedFieldsEntry{{
		Manager: "test/" + want.UTC().Format("20060102T150405"), Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "v1",
		Time: &want, FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:type":{}}`),
	}}
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if got := appliedAt(t, secretOf(t, cp, name)); !got.Equal(want.Time) {
		t.Fatalf("%s last changed at %s, want %s", name, got, want)
	}
}

func begun(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) clientCAs {
	t.Helper()
	before := readClientCAs(t, cp)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if s.ca.Equal(before.ca) || len(s.replaced) != 1 || !s.replaced[0].Equal(before.ca) || !slices.Equal(uidsOn(s.key), []types.UID{o.UID}) {
		t.Fatalf("dev-cakey-client holds %s beside %v for %v, want a new client CA beside %s for %s", s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key), before.ca.Subject.CommonName, o.UID)
	}
	if !s.signer.Equal(before.signer) || s.next != nil {
		t.Fatal("a rotation of the client CA touched the kubelet signer")
	}
	return s
}

func signerBegun(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) clientCAs {
	t.Helper()
	before := readClientCAs(t, cp)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if !s.signer.Equal(before.signer) || s.next == nil || !slices.Equal(uidsOn(secretOf(t, cp, "dev-kubelet-signer")), []types.UID{o.UID}) {
		t.Fatalf("dev-kubelet-signer names %v, want another signer that waits beside the one that signs, for %s", uidsOn(secretOf(t, cp, "dev-kubelet-signer")), o.UID)
	}
	if !s.ca.Equal(before.ca) || len(s.replaced) != 0 {
		t.Fatal("a rotation of the kubelet signer touched the client CA")
	}
	return s
}

func taken(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	pass(t, r, clock, cp)
}

func handedOver(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	next := readClientCAs(t, cp).next
	taken(t, r, clock, cp)
	if s := readClientCAs(t, cp); !s.signer.Equal(next) || s.next != nil {
		t.Fatal("dev-kubelet-signer does not hold the next signer in place of the one before")
	}
}

func drained(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane) clientCAs {
	t.Helper()
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	return readClientCAs(t, cp)
}

func ended(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) clientCAs {
	t.Helper()
	begun(t, r, clock, cp, o)
	s := drained(t, r, clock, cp)
	if len(s.replaced) != 0 {
		t.Fatalf("dev-cakey-client still records %v", subjects(s.replaced))
	}
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	return s
}

func TestAPassWhoseWriteOfARotationConflictsComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-overtaken")
	o := newRotation(t, cp, "overtaken", 0)
	server := k8s.(client.WithWatch)
	r.Client = interceptor.NewClient(server, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.CredentialRotation); ok {
				c = testenv.Overtaken(server)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	clock.SetTime(time.Now())
	if result, err := attempt(t, r, cp); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Errorf("a pass whose write of a rotation's status conflicts returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
	r.Client = server
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
}

type writeLog struct {
	client.Client
	writes *[]string
	refuse string
}

func (c writeLog) apply(s *corev1.Secret) error {
	if s.Name == c.refuse {
		return errors.New("the API server refused the apply")
	}
	*c.writes = append(*c.writes, "apply "+s.Name)
	return nil
}

func (c writeLog) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return beforeApply{c.Client, c.apply}.Create(ctx, obj, opts...)
}

func (c writeLog) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return beforeApply{c.Client, c.apply}.Patch(ctx, obj, patch, opts...)
}

func (c writeLog) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		if "delete "+obj.GetName() == c.refuse {
			return errors.New("the API server refused the delete")
		}
		*c.writes = append(*c.writes, "delete "+obj.GetName())
	}
	return c.Client.Delete(ctx, obj, opts...)
}

const (
	joinAgain = "https://docs.lodia.io/guides/rotate-kubelet-signer/#when-the-nodes-have-to-join-again"
	cutOff    = "every node that still has an old certificate is cut off until it joins again"
	holdFirst = ": first set spec.health.holdControllerManager to false, then see " + joinAgain
)

func ofSigner(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential = lodiav1alpha1.RotationCredentialKubeletSigner
}

func replacing(s *lodiav1alpha1.CredentialRotationSpec) {
	s.IfLost = lodiav1alpha1.IfLostReplace
}

func saysReplace(t *testing.T, o *lodiav1alpha1.CredentialRotation, change ...func(*lodiav1alpha1.CredentialRotationSpec)) {
	t.Helper()
	fresh := freshRotation(t, o)
	for _, c := range append(change, replacing) {
		c(&fresh.Spec)
	}
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

func readyMessage(t *testing.T, o *lodiav1alpha1.CredentialRotation, status metav1.ConditionStatus, reason string) string {
	t.Helper()
	return meta.FindStatusCondition(expectRotation(t, o, status, reason).Status.Conditions, lodiav1alpha1.ConditionReady).Message
}

const (
	slow = "; if that takes long, the conditions of ControlPlane dev say why"
	end  = "; the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more" + slow
)

func says(t *testing.T, o *lodiav1alpha1.CredentialRotation, reason, format string, at ...time.Time) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	want := format
	for _, a := range at {
		want = strings.Replace(want, "%s", a.UTC().Format(time.RFC3339), 1)
	}
	status := metav1.ConditionFalse
	if reason == lodiav1alpha1.ReasonCompleted {
		status = metav1.ConditionTrue
	}
	if message := readyMessage(t, o, status, reason); message != want {
		t.Errorf("%s says %q, want %q", reason, message, want)
	}
	return freshRotation(t, o)
}

func apiServersRestarted(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	reportComponents(t, cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1", "restartTime": reductionOf(t, cp)}})
}

func TestAClientCARotationRunsToCompleted(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-whole")
	first, signers := readClientCAs(t, cp), secretOf(t, cp, "dev-kubelet-signer").ResourceVersion
	stamp := reductionOf(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	trusts := func(s clientCAs, ca bool) {
		t.Helper()
		if containsCert(s.bundle, first.ca) != ca || !containsCert(s.bundle, first.signer) {
			t.Fatalf("the bundle holds %v, want the old client CA: %t, and the signer", subjects(s.bundle), ca)
		}
	}
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes}

	b := begun(t, r, clock, cp, o)
	order := []string{"apply dev-cakey-client", "apply dev-client-ca", "apply dev-konnectivity-kubeconfig", "apply dev-controller-manager-kubeconfig", "apply dev-scheduler-kubeconfig", "apply dev-lodia-kubeconfig"}
	if !slices.Equal(writes, order) {
		t.Errorf("the first run did %v, want %v", writes, order)
	}
	trusts(b, true)
	expectKubeconfigsUnder(t, cp, b.ca, clock.Now())
	for name := range kubeconfigLeaves(t, cp) {
		leaf := leafOf(t, secretOf(t, cp, name))
		if err := certs.Verify(leaf.Cert, first.ca, clock.Now(), leaf.Links...); err != nil {
			t.Errorf("who trusts the old client CA alone refuses %s: %v", name, err)
		}
	}
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	shown := appliedAt(t, secretOf(t, cp, "dev-lodia-kubeconfig")).Add(15*time.Minute + time.Second)
	says(t, o, lodiav1alpha1.ReasonCompleting, "the old client CA leaves dev-client-ca once Lodia and the control plane's components use the new one, at %s", shown)

	clock.SetTime(shown)
	reconcileOnce(t, r, cp)
	d := readClientCAs(t, cp)
	trusts(d, false)
	if len(d.replaced) != 0 {
		t.Errorf("dev-cakey-client still records %v", subjects(d.replaced))
	}
	if got := reductionOf(t, cp); got != stampOf(clock.Now()) {
		t.Errorf("the run that ended the trust in the old client CA left the stamp %s, moved from %s, want %s", got, stamp, stampOf(clock.Now()))
	}
	says(t, o, lodiav1alpha1.ReasonCompleting, "the old client CA has left dev-client-ca"+end)

	reportTrustLost(t, cp)
	clock.SetTime(clock.Now().Add(time.Minute))
	reconcileOnce(t, r, cp)
	done := says(t, o, lodiav1alpha1.ReasonCompleted, "nothing trusts the old client CA")
	if done.Status.CompletionTime == nil || !done.Status.CompletionTime.Time.Equal(clock.Now().Truncate(time.Second)) {
		t.Errorf("completionTime is %v, want the time of the run after Tenant's report, %s", done.Status.CompletionTime, clock.Now())
	}
	if n := len(slices.DeleteFunc(writes, func(write string) bool { return write != "apply dev-cakey-client" })); n != 2 {
		t.Errorf("the rotation wrote dev-cakey-client %d times, want 2", n)
	}
	if got := secretOf(t, cp, "dev-kubelet-signer").ResourceVersion; got != signers {
		t.Error("the rotation of the client CA wrote dev-kubelet-signer")
	}
}

func TestAKubeletSignerRotationRunsToCompleted(t *testing.T) {
	t.Parallel()
	const signs = "the controller manager signs with the new kubelet signer from %s on"
	for _, c := range []struct {
		name                 string
		grace                time.Duration
		joins, leaves, ended string
	}{
		{"an hour", time.Hour, ": a node that joins again before that gets a certificate of the old one", ", and then " + cutOff + holdFirst, ": " + cutOff + ", see " + joinAgain},
		{"thirty days", 30 * day, "", ", and by then every node has renewed its certificate by itself", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "signer-rotation-"+strings.ReplaceAll(c.name, " ", "-"))
			first, stamp := readClientCAs(t, cp), reductionOf(t, cp)
			apiServersRestarted(t, cp)
			o := newRotation(t, cp, "rotate", int64(c.grace/time.Second), ofSigner)
			b := signerBegun(t, r, clock, cp, o)
			if !containsCert(b.bundle, first.signer) || !containsCert(b.bundle, b.next) {
				t.Fatalf("the bundle holds %v, want both signers", subjects(b.bundle))
			}
			takes := appliedAt(t, secretOf(t, cp, "dev-client-ca")).Add(propagation + time.Second)
			says(t, o, lodiav1alpha1.ReasonPreparing, "the new kubelet signer signs once every API server trusts it, at %s"+c.joins, takes)
			clock.SetTime(takes.Add(-time.Second))
			reconcileOnce(t, r, cp)
			if s := readClientCAs(t, cp); !s.signer.Equal(first.signer) {
				t.Fatal("the new signer signs before every API server trusts it")
			}
			clock.SetTime(takes)
			reconcileOnce(t, r, cp)
			since := takes.Add(propagation + time.Second)
			if s := readClientCAs(t, cp); !s.signer.Equal(b.next) || s.next != nil || !containsCert(s.bundle, first.signer) {
				t.Fatal("the new signer does not sign once every API server trusts it, or the old one has left")
			}
			if got := sinceOn(t, secretOf(t, cp, "dev-kubelet-signer")); !got.Equal(since) {
				t.Errorf("the grace counts from %s, want when the controller manager is sure to sign with the new one, %s", got, since)
			}
			says(t, o, lodiav1alpha1.ReasonPreparing, signs+c.joins, since)
			clock.SetTime(since)
			reconcileOnce(t, r, cp)
			if end := says(t, o, lodiav1alpha1.ReasonPrepared, "the old kubelet signer is trusted until %s"+c.leaves+"; a lower gracePeriodSeconds ends it sooner", since.Add(c.grace)).Status.GraceEndTime; end == nil || !end.Time.Equal(since.Add(c.grace)) {
				t.Errorf("the grace ends at %v in status, want %s", end, since.Add(c.grace))
			}
			clock.SetTime(since.Add(c.grace - time.Second))
			if result := reconcileOnce(t, r, cp); result.RequeueAfter > time.Second {
				t.Errorf("a run a second before the grace is over asks for the next in %s", result.RequeueAfter)
			}
			if s := readClientCAs(t, cp); !containsCert(s.bundle, first.signer) || reductionOf(t, cp) != stamp {
				t.Fatal("the old signer left within the grace, or the API servers restarted")
			}
			clock.SetTime(since.Add(c.grace))
			reconcileOnce(t, r, cp)
			if s := readClientCAs(t, cp); containsCert(s.bundle, first.signer) || len(s.record) != 0 || !containsCert(s.bundle, s.signer) || reductionOf(t, cp) != stampOf(clock.Now()) {
				t.Fatalf("after the grace the bundle holds %v with the stamp %s, want the new signer alone, and a restart", subjects(s.bundle), reductionOf(t, cp))
			}
			says(t, o, lodiav1alpha1.ReasonCompleting, "the old kubelet signer has left dev-client-ca"+c.ended+end)
			reportTrustLost(t, cp)
			reconcileOnce(t, r, cp)
			says(t, o, lodiav1alpha1.ReasonCompleted, "nothing trusts the old kubelet signer"+c.ended)
		})
	}
	t.Run("0", func(t *testing.T) {
		t.Parallel()
		const joins = "every node is cut off until it joins again, which works once this object is Completed" + holdFirst
		cp, r, clock := rotatingTenant(t, "signer-rotation-zero")
		first, stamp := readClientCAs(t, cp), reductionOf(t, cp)
		apiServersRestarted(t, cp)
		o := newRotation(t, cp, "rotate", 0, ofSigner)
		b := signerBegun(t, r, clock, cp, o)
		if containsCert(b.bundle, first.signer) || !containsCert(b.bundle, b.next) || !containsCert(b.bundle, first.ca) || reductionOf(t, cp) <= stamp {
			t.Fatalf("the first run left the bundle %v with the stamp %s, want the new signer alone beside the client CA, and a restart", subjects(b.bundle), reductionOf(t, cp))
		}
		clock.SetTime(clock.Now().Add(time.Hour))
		reconcileOnce(t, r, cp)
		if s := readClientCAs(t, cp); !s.signer.Equal(first.signer) || s.next == nil {
			t.Fatal("the new signer signs while an API server may trust the old one still")
		}
		says(t, o, lodiav1alpha1.ReasonCompleting, joins+"; the new kubelet signer signs once every API server has restarted and trusts it"+slow)
		apiServersRestarted(t, cp)
		reportTrustLost(t, cp)
		reconcileOnce(t, r, cp)
		since := clock.Now().Add(propagation + time.Second).Truncate(time.Second)
		if s := readClientCAs(t, cp); !s.signer.Equal(b.next) || s.next != nil || len(s.record) != 0 {
			t.Fatal("the new signer does not sign alone once every API server has restarted")
		}
		says(t, o, lodiav1alpha1.ReasonCompleting, joins+"; "+signs, since)
		clock.SetTime(since)
		reconcileOnce(t, r, cp)
		says(t, o, lodiav1alpha1.ReasonCompleted, "nothing trusts the old kubelet signer: "+cutOff+", see "+joinAgain)
	})
}

func TestTheOldClientCALeavesFifteenMinutesAfterTheLastKubeconfig(t *testing.T) {
	t.Parallel()
	waited := []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"}
	for _, last := range waited {
		t.Run(last, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-floor-"+strings.TrimPrefix(last, "dev-"))
			o := newRotation(t, cp, "rotate", 0)
			begun(t, r, clock, cp, o)
			for _, name := range waited {
				if name != last {
					backdateSecret(t, cp, name, time.Hour)
				}
			}
			at := appliedAt(t, secretOf(t, cp, last)).Add(15*time.Minute + time.Second)
			clock.SetTime(at.Add(-time.Second))
			reconcileOnce(t, r, cp)
			if s := readClientCAs(t, cp); len(s.replaced) != 1 {
				t.Fatalf("the old client CA left within fifteen minutes of the write of %s", last)
			}
			clock.SetTime(at)
			reconcileOnce(t, r, cp)
			if s := readClientCAs(t, cp); len(s.replaced) != 0 {
				t.Errorf("the old client CA did not leave fifteen minutes after the write of %s", last)
			}
		})
	}
}

func TestTheOldClientCAStaysWhileAKubeconfigIsNotOfTheNewOne(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-floor-refused")
	newRotation(t, cp, "rotate", 0)
	r.Client = failingApply{Client: controller, secret: "dev-lodia-kubeconfig"}
	reconcileFails(t, r, cp)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	reconcileFails(t, r, cp)
	clock.SetTime(time.Now().Add(time.Hour))
	reconcileFails(t, r, cp)
	if s := readClientCAs(t, cp); len(s.replaced) != 1 || len(s.bundle) < 4 {
		t.Errorf("dev-cakey-client records %v, want the old client CA while Lodia still shows a certificate of it", subjects(s.replaced))
	}
}

func TestTheOldSignerStaysUntilTheNewOneSignsHoweverLateTheOperatorComes(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-floor-late")
	first := readClientCAs(t, cp)
	signerBegun(t, r, clock, cp, newRotation(t, cp, "rotate", 60, ofSigner))
	clock.SetTime(clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); s.signer.Equal(first.signer) || len(s.record) != 1 || !containsCert(s.bundle, first.signer) {
		t.Errorf("the run that put the new signer in place of the old one recorded %v and the bundle %v, want the old one trusted while the controller manager signs with it", subjects(s.record), subjects(s.bundle))
	}
}

func TestARotationWhoseSignerOrBundleIsRefusedNamesNoTimeForTheNewSigner(t *testing.T) {
	t.Parallel()
	for _, refused := range []string{"dev-kubelet-signer", "dev-client-ca"} {
		t.Run(refused, func(t *testing.T) {
			t.Parallel()
			cp, r, _ := rotatingTenant(t, "rotation-no-time-"+strings.TrimPrefix(refused, "dev-"))
			o := newRotation(t, cp, "rotate", 3600, ofSigner)
			r.Client = failingApply{Client: controller, secret: refused}
			reconcileFails(t, r, cp)
			if refused == "dev-kubelet-signer" {
				says(t, o, lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady of ControlPlane dev says what is missing")
				return
			}
			says(t, o, lodiav1alpha1.ReasonPreparing, "the new kubelet signer signs once every API server has restarted and trusts it"+slow+": a node that joins again before that gets a certificate of the old one")
		})
	}
}

func signerPrepared(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) time.Time {
	t.Helper()
	signerBegun(t, r, clock, cp, o)
	handedOver(t, r, clock, cp)
	since := sinceOn(t, secretOf(t, cp, "dev-kubelet-signer"))
	clock.SetTime(since)
	reconcileOnce(t, r, cp)
	return since
}

func TestTheGraceOfASignerRotationWithinTheYearlyRenewalIsItsOwn(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-within-renewal")
	first := readClientCAs(t, cp).signer
	clock.SetTime(certs.RenewalTime(first).Add(time.Minute))
	for range 2 {
		reconcileOnce(t, r, cp)
	}
	renewed := readClientCAs(t, cp)
	if renewed.signer.Equal(first) || !containsCert(renewed.bundle, first) {
		t.Fatal("the signer of the renewal does not sign beside the first")
	}
	o := newRotation(t, cp, "rotate", 604800, ofSigner)
	for range 2 {
		reconcileOnce(t, r, cp)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	clock.SetTime(sinceOn(t, secretOf(t, cp, "dev-kubelet-signer")).Add(7 * day))
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); s.signer.Equal(renewed.signer) || containsCert(s.bundle, first) || containsCert(s.bundle, renewed.signer) {
		t.Errorf("a week after the new signer signs the bundle holds %v, want it without both before it", subjects(s.bundle))
	}
}

func TestALowerGraceEndsTheRotationSoonerAndIsKeptWithoutItsObject(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-falls")
	o := newRotation(t, cp, "rotate", 7200, ofSigner)
	since := signerPrepared(t, r, clock, cp, o)
	lowerGrace(t, o, 3600)
	reconcileOnce(t, r, cp)
	if s := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared); !s.Status.GraceEndTime.Time.Equal(since.Add(time.Hour)) {
		t.Errorf("with the grace lowered to an hour it ends at %s, want %s", s.Status.GraceEndTime, since.Add(time.Hour))
	}
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ into, replaced int }{{3599, 1}, {3600, 0}} {
		clock.SetTime(since.Add(time.Duration(c.into) * time.Second))
		reconcileOnce(t, r, cp)
		if s := readClientCAs(t, cp); len(s.record) != c.replaced {
			t.Fatalf("%d seconds into the grace dev-kubelet-signer records %v, want %d", c.into, subjects(s.record), c.replaced)
		}
		want := "every certificate verifies"
		if c.replaced > 0 {
			want += "; the rotation of the kubelet signer runs to its end without its CredentialRotation, with a grace until " + stampOf(since.Add(time.Hour))
		}
		if message := certificatesReady(t, cp).Message; message != want {
			t.Errorf("%d seconds into the grace CertificatesReady says %q, want %q", c.into, message, want)
		}
	}
}

func TestDeletingTheObjectAtAnyStepChangesNothing(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"begun", "handed-over", "left"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-deleted-"+step)
			first := readClientCAs(t, cp)
			o := newRotation(t, cp, "rotate", 60, ofSigner)
			at := func(here string) {
				t.Helper()
				if here != step {
					return
				}
				if err := k8s.Delete(t.Context(), o); err != nil {
					t.Fatal(err)
				}
				reconcileOnce(t, r, cp)
				want := ""
				switch here {
				case "begun":
					want = "; the rotation of the kubelet signer runs to its end without its CredentialRotation"
				case "handed-over":
					want = "; the rotation of the kubelet signer runs to its end without its CredentialRotation, with a grace until " + stampOf(sinceOn(t, secretOf(t, cp, "dev-kubelet-signer")).Add(time.Minute))
				}
				if c := certificatesReady(t, cp); c.Status != metav1.ConditionTrue || c.Message != "every certificate verifies"+want {
					t.Errorf("CertificatesReady is %s: %s, want True and %q", c.Status, c.Message, want)
				}
			}
			signerBegun(t, r, clock, cp, o)
			at("begun")
			handedOver(t, r, clock, cp)
			at("handed-over")
			clock.SetTime(sinceOn(t, secretOf(t, cp, "dev-kubelet-signer")).Add(time.Minute))
			reconcileOnce(t, r, cp)
			at("left")
			if d := readClientCAs(t, cp); len(d.record) != 0 || containsCert(d.bundle, first.signer) || d.signer.Equal(first.signer) {
				t.Fatal("the rotation did not run to its end")
			}
			versions, _ := resourceVersions(t, cp)
			clock.SetTime(clock.Now().Add(time.Hour))
			reconcileOnce(t, r, cp)
			if again, _ := resourceVersions(t, cp); !maps.Equal(again, versions) {
				t.Error("a run after the end wrote a Secret")
			}
		})
	}
}

func TestNoRotationOfTheClientCAStartsBesideALostBundle(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-no-bundle")
	first := readClientCAs(t, cp)
	deleteSecrets(t, cp, "dev-client-ca")
	o := newRotation(t, cp, "rotate", 0)
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "CertificatesReady of ControlPlane dev says what is missing" {
		t.Errorf("beside a bundle that could not be written again the object says %q", message)
	}
	r.Client = controller
	pass(t, r, clock, cp)
	if !readClientCAs(t, cp).ca.Equal(first.ca) {
		t.Fatal("a rotation started while the bundle was gone")
	}
	begun(t, r, clock, cp, o)
}

func TestAnOldCopyOfTheClientCA(t *testing.T) {
	t.Parallel()
	t.Run("in the middle", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "rotation-copy-middle")
		copied := secretOf(t, cp, "dev-cakey-client")
		first := readClientCAs(t, cp)
		o := newRotation(t, cp, "rotate", 0)
		b := begun(t, r, clock, cp, o)
		deleteSecrets(t, cp, "dev-cakey-client")
		putBack(t, cp, copied)
		pass(t, r, clock, cp)
		if s := readClientCAs(t, cp); !s.ca.Equal(first.ca) || len(s.replaced) != 1 || !s.replaced[0].Equal(b.ca) || len(uidsOn(s.key)) != 0 {
			t.Fatalf("dev-cakey-client holds %s beside %v for %v, want the client CA of the copy beside the newer one, for nobody", s.ca.Subject.CommonName, subjects(s.replaced), uidsOn(s.key))
		}
		want := "a rotation of the client CA that no CredentialRotation drives is under way; the rotation for this object starts by itself, at the latest after that"
		if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); message != want {
			t.Errorf("the object says %q, want %q", message, want)
		}
		backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
		pass(t, r, clock, cp)
		expectKubeconfigsUnder(t, cp, first.ca, clock.Now())
		if d := drained(t, r, clock, cp); len(d.replaced) != 0 || containsCert(d.bundle, b.ca) || !d.ca.Equal(first.ca) {
			t.Errorf("dev-cakey-client holds %s beside %v, want that of the copy alone at the end", d.ca.Subject.CommonName, subjects(d.replaced))
		}
	})
	t.Run("after the end", func(t *testing.T) {
		t.Parallel()
		cp, r, clock := rotatingTenant(t, "rotation-copy-end")
		copied := secretOf(t, cp, "dev-cakey-client")
		newest := ended(t, r, clock, cp, newRotation(t, cp, "rotate", 0))
		deleteSecrets(t, cp, "dev-cakey-client")
		putBack(t, cp, copied)
		before := namespaceSecrets(t, cp.Namespace)
		reconcileOnce(t, r, cp)
		expectKeyMissing(t, cp, clientCALost)
		if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
			t.Errorf("a run beside an old copy of the client CA wrote: %v, then %v", before, after)
		}
		deleteSecrets(t, cp, "dev-cakey-client")
		putBack(t, cp, newest.key)
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	})
}

func TestARotationEndsAcrossEachStopOfTheOperator(t *testing.T) {
	t.Parallel()
	for _, way := range []string{"client-ca", "signer-0", "signer-60"} {
		for _, rest := range []bool{false, true} {
			name := fmt.Sprintf("rotation-stopped-%s-%t", way, rest)
			writes := rotateRefusing(t, name, way, 0, rest)
			for nth := 1; nth <= writes; nth++ {
				t.Run(fmt.Sprintf("%s, write %d, and the rest of the run: %t", way, nth, rest), func(t *testing.T) {
					t.Parallel()
					rotateRefusing(t, name+"-"+strconv.Itoa(nth), way, nth, rest)
				})
			}
		}
	}
}

func rotateRefusing(t *testing.T, namespace, way string, nth int, rest bool) int {
	t.Helper()
	cp, r, clock := rotatingTenant(t, namespace)
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", map[string]int64{"signer-60": 60}[way], func(s *lodiav1alpha1.CredentialRotationSpec) {
		if way != "client-ca" {
			ofSigner(s)
		}
	})
	writes := 0
	r.Client = refusingNth{Client: controller, writes: &writes, nth: nth, rest: rest && nth > 0}
	for p := 1; ; p++ {
		if p > 30 {
			t.Fatal("the rotation did not end in 30 runs")
		}
		if now := time.Now(); now.After(clock.Now()) {
			clock.SetTime(now)
		}
		before := readClientCAs(t, cp)
		previous := writes
		_, err := attempt(t, r, cp)
		if err != nil && (nth <= previous || nth > writes) {
			t.Fatalf("run %d failed though it refused no write: %v", p, err)
		}
		if rest && writes >= nth {
			r.Client = refusingNth{Client: controller, writes: &writes}
		}
		after := readClientCAs(t, cp)
		for _, bundle := range [][]*x509.Certificate{before.bundle, after.bundle} {
			for name := range kubeconfigLeaves(t, cp) {
				leaf := leafOf(t, secretOf(t, cp, name))
				if !slices.ContainsFunc(bundle, func(root *x509.Certificate) bool {
					return certs.Verify(leaf.Cert, root, clock.Now(), leaf.Links...) == nil
				}) {
					t.Errorf("after run %d an API server with the bundle %v refuses %s", p, subjects(bundle), name)
				}
			}
			if after.signer != nil && !containsCert(bundle, after.signer) && way != "signer-0" {
				t.Errorf("after run %d an API server with the bundle %v refuses what the controller manager signs", p, subjects(bundle))
			}
		}
		if way == "client-ca" && !containsCert(after.bundle, first.signer) {
			t.Fatalf("after run %d the bundle %v refuses the nodes", p, subjects(after.bundle))
		}
		old := first.signer
		if way == "client-ca" {
			old = first.ca
		}
		if left := !containsCert(after.bundle, old) && after.next == nil; left {
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
			reportTrustLost(t, cp)
			clock.SetTime(clock.Now().Add(propagation + 2*time.Second))
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			return writes
		}
		switch {
		case err != nil || after.ca.Equal(first.ca) && after.signer.Equal(first.signer) && after.next == nil:
		case after.next != nil:
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
		default:
			clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
		}
	}
}

func TestWhatARotationMakesIsYoungerThanWhatIsThereWhateverTheClockSays(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-younger")
	before, requests := readClientCAs(t, cp), readRequestCAs(t, cp).ca
	newRotation(t, cp, "client", 0)
	newRotation(t, cp, "signer", 0, ofSigner)
	newRotation(t, cp, "requests", 0, ofRequestCA)
	clock.SetTime(clock.Now().Add(-time.Hour))
	reconcileOnce(t, r, cp)
	after := readClientCAs(t, cp)
	for name, c := range map[string]struct{ old, made *x509.Certificate }{"client CA": {before.ca, after.ca}, "kubelet signer": {before.signer, after.next}, "request CA": {requests, readRequestCAs(t, cp).ca}} {
		if c.made == nil || !c.made.NotBefore.After(c.old.NotBefore) {
			t.Errorf("an operator whose clock is an hour behind made no %s younger than the one from %s", name, c.old.NotBefore)
		}
	}
}

func TestAnOperatorWhoseClockIsBehindEndsARotationThatAnotherHasBegunToEnd(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-behind")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 3600, ofSigner)
	since := signerPrepared(t, r, clock, cp, o)
	reportTrustLost(t, cp)
	stamp := reductionOf(t, cp)
	clock.SetTime(since.Add(time.Hour))
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	if s := readClientCAs(t, cp); len(s.record) != 0 || !containsCert(s.bundle, first.signer) {
		t.Fatal("the run did not stop between the signers and the bundle")
	}
	says(t, o, lodiav1alpha1.ReasonCompleting, "the old kubelet signer leaves dev-client-ca next: "+cutOff+", see "+joinAgain)

	other := longLived()
	other.SignerPropagation, other.Clock = propagation, clocktesting.NewFakePassiveClock(time.Now())
	reconcileOnce(t, other, cp)
	if s := readClientCAs(t, cp); containsCert(s.bundle, first.signer) || len(s.record) != 0 {
		t.Fatalf("an operator whose clock is before the end of the grace left the bundle %v", subjects(s.bundle))
	}
	if got := reductionOf(t, cp); got <= stamp {
		t.Errorf("the bundle has the stamp %s, want one after %s, for which the API servers restart", got, stamp)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
}

func TestARunThatWritesNothingBesideAForeignSecretTellsTheRotations(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "rotation-blocked")
	ofClientCA, ofRequests := newRotation(t, cp, "client", 0), newRotation(t, cp, "requests", 0, ofRequestCA)
	holdSecret(t, cp)
	pass(t, r, clock, cp)
	for _, o := range []*lodiav1alpha1.CredentialRotation{ofClientCA, ofRequests} {
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	}
}

func TestWhatARotationMakesLivesAsLongAsWhatItReplaces(t *testing.T) {
	t.Parallel()
	life := func(c *x509.Certificate) time.Duration { return c.NotAfter.Sub(c.NotBefore) }
	cp, r, clock := rotatingTenant(t, "rotation-lifetimes")
	before, old := readClientCAs(t, cp), readRequestCAs(t, cp).ca
	after := begun(t, r, clock, cp, newRotation(t, cp, "client", 0))
	newRotation(t, cp, "signer", 3600, ofSigner)
	fresh := requestsBegun(t, r, clock, cp, newRotation(t, cp, "requests", 3600, ofRequestCA).UID).ca
	for _, c := range []struct {
		name     string
		old, new *x509.Certificate
	}{
		{"client CA", before.ca, after.ca},
		{"kubelet signer", before.signer, readClientCAs(t, cp).next},
		{"request CA", old, fresh},
	} {
		if life(c.new) != life(c.old) {
			t.Errorf("the rotation makes a %s that lives %s, want %s", c.name, life(c.new), life(c.old))
		}
	}
}
