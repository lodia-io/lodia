// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
)

func TestAFreshTenantIssuesItsFirstSignerInOnePass(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "signer-first")
	publishEndpoint(t, cp)
	reconcileOnce(t, r, cp)
	secrets := secretsOf(t, cp)
	if secrets["dev-kubelet-signer"].Data["next.crt"] != nil {
		t.Error("the first signer waits")
	}
	expectBundle(t, cp, parseTLS(t, secrets["dev-cakey-client"]).Cert, parseTLS(t, secrets["dev-cakey-kubeconfig-requests"]).Cert, parseTLS(t, secrets["dev-kubelet-signer"]).Cert)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestAFirstSignerIsStoredBeforeTheBundleTrustsIt(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "signer-first-refused")
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	if secrets := secretsOf(t, cp); secrets["dev-kubelet-signer"] != nil || secrets["dev-client-ca"] != nil {
		t.Fatal("a run that could not store the first signer wrote it or the client CA bundle")
	}
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	secrets := secretsOf(t, cp)
	if secrets["dev-client-ca"] != nil {
		t.Fatal("the client CA bundle was written although its apply failed")
	}
	first := parseTLS(t, secrets["dev-kubelet-signer"]).Cert
	r.Client = controller
	reconcileOnce(t, r, cp)
	secrets = secretsOf(t, cp)
	if !parseTLS(t, secrets["dev-kubelet-signer"]).Cert.Equal(first) || secrets["dev-kubelet-signer"].Data["next.crt"] != nil {
		t.Fatal("a stored first signer was issued again or waits")
	}
	expectBundle(t, cp, parseTLS(t, secrets["dev-cakey-client"]).Cert, parseTLS(t, secrets["dev-cakey-kubeconfig-requests"]).Cert, first)
}

func TestASignerWriteRefusedForFivePassesLeavesTheBundleAsItWas(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "signer-refused")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	before := secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey]
	if err := k8s.Delete(t.Context(), secretOf(t, cp, "dev-kubelet-signer")); err != nil {
		t.Fatal(err)
	}
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	for range 5 {
		reconcileFails(t, r, cp)
	}
	if got := secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey]; !bytes.Equal(got, before) {
		bundle, _ := certs.ParseCerts(got)
		t.Errorf("five runs that could not store a signer left the client CA bundle holding %v", subjects(bundle))
	}
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonIssuing ||
		c.Message != "not written yet: dev-client-ca, dev-kubelet-signer; apply Secret dev-kubelet-signer: the API server refused the apply; dev-kubelet-signer holds no usable signer; its successor signs once every API server trusts it" {
		t.Errorf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}
}

func TestEveryStateOfASignerReplacementSurvivesEachRefusedWrite(t *testing.T) {
	t.Parallel()
	for _, state := range []struct {
		name    string
		prepare func(*testing.T, *lodiav1alpha1.ControlPlane)
		lost    bool
	}{
		{"due", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { dueSigner(t, cp) }, false},
		{"lost", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			if err := k8s.Delete(t.Context(), secretOf(t, cp, "dev-kubelet-signer")); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"unreadable", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			s := secretOf(t, cp, "dev-kubelet-signer")
			s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: []byte("garbage"), lodiav1alpha1.TLSPrivateKeyKey: []byte("garbage")}
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"an-old-copy", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			storeSigner(t, cp, signerMadeAt(t, time.Now().Add(-20*time.Minute)))
		}, true},
		{"expired-signer", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			storeSigner(t, cp, signerMadeAt(t, time.Now().Add(-2*time.Hour)))
		}, true},
	} {
		t.Run(state.name, func(t *testing.T) {
			t.Parallel()
			writes := replaceSigner(t, "signer-"+state.name, state.prepare, state.lost, 0)
			for nth := 1; nth <= writes; nth++ {
				t.Run(strconv.Itoa(nth), func(t *testing.T) {
					t.Parallel()
					replaceSigner(t, "signer-"+state.name+"-"+strconv.Itoa(nth), state.prepare, state.lost, nth)
				})
			}
		})
	}
}

func signerMadeAt(t *testing.T, at time.Time) *certs.Certificate {
	t.Helper()
	c, err := certs.NewCA("kubelet-signer@1", at, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func isSigner(c *x509.Certificate) bool {
	return strings.HasPrefix(c.Subject.CommonName, "kubelet-signer@") && time.Now().Before(c.NotAfter)
}

func storeSigner(t *testing.T, cp *lodiav1alpha1.ControlPlane, c *certs.Certificate) {
	t.Helper()
	s := secretOf(t, cp, "dev-kubelet-signer")
	s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, c.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, c.Key)}
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func replaceSigner(t *testing.T, namespace string, prepare func(*testing.T, *lodiav1alpha1.ControlPlane), lost bool, nth int) int {
	t.Helper()
	const propagation = 2 * time.Second
	r := newReconciler(time.Hour)
	r.SignerPropagation = propagation
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	prepare(t, cp)
	clientCA := parseTLS(t, secretsOf(t, cp)["dev-cakey-client"]).Cert
	start := readSigner(t, cp)
	var initial []*x509.Certificate
	for _, c := range start.bundle {
		if isSigner(c) {
			initial = append(initial, c)
		}
	}
	writes := 0
	r.Client = refusingNth{Client: controller, writes: &writes, nth: nth}
	for pass := 1; ; pass++ {
		if pass > 20 {
			t.Fatal("the replacement did not complete in 20 runs")
		}
		before := readSigner(t, cp)
		previous := writes
		result, err := attempt(t, r, cp)
		end := time.Now()
		if err != nil && (nth <= previous || nth > writes) {
			t.Errorf("run %d failed though it refused no write: %v", pass, err)
		}
		after := readSigner(t, cp)
		for _, c := range after.bundle {
			if !containsCert(before.bundle, c) && isSigner(c) && !containsCert(slices.Concat(before.signer, before.next, after.signer, after.next), c) {
				t.Errorf("run %d added %s, whose key no Secret holds", pass, c.Subject.CommonName)
			}
		}
		if !bytes.Equal(mustBundle(t, after.bundle...), mustBundle(t, before.bundle...)) {
			for _, c := range after.bundle {
				if !c.Equal(clientCA) && !strings.HasPrefix(c.Subject.CommonName, "kubeconfig-requests-ca@") && !isSigner(c) {
					t.Errorf("after run %d the bundle holds %s, which is no CA of these and no valid signer", pass, c.Subject.CommonName)
				}
			}
		}
		var gained []string
		for _, c := range after.bundle {
			if isSigner(c) && !containsCert(start.bundle, c) {
				gained = append(gained, c.Subject.CommonName)
			}
		}
		if len(gained) > 1 {
			t.Errorf("after run %d the bundle gained %v in one replacement", pass, gained)
		}
		for _, c := range initial {
			if !containsCert(after.bundle, c) {
				t.Errorf("run %d dropped %s before it expired", pass, c.Subject.CommonName)
			}
		}
		for _, c := range before.next {
			if !containsCert(after.next, c) && !containsCert(after.signer, c) {
				t.Errorf("run %d lost the signer that waits, %s", pass, c.Subject.CommonName)
			}
		}
		if len(after.signer) == 1 && (len(before.signer) != 1 || !after.signer[0].Equal(before.signer[0])) {
			if !containsCert(before.bundle, after.signer[0]) || end.Before(before.applied.Add(propagation)) {
				t.Errorf("run %d wrote %s to dev-kubelet-signer before the bundle had held it unchanged for %s", pass, after.signer[0].Subject.CommonName, propagation)
			}
		}
		promoted := len(after.signer) == 1 && (len(start.signer) == 0 || !after.signer[0].Equal(start.signer[0]))
		if err == nil {
			c := certificatesReady(t, cp)
			if lost && !promoted && (c.Reason != lodiav1alpha1.ReasonIssuing || !strings.HasPrefix(c.Message, "dev-kubelet-signer holds no usable signer; its successor signs ")) ||
				(!lost || promoted) && c.Reason != lodiav1alpha1.ReasonIssued {
				t.Errorf("after run %d CertificatesReady is %s: %s", pass, c.Reason, c.Message)
			}
		}
		if err == nil && promoted && len(after.next) == 0 && containsCert(after.bundle, after.signer[0]) {
			versions, _ := resourceVersions(t, cp)
			reconcileOnce(t, r, cp)
			if again, _ := resourceVersions(t, cp); !maps.Equal(versions, again) {
				t.Error("a run after the replacement wrote a Secret")
			}
			want := append([]*x509.Certificate{clientCA, after.signer[0], parseTLS(t, secretsOf(t, cp)["dev-cakey-kubeconfig-requests"]).Cert}, initial...)
			expectBundle(t, cp, want...)
			return writes
		}
		if err == nil && after.unchanged(before) {
			time.Sleep(min(result.RequeueAfter, 2*propagation))
		}
	}
}

type signerState struct {
	signer, next, bundle []*x509.Certificate
	applied              time.Time
	versions             string
}

func readSigner(t *testing.T, cp *lodiav1alpha1.ControlPlane) signerState {
	t.Helper()
	var state signerState
	for _, name := range []string{"dev-kubelet-signer", "dev-client-ca"} {
		s := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, s); err != nil {
			if client.IgnoreNotFound(err) != nil {
				t.Fatal(err)
			}
			continue
		}
		state.versions += name + "=" + s.ResourceVersion + " "
		switch name {
		case "dev-kubelet-signer":
			if c, err := certs.Parse(s.Data[lodiav1alpha1.TLSCertKey], s.Data[lodiav1alpha1.TLSPrivateKeyKey]); err == nil {
				state.signer = []*x509.Certificate{c.Cert}
			}
			if c, err := certs.Parse(s.Data["next.crt"], s.Data["next.key"]); err == nil {
				state.next = []*x509.Certificate{c.Cert}
			}
		default:
			bundle, err := certs.ParseCerts(s.Data[lodiav1alpha1.CACertKey])
			if err != nil {
				t.Fatal(err)
			}
			state.bundle = bundle
			state.applied = appliedAt(t, s)
		}
	}
	return state
}

func (s signerState) unchanged(before signerState) bool {
	return s.versions == before.versions
}

func appliedAt(t *testing.T, s *corev1.Secret) time.Time {
	t.Helper()
	if len(s.ManagedFields) == 0 {
		t.Fatalf("%s has no managed fields", s.Name)
	}
	return slices.MaxFunc(s.ManagedFields, func(a, b metav1.ManagedFieldsEntry) int { return a.Time.Compare(b.Time.Time) }).Time.Time
}

func dueSigner(t *testing.T, cp *lodiav1alpha1.ControlPlane) *x509.Certificate {
	t.Helper()
	return signerIssued(t, cp, time.Now().Add(-50*time.Minute))
}

func signerIssued(t *testing.T, cp *lodiav1alpha1.ControlPlane, at time.Time) *x509.Certificate {
	t.Helper()
	due := signerMadeAt(t, at)
	bundle, err := certs.ParseCerts(secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	bundle = append(slices.DeleteFunc(bundle, isSigner), due.Cert)
	for name, content := range map[string]map[string][]byte{
		"dev-kubelet-signer": {lodiav1alpha1.TLSCertKey: mustPEM(t, due.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, due.Key)},
		"dev-client-ca":      {lodiav1alpha1.CACertKey: mustBundle(t, bundle...)},
	} {
		s := secretOf(t, cp, name)
		s.Data = content
		if err := k8s.Update(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	return due.Cert
}

type refusingNth struct {
	client.Client
	writes *int
	nth    int
	rest   bool
}

func (c refusingNth) count(*corev1.Secret) error {
	if *c.writes++; *c.writes == c.nth || c.rest && *c.writes > c.nth {
		return errors.New("the API server refused the write")
	}
	return nil
}

func (c refusingNth) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return beforeApply{c.Client, c.count}.Create(ctx, obj, opts...)
}

func (c refusingNth) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return beforeApply{c.Client, c.count}.Patch(ctx, obj, patch, opts...)
}

func (c refusingNth) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if s, ok := obj.(*corev1.Secret); ok {
		if err := c.count(s); err != nil {
			return err
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func TestASignerSignsOnceTheBundleHasStoodUnchangedByAnybody(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	r.SignerPropagation = 5 * time.Minute
	cp := controlPlane(t, "signer-propagation")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)
	original := parseTLS(t, secrets["dev-kubelet-signer"]).Cert
	clientCA := parseTLS(t, secrets["dev-cakey-client"]).Cert
	deleteSecrets(t, cp, "dev-kubelet-signer")
	if result := reconcileOnce(t, r, cp); result.RequeueAfter != time.Minute {
		t.Errorf("the run that trusts the signer that waits requeues after %s, want a minute while CertificatesReady is not True", result.RequeueAfter)
	}
	next := readSigner(t, cp).next[0]
	requests := parseTLS(t, secretsOf(t, cp)["dev-cakey-kubeconfig-requests"]).Cert
	expectBundle(t, cp, clientCA, next, original, requests)
	waits := func(want time.Duration) {
		t.Helper()
		at := appliedAt(t, secretOf(t, cp, "dev-client-ca")).Add(time.Second + 5*time.Minute)
		until := time.Until(at)
		result := reconcileOnce(t, r, cp)
		if s := readSigner(t, cp); len(s.signer) != 0 || !s.next[0].Equal(next) {
			t.Fatal("the signer that waits signs early")
		}
		if until < want/2 || until > want+2*time.Second || result.RequeueAfter < min(time.Until(at), time.Minute) || result.RequeueAfter >= min(until, time.Minute)+time.Second {
			t.Errorf("requeue after %s, want a minute, or the signer's turn in %s, at %s, where that is sooner", result.RequeueAfter, want, at)
		}
		if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonIssuing ||
			c.Message != "dev-kubelet-signer holds no usable signer; its successor signs once every API server trusts it" {
			t.Errorf("CertificatesReady is %s: %s, want the signer's turn at %s", c.Reason, c.Message, at)
		}
	}
	soon := func(left time.Duration) {
		t.Helper()
		ago := time.Since(appliedAt(t, secretOf(t, cp, "dev-client-ca"))).Truncate(time.Second)
		backdate(t, cp, 5*time.Minute-left-ago)
	}
	waits(5 * time.Minute)

	soon(50 * time.Second)
	waits(50 * time.Second)
	putBack(t, cp, secretOf(t, cp, "dev-client-ca"))
	waits(5 * time.Minute)

	soon(50 * time.Second)
	deleteSecrets(t, cp, "dev-cakey-kubeconfig-requests")
	waits(50 * time.Second)
	waits(5 * time.Minute)

	backdate(t, cp, 6*time.Minute)
	reconcileOnce(t, r, cp)
	if s := readSigner(t, cp); len(s.signer) != 1 || !s.signer[0].Equal(next) || len(s.next) != 0 {
		t.Fatal("the signer does not sign once the bundle has held it unchanged for the propagation")
	}
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestASignerSignsNoEarlierThanThePropagationAfterItsBundleWrite(t *testing.T) {
	t.Parallel()
	const propagation = 2 * time.Second
	r := newReconciler(time.Hour)
	r.SignerPropagation = propagation
	cp := controlPlane(t, "signer-promotion-second")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	dueSigner(t, cp)
	var written time.Time
	r.Client = beforeApply{controller, func(s *corev1.Secret) error {
		if s.Name == "dev-client-ca" {
			time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(1600 * time.Millisecond)))
			written = time.Now()
		}
		return nil
	}}
	reconcileOnce(t, r, cp)
	r.Client = controller
	if written.IsZero() {
		t.Fatal("the run with a due signer did not write the client CA bundle")
	}
	next := readSigner(t, cp).next[0]
	waitFor(t, 10*time.Second, func() bool {
		reconcileOnce(t, r, cp)
		end := time.Now()
		signs := readSigner(t, cp).signer[0].Equal(next)
		if signs && end.Before(written.Add(propagation)) {
			t.Fatalf("the signer signs %s after its bundle's write began, before the propagation of %s", end.Sub(written), propagation)
		}
		return signs
	})
}

func TestTheNextKubeletSignerWaitsForARestartOnlyWhereAnOldOneMayBeTrustedBehindTheBundle(t *testing.T) {
	t.Parallel()
	due := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, clock *clocktesting.FakePassiveClock) {
		t.Helper()
		clock.SetTime(certs.RenewalTime(readClientCAs(t, cp).signer).Add(time.Minute))
	}
	lost := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *clocktesting.FakePassiveClock) {
		t.Helper()
		deleteSecrets(t, cp, "dev-kubelet-signer")
	}
	for _, c := range []struct {
		name      string
		restarted bool
		begins    func(*testing.T, *lodiav1alpha1.ControlPlane, *clocktesting.FakePassiveClock)
		waits     bool
		says      string
	}{
		{"with-zero-and-no-rollout-ever-whole", false, func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *clocktesting.FakePassiveClock) {
			t.Helper()
			newRotation(t, cp, "leak", 0, ofSigner)
		}, true, ""},
		{"due-beside-a-restart-for-another-ca", true, due, false, ""},
		{"lost-beside-a-restart-that-may-be-for-a-zero", true, lost, true, "dev-kubelet-signer holds no usable signer; its successor signs once every API server has restarted and trusts it"},
		{"lost-and-no-rollout-ever-whole", false, lost, false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "signer-restart-"+c.name)
			first := readClientCAs(t, cp).signer
			if c.restarted {
				apiServersRestarted(t, cp)
				updateSecret(t, cp, "dev-client-ca", func(s *corev1.Secret) {
					s.Annotations[lodiav1alpha1.RestartTimeAnnotation] = stampOf(clock.Now().Add(time.Minute))
				})
			}
			templates, err := time.Parse(time.RFC3339, reductionOf(t, cp))
			if err != nil {
				t.Fatal(err)
			}
			signs := func() bool {
				t.Helper()
				attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), TemplateTime: templates})
				s := readClientCAs(t, cp).signer
				return s != nil && !s.Equal(first)
			}
			c.begins(t, cp, clock)
			for range 2 {
				signs()
			}
			clock.SetTime(later(clock.Now(), time.Now()).Add(propagation + 2*time.Second))
			if signs() == c.waits {
				t.Errorf("without the restart that the bundle asks for the next signer signs: %t", c.waits)
			}
			if said := certificatesReady(t, cp).Message; c.says != "" && said != c.says {
				t.Errorf("CertificatesReady says %q, want %q", said, c.says)
			}
			apiServersRestarted(t, cp)
			if !signs() {
				t.Error("once every API server has restarted the next signer does not sign")
			}
		})
	}
}

func TestAnOldKubeletSignerThatLeaksDuringARenewalLeavesWithARestart(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "signer-leaks-in-a-renewal")
	first := readClientCAs(t, cp).signer
	clock.SetTime(certs.RenewalTime(first).Add(time.Minute))
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); !s.signer.Equal(first) || !containsCert(s.bundle, first) {
		t.Fatalf("%s signs and the bundle holds %v, want the old signer in the middle of the renewal", s.signer.Subject.CommonName, subjects(s.bundle))
	}
	backdateSecret(t, cp, "dev-client-ca", appliedAt(t, secretOf(t, cp, "dev-client-ca")).Sub(clock.Now().Truncate(time.Second)))
	newRotation(t, cp, "leak", 0, ofSigner)
	clock.SetTime(clock.Now().Add(time.Minute))
	reconcileOnce(t, r, cp)
	if containsCert(readClientCAs(t, cp).bundle, first) {
		t.Fatal("the signer that has leaked is still trusted")
	}
	if got, want := reductionOf(t, cp), stampOf(clock.Now()); got != want {
		t.Errorf("the bundle that lost it has the stamp %s, want %s", got, want)
	}
}

func TestASignerThatWaitsOutlivesAPassWithoutTheClientCA(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	r.SignerPropagation = time.Hour
	cp := controlPlane(t, "signer-next-client-ca-lost")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	dueSigner(t, cp)
	reconcileOnce(t, r, cp)
	before := secretOf(t, cp, "dev-kubelet-signer")
	key := secretOf(t, cp, "dev-cakey-client")
	loseKey(t, cp)
	for _, ready := range []metav1.ConditionStatus{metav1.ConditionFalse, metav1.ConditionTrue} {
		reason := lodiav1alpha1.ReasonKeyMissing
		if ready == metav1.ConditionTrue {
			putBack(t, cp, key)
			reason = lodiav1alpha1.ReasonIssued
		}
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, ready, reason)
		if after := secretOf(t, cp, "dev-kubelet-signer"); len(before.Data["next.crt"]) == 0 || !maps.EqualFunc(after.Data, before.Data, bytes.Equal) {
			t.Fatalf("beside a client CA that is there: %s, a run changed the signers", ready)
		}
	}
}

func TestASignerWakesThePassAtItsRenewal(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "signer-wake")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	soon := signerIssued(t, cp, time.Now().Add(-38*time.Minute))
	renewal := certs.RenewalTime(soon)
	before := time.Now()
	result := reconcileOnce(t, r, cp)
	if after := time.Now(); result.RequeueAfter < renewal.Sub(after) || result.RequeueAfter > renewal.Sub(before)+time.Second {
		t.Errorf("requeue after %s, want the signer's renewal at %s", result.RequeueAfter, renewal)
	}
}

func backdate(t *testing.T, cp *lodiav1alpha1.ControlPlane, by time.Duration) {
	t.Helper()
	backdateSecret(t, cp, "dev-client-ca", by)
}

func TestALostKubeletSignerAndBundleAreKeyMissing(t *testing.T) {
	t.Parallel()
	beside := func(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *pki.Part) {
		t.Helper()
		r := newReconciler(time.Hour)
		r.SignerPropagation = time.Hour
		cp := controlPlane(t, namespace)
		publishEndpoint(t, cp)
		reconcile(t, r, cp)
		deleteSecrets(t, cp, "dev-etcd-client-1")
		reconcile(t, r, cp)
		expectGenerations(t, cp, 2)
		return cp, r
	}
	promote := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, r *pki.Part) {
		t.Helper()
		for range 2 {
			reconcileOnce(t, r, cp)
		}
		backdate(t, cp, time.Hour+time.Second)
		reconcileOnce(t, r, cp)
		if s := readSigner(t, cp); len(s.signer) != 1 || len(s.next) != 0 {
			t.Fatal("the signer does not sign past the propagation")
		}
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	}
	expectLost := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, message string) {
		t.Helper()
		if c := certificatesReady(t, cp); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonKeyMissing || c.Message != message {
			t.Errorf("CertificatesReady is %s %s: %q, want KeyMissing %q", c.Status, c.Reason, c.Message, message)
		}
	}

	t.Run("the bundle put back", func(t *testing.T) {
		cp, r := beside(t, "signer-lost-bundle-back")
		copies := secretsOf(t, cp)
		lost := parseTLS(t, copies["dev-kubelet-signer"]).Cert
		deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
		before := namespaceSecrets(t, cp.Namespace)
		reconcileOnce(t, r, cp)
		expectLost(t, cp, signerLost)
		if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
			t.Errorf("a run beside the lost signer and bundle wrote: %v, then %v", before, after)
		}

		putBack(t, cp, copies["dev-client-ca"])
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonIssuing)
		if bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey); !containsCert(bundle, lost) {
			t.Errorf("the bundle put back holds %v, without the lost signer %s", subjects(bundle), lost.Subject.CommonName)
		}
		promote(t, cp, r)
		if record := certificatesIn(t, cp, "dev-kubelet-signer", "replaced.crt"); !containsCert(record, lost) {
			t.Errorf("dev-kubelet-signer records %v, without the lost signer", subjects(record))
		}
	})

	t.Run("past a replacement, the bundle from a running pod", func(t *testing.T) {
		cp, r := beside(t, "signer-lost-file")
		before := secretsOf(t, cp)["dev-kubelet-signer"]
		deleteSecrets(t, cp, "dev-kubelet-signer")
		reconcileOnce(t, r, cp)
		promote(t, cp, r)
		copies := secretsOf(t, cp)
		lost := parseTLS(t, copies["dev-kubelet-signer"]).Cert
		file := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
		deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
		reconcileOnce(t, r, cp)
		expectLost(t, cp, signerLost)
		putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: mustBundle(t, file...)}})
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonIssuing)
		if bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey); !containsCert(bundle, lost) {
			t.Errorf("the bundle from a running pod holds %v, without the lost signer %s", subjects(bundle), lost.Subject.CommonName)
		}
		putBack(t, cp, before)
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		if !containsCert(certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey), lost) || !containsCert(certificatesIn(t, cp, "dev-kubelet-signer", "replaced.crt"), lost) {
			t.Errorf("the lost signer %s is not in the bundle and the record of the copy put back", lost.Subject.CommonName)
		}
		if len(readSigner(t, cp).next) != 0 {
			t.Error("another signer waits once a usable one was back")
		}
	})

	t.Run("the signer put back", func(t *testing.T) {
		cp, r := beside(t, "signer-lost-signer-back")
		copies := secretsOf(t, cp)
		deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
		reconcileOnce(t, r, cp)
		expectLost(t, cp, signerLost)
		putBack(t, cp, copies["dev-kubelet-signer"])
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		if got := secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey]; !bytes.Equal(got, copies["dev-client-ca"].Data[lodiav1alpha1.CACertKey]) {
			t.Error("the bundle was not written again as it was")
		}
	})

	for _, row := range []struct {
		name, namespace string
		crt             []byte
	}{
		{"an empty ca.crt put back", "signer-lost-empty-bundle", []byte{}},
		{"a ca.crt without a certificate put back", "signer-lost-no-certificate", []byte("not a certificate\n")},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp, r := beside(t, row.namespace)
			deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca")
			reconcileOnce(t, r, cp)
			expectLost(t, cp, signerLost)
			putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: row.crt}})
			before := namespaceSecrets(t, cp.Namespace)
			reconcileOnce(t, r, cp)
			expectLost(t, cp, signerLost)
			if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
				t.Errorf("a run beside the lost signer and a bundle without a certificate wrote: %v, then %v", before, after)
			}
		})
	}

	t.Run("beside a lost front-proxy CA", func(t *testing.T) {
		cp, r := beside(t, "signer-lost-front-proxy")
		deleteSecrets(t, cp, "dev-kubelet-signer", "dev-client-ca", "dev-cakey-front-proxy", "dev-front-proxy-ca")
		reconcileOnce(t, r, cp)
		expectLost(t, cp, signerLost+"; "+internalCALost("front-proxy"))
	})

	t.Run("every generation gone too", func(t *testing.T) {
		cp, r := beside(t, "signer-lost-generations")
		var lost []string
		for name := range secretsOf(t, cp) {
			if etcdGeneration(name) > 0 {
				lost = append(lost, name)
			}
		}
		deleteSecrets(t, cp, append(lost, "dev-kubelet-signer", "dev-client-ca")...)
		reconcileOnce(t, r, cp)
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		secrets := secretsOf(t, cp)
		expectBundle(t, cp, parseTLS(t, secrets["dev-cakey-client"]).Cert, parseTLS(t, secrets["dev-kubelet-signer"]).Cert, parseTLS(t, secrets["dev-cakey-kubeconfig-requests"]).Cert)
	})
}

func TestALostClientCABundleIsWrittenAsItWas(t *testing.T) {
	t.Parallel()
	t.Run("the first signer's", func(t *testing.T) {
		r := newReconciler(time.Hour)
		cp := controlPlane(t, "signer-records-first")
		publishEndpoint(t, cp)
		reconcile(t, r, cp)
		before := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
		deleteSecrets(t, cp, "dev-client-ca")
		reconcileOnce(t, r, cp)
		expectBundle(t, cp, before...)
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	})

	t.Run("past a replacement and a lost request CA", func(t *testing.T) {
		cp, r, now, replaced := promotedSigner(t, "signer-records-replaced", false)
		reconcileOnce(t, r, cp)
		renewed := certificatesIn(t, cp, "dev-cakey-kubeconfig-requests", "replaced.crt")
		if len(renewed) != 1 {
			t.Fatalf("dev-cakey-kubeconfig-requests records %v after its renewal, want the request CA it replaced", subjects(renewed))
		}
		lost := parseTLS(t, secretOf(t, cp, "dev-cakey-kubeconfig-requests")).Cert
		deleteSecrets(t, cp, "dev-cakey-kubeconfig-requests")
		now.SetTime(now.Now().Add(time.Minute))
		reconcileOnce(t, r, cp)
		reconcileOnce(t, r, cp)
		if got := certificatesIn(t, cp, "dev-kubelet-signer", "replaced.crt"); !bytes.Equal(mustBundle(t, got...), mustBundle(t, replaced)) {
			t.Errorf("dev-kubelet-signer records %v, want the replaced signer %s", subjects(got), replaced.Subject.CommonName)
		}
		if got, want := certificatesIn(t, cp, "dev-cakey-kubeconfig-requests", "replaced.crt"), append([]*x509.Certificate{lost}, renewed...); !bytes.Equal(mustBundle(t, got...), mustBundle(t, want...)) {
			t.Errorf("dev-cakey-kubeconfig-requests records %v, want the lost and the renewed request CAs %v", subjects(got), subjects(want))
		}
		before := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
		if !containsCert(before, replaced) || !containsCert(before, lost) || !containsCert(before, renewed[0]) {
			t.Fatalf("the bundle holds %v, without the replaced signer or request CAs", subjects(before))
		}
		records := []string{"dev-client-ca", "dev-kubelet-signer", "dev-cakey-kubeconfig-requests"}
		versions, _ := resourceVersions(t, cp)
		reconcileOnce(t, r, cp)
		again, _ := resourceVersions(t, cp)
		for _, name := range records {
			if versions[name] != again[name] {
				t.Errorf("%s was written by a run over an unchanged tenant", name)
			}
		}

		deleteSecrets(t, cp, "dev-client-ca")
		reconcileOnce(t, r, cp)
		expectBundle(t, cp, before...)
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)

	})

	t.Run("while a signer waits", func(t *testing.T) {
		r := newReconciler(time.Hour)
		r.SignerPropagation = time.Hour
		cp := controlPlane(t, "signer-records-waits")
		publishEndpoint(t, cp)
		reconcile(t, r, cp)
		deleteSecrets(t, cp, "dev-kubelet-signer")
		reconcileOnce(t, r, cp)
		before := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
		deleteSecrets(t, cp, "dev-client-ca")
		reconcileOnce(t, r, cp)
		expectBundle(t, cp, before...)
		reconcileOnce(t, r, cp)
		at := appliedAt(t, secretOf(t, cp, "dev-client-ca")).Add(time.Second + time.Hour)
		if c := certificatesReady(t, cp); len(readSigner(t, cp).signer) != 0 || c.Message != "dev-kubelet-signer holds no usable signer; its successor signs once every API server trusts it" {
			t.Errorf("CertificatesReady is %s: %s, want the signer to wait for the bundle that was written again, until %s", c.Reason, c.Message, at)
		}
	})

	t.Run("lost right after the promotion", func(t *testing.T) {
		cp, r, _, replaced := promotedSigner(t, "signer-records-promotion", false)
		deleteSecrets(t, cp, "dev-client-ca")
		reconcileOnce(t, r, cp)
		if bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey); !containsCert(bundle, replaced) {
			t.Errorf("the bundle holds %v, without the signer the promotion replaced", subjects(bundle))
		}
	})

	t.Run("the operator's signers promoted ten days late", func(t *testing.T) {
		start := time.Now()
		now := clocktesting.NewFakePassiveClock(start)
		r := longLived()
		r.Clock = now
		cp := controlPlane(t, "signer-records-year")
		publishEndpoint(t, cp)
		reconcile(t, r, cp)
		first := parseTLS(t, secretOf(t, cp, "dev-kubelet-signer")).Cert
		due := certs.RenewalTime(first).Add(time.Minute)
		now.SetTime(due)
		reconcileOnce(t, r, cp)
		now.SetTime(due.Add(10 * day))
		for range 3 {
			reconcileOnce(t, r, cp)
		}
		second := secretOf(t, cp, "dev-kubelet-signer")
		if parseTLS(t, second).Cert.Equal(first) {
			t.Fatal("the due signer was not replaced")
		}
		now.SetTime(due.Add(35 * day))
		deleteSecrets(t, cp, "dev-client-ca")
		reconcileOnce(t, r, cp)
		if bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey); !containsCert(bundle, first) {
			t.Errorf("the bundle lost 35 days after its successor's issuance holds %v, without the predecessor %s", subjects(bundle), first.Subject.CommonName)
		}
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		stamp := reductionOf(t, cp)
		now.SetTime(sinceOn(t, second).Add(30 * day))
		reconcileOnce(t, r, cp)
		if bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey); containsCert(bundle, first) || reductionOf(t, cp) != stamp {
			t.Errorf("thirty days after its successor signs %s is in the bundle %v, or its end, by which every certificate of it has ended, restarts the API servers", first.Subject.CommonName, subjects(bundle))
		}
	})
}

func promotedSigner(t *testing.T, namespace string, gateway bool) (*lodiav1alpha1.ControlPlane, *pki.Part, *clocktesting.FakePassiveClock, *x509.Certificate) {
	t.Helper()
	start := time.Now()
	now := clocktesting.NewFakePassiveClock(start)
	r := newReconciler(time.Hour)
	r.Clock = now
	var cp *lodiav1alpha1.ControlPlane
	if gateway {
		cp = controlPlaneAt(t, namespace, gatewayEndpoint())
		publishGatewayEndpoint(t, cp)
	} else {
		cp = controlPlane(t, namespace)
		publishEndpoint(t, cp)
	}
	reconcile(t, r, cp)
	first := parseTLS(t, secretOf(t, cp, "dev-kubelet-signer")).Cert
	now.SetTime(start.Add(41 * time.Minute))
	for range 3 {
		reconcileOnce(t, r, cp)
	}
	if s := readSigner(t, cp); len(s.next) != 0 || s.signer[0].Equal(first) {
		t.Fatal("the due signer was not promoted in three runs")
	}
	return cp, r, now, first
}

func certificatesIn(t *testing.T, cp *lodiav1alpha1.ControlPlane, name, key string) []*x509.Certificate {
	t.Helper()
	data := secretOf(t, cp, name).Data[key]
	if data == nil {
		return nil
	}
	list, err := certs.ParseCerts(data)
	if err != nil {
		t.Fatalf("%s %s: %v", name, key, err)
	}
	return list
}

func deleteSecrets(t *testing.T, cp *lodiav1alpha1.ControlPlane, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace}}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestASignerPutBackSignsAndTheOneThatWaitedStaysTrusted(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	r.SignerPropagation = time.Hour
	cp := controlPlane(t, "signer-restored")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	original := secretOf(t, cp, "dev-kubelet-signer")
	deleteSecrets(t, cp, original.Name)
	reconcileOnce(t, r, cp)
	next := readSigner(t, cp).next[0]
	putBack(t, cp, original)
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)
	if s := readSigner(t, cp); !s.signer[0].Equal(parseTLS(t, original).Cert) || len(s.next) != 0 {
		t.Error("the signer put back does not sign alone")
	}
	expectBundle(t, cp, parseTLS(t, secrets["dev-cakey-client"]).Cert, parseTLS(t, original).Cert, parseTLS(t, secrets["dev-cakey-kubeconfig-requests"]).Cert, next)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestTheNewestCopyOfTheSignerLetsItsNodesInAfterTheManagementClusterIsBackFromASnapshot(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "signer-snapshot")
	first, signer, bundle := readClientCAs(t, cp), secretOf(t, cp, "dev-kubelet-signer"), secretOf(t, cp, "dev-client-ca")
	o := newRotation(t, cp, "rotate", 3600, ofSigner)
	signerPrepared(t, r, clock, cp, o)
	newest := secretOf(t, cp, "dev-kubelet-signer")
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	putBack(t, cp, signer)
	putBack(t, cp, bundle)
	reconcileOnce(t, r, cp)
	putBack(t, cp, newest)
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); !s.signer.Equal(parseTLS(t, newest).Cert) || !containsCert(s.bundle, s.signer) || !containsCert(s.bundle, first.signer) {
		t.Errorf("with the newest copy back the bundle holds %v, want the signer that signed last and the one before it", subjects(s.bundle))
	}
}

func TestADueSignerThatWasPutBackBeforeTheFirstEtcdIsRenewedAfterItAndRefusesNoNode(t *testing.T) {
	t.Parallel()
	old, _, clock := rotatingTenant(t, "signer-put-back-from")
	copies := secretsOf(t, old)
	signer := parseTLS(t, copies["dev-kubelet-signer"])
	clock.SetTime(certs.RenewalTime(signer.Cert).Add(time.Hour))
	node, err := signer.Issue(certs.Profile{CommonName: "system:node:n1", Organizations: []string{"system:nodes"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, clock.Now(), certs.KubeletClientLifetime)
	if err != nil {
		t.Fatal(err)
	}
	cp, r := controlPlane(t, "signer-put-back-to"), longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	publishEndpoint(t, cp)
	for _, name := range []string{"dev-encryption-config", "dev-sa-keys", "dev-cakey-cluster", "dev-cakey-client", "dev-cakey-front-proxy", "dev-cakey-etcd", "dev-cakey-kubeconfig-requests", "dev-kubelet-signer"} {
		putBack(t, cp, copies[name])
	}
	letsIn := func(when string) {
		t.Helper()
		if bundle := readClientCAs(t, cp).bundle; !slices.ContainsFunc(bundle, func(root *x509.Certificate) bool { return certs.Verify(node.Cert, root, clock.Now()) == nil }) {
			t.Errorf("%s the API servers trust %v and refuse the node", when, subjects(bundle))
		}
	}
	for range 2 {
		attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
		letsIn("before the first Etcd")
		clock.SetTime(clock.Now().Add(10 * time.Minute))
	}
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	for range 2 {
		reconcileOnce(t, r, cp)
		letsIn("while the signer is renewed")
		clock.SetTime(clock.Now().Add(propagation + 2*time.Second))
	}
	if s := readClientCAs(t, cp); s.signer.Equal(signer.Cert) || s.next != nil {
		t.Errorf("dev-kubelet-signer signs with %s beside an Etcd, want a renewed one", s.signer.Subject.CommonName)
	}
	clock.SetTime(node.Cert.NotAfter.Add(-time.Second))
	reconcileOnce(t, r, cp)
	letsIn("until its certificate ends")
}

func fillSecretQuota(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.ResourceQuota {
	t.Helper()
	ctx := t.Context()
	full := corev1.ResourceList{"count/secrets": resource.MustParse(strconv.Itoa(len(namespaceSecrets(t, cp.Namespace))))}
	quota := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: "secrets", Namespace: cp.Namespace}, Spec: corev1.ResourceQuotaSpec{Hard: full}}
	if err := k8s.Create(ctx, quota); err != nil {
		t.Fatal(err)
	}
	quota.Status = corev1.ResourceQuotaStatus{Hard: full, Used: full}
	if err := k8s.Status().Update(ctx, quota); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, func() bool {
		probe := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: cp.Namespace}}
		err := k8s.Create(ctx, probe, client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "exceeded quota")
	})
	return quota
}

func leaveOneSlot(t *testing.T, cp *lodiav1alpha1.ControlPlane, quota *corev1.ResourceQuota) {
	t.Helper()
	ctx := t.Context()
	used := quota.Status.Used["count/secrets"]
	used.Sub(resource.MustParse("1"))
	quota.Status.Used = corev1.ResourceList{"count/secrets": used}
	if err := k8s.Status().Update(ctx, quota); err != nil {
		t.Fatal(err)
	}
	waitForASlot(t, cp)
}

func waitForASlot(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	waitFor(t, 30*time.Second, func() bool {
		probe := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: cp.Namespace}}
		return k8s.Create(t.Context(), probe, client.DryRunAll) == nil
	})
}
