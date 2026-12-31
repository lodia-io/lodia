// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"bytes"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	trustConfigMap   = "extension-apiserver-authentication"
	clientCAFile     = "client-ca-file"
	frontProxyCAFile = "requestheader-client-ca-file"
)

func bundleOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) (*corev1.Secret, time.Time, []*x509.Certificate) {
	t.Helper()
	s := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-client-ca")
	stamp, err := time.Parse(time.RFC3339, s.Annotations[lodiav1alpha1.RestartTimeAnnotation])
	if err != nil {
		t.Fatal(err)
	}
	held, err := certs.ParseCerts(s.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	return s, stamp, held
}

func reportRolledFor(t *testing.T, cp *lodiav1alpha1.ControlPlane, reduction time.Time) {
	t.Helper()
	applyStatus(t, cp, "test/components", map[string]any{"components": map[string]any{"apiServer": map[string]any{
		"desiredReplicas": int64(1), "readyReplicas": int64(1), "restartTime": reduction.UTC().Format(time.RFC3339),
	}}})
}

func expectReported(t *testing.T, cp *lodiav1alpha1.ControlPlane, when string, want time.Time) {
	t.Helper()
	refresh(t, cp)
	got := time.Time{}
	if a := cp.Status.Addons; a != nil && a.TrustTime != nil {
		got = a.TrustTime.Time
	}
	if !got.Equal(want) {
		t.Errorf("%s status.addons.trustTime is %s, want %s", when, got, want)
	}
}

func trustOf(t *testing.T, admin *tenantClient) (*corev1.ConfigMap, []*x509.Certificate) {
	t.Helper()
	cm := &corev1.ConfigMap{}
	testenv.Eventually(t, func() error {
		if err := admin.Get(t.Context(), client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: trustConfigMap}, cm); err != nil {
			return err
		}
		if cm.Data[clientCAFile] == "" {
			return errors.New("the tenant's API server has not written client-ca-file yet")
		}
		return nil
	})
	held, err := certs.ParseCerts([]byte(cm.Data[clientCAFile]))
	if err != nil {
		t.Fatal(err)
	}
	return cm, held
}

func addToTheTrust(t *testing.T, admin *tenantClient, c *x509.Certificate) {
	t.Helper()
	testenv.Eventually(t, func() error {
		cm, held := trustOf(t, admin)
		file, err := certs.Bundle(append(held, c)...)
		if err != nil {
			t.Fatal(err)
		}
		cm.Data[clientCAFile] = string(file)
		return admin.Update(t.Context(), cm)
	})
}

func expectTheTrust(t *testing.T, admin *tenantClient, when string, want ...*x509.Certificate) *corev1.ConfigMap {
	t.Helper()
	cm, held := trustOf(t, admin)
	if len(held) != len(want) || slices.ContainsFunc(want, func(c *x509.Certificate) bool { return !slices.ContainsFunc(held, c.Equal) }) {
		t.Errorf("%s the tenant's client-ca-file holds %v, want %v", when, names(held), names(want))
	}
	return cm
}

func names(list []*x509.Certificate) []string {
	out := make([]string, 0, len(list))
	for _, c := range list {
		out = append(out, c.Subject.CommonName)
	}
	return out
}

func stranger(t *testing.T, name string) *x509.Certificate {
	t.Helper()
	ca, err := certs.NewCA(name, time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return ca.Cert
}

func distrustingTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *tenantClient, *tenant.Reconciler, *clocktesting.FakePassiveClock) {
	t.Helper()
	cp, admin, r := boundTenant(t, namespace)
	now := clocktesting.NewFakePassiveClock(time.Now())
	r.Clock, r.SignerPropagation = now, 5*time.Minute
	return cp, admin, r, now
}

func TestTheTenantsOwnCopiesEndHoldingTheBundlesAlone(t *testing.T) {
	cp, admin, r, now := distrustingTenant(t, "tenant-trust-end")
	pass := func() {
		t.Helper()
		if err := passWith(t, r, cp); err != nil {
			t.Fatal(err)
		}
	}
	_, stamp, bundle := bundleOf(t, cp)
	addToTheTrust(t, admin, stranger(t, "client-ca@0"))
	before, _ := trustOf(t, admin)
	untouched := func(when string) {
		t.Helper()
		if cm, _ := trustOf(t, admin); cm.ResourceVersion != before.ResourceVersion {
			t.Errorf("%s client-ca-file was written", when)
		}
		expectReported(t, cp, when, time.Time{})
	}
	now.SetTime(stamp.Add(10 * time.Minute))
	pass()
	untouched("while an API server may run an older bundle")
	reportRolledFor(t, cp, stamp)
	now.SetTime(stamp.Add(time.Minute))
	pass()
	untouched("within five minutes of the stamp")

	at := stamp.Add(10 * time.Minute)
	now.SetTime(at)
	pass()
	after := expectTheTrust(t, admin, "once the API servers run the bundle", bundle...)
	expectReported(t, cp, "once the file holds the bundle", stamp)
	if after.UID != before.UID {
		t.Errorf("the ConfigMap was made again: UID %s, then %s", before.UID, after.UID)
	}
	if got, want := after.Data[frontProxyCAFile], string(get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-front-proxy-ca").Data[lodiav1alpha1.CACertKey]); got != want {
		t.Errorf("%s holds %q, want the bundle of the front proxy's CA, %q", frontProxyCAFile, got, want)
	}
	others := func(cm *corev1.ConfigMap) map[string]string {
		out := maps.Clone(cm.Data)
		delete(out, clientCAFile)
		delete(out, frontProxyCAFile)
		return out
	}
	if !maps.Equal(others(after), others(before)) || len(others(before)) == 0 {
		t.Errorf("the look changed the ConfigMap's other keys from %v to %v", others(before), others(after))
	}
	pass()
	if cm, _ := trustOf(t, admin); cm.ResourceVersion != after.ResourceVersion {
		t.Error("a pass wrote the client-ca-file that holds the bundle")
	}

	addToTheTrust(t, admin, stranger(t, "client-ca@somebody"))
	pass()
	expectTheTrust(t, admin, "after the pass that follows an edit", bundle...)

	reduced := at.Add(time.Minute)
	s, _, _ := bundleOf(t, cp)
	s.Annotations[lodiav1alpha1.RestartTimeAnnotation] = reduced.UTC().Format(time.RFC3339)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	old := stranger(t, "client-ca@1")
	addToTheTrust(t, admin, old)
	now.SetTime(reduced.Add(10 * time.Minute))
	pass()
	expectTheTrust(t, admin, "with the report behind the stamp", append(slices.Clone(bundle), old)...)
	expectReported(t, cp, "with the report behind the stamp", stamp)
	reportRolledFor(t, cp, reduced)
	pass()
	expectTheTrust(t, admin, "once the report has reached the second stamp", bundle...)
	expectReported(t, cp, "once the report has reached the second stamp", reduced)
}

func TestARefusedLookIsMadeAgainUntilItPassesAndTheAddonsGoOn(t *testing.T) {
	cp, admin, r, now := distrustingTenant(t, "tenant-trust-refused")
	_, stamp, bundle := bundleOf(t, cp)
	old := stranger(t, "client-ca@0")
	addToTheTrust(t, admin, old)
	reportRolledFor(t, cp, stamp)
	now.SetTime(stamp.Add(10 * time.Minute))
	refuseConfigMap(t, admin, trustConfigMap)
	for range 2 {
		deleteObject(t, admin, "ConfigMap kube-system/coredns")
		if err := passWith(t, r, cp); err == nil {
			t.Error("a pass whose write of client-ca-file is refused succeeded")
		}
		expectTheTrust(t, admin, "after a refused write", append(slices.Clone(bundle), old)...)
		expectReported(t, cp, "after a refused write", time.Time{})
		expectAccessRefused(t, cp, metav1.ConditionTrue, allBound+"; "+refusedConfigMap(trustConfigMap), cp.Generation)
		if !exists(t, admin, "ConfigMap kube-system/coredns") {
			t.Error("a pass whose write of client-ca-file is refused applied no addons")
		}
	}

	admitConfigMap(t, admin, trustConfigMap)
	testenv.Eventually(t, func() error { return passWith(t, r, cp) })
	expectTheTrust(t, admin, "once the refusal is over", bundle...)
	expectReported(t, cp, "once the refusal is over", stamp)
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
}

func TestABundleThatIsGoneStopsTheLookAndNothingElse(t *testing.T) {
	cp, admin, r, now := distrustingTenant(t, "tenant-trust-no-bundle")
	s, stamp, bundle := bundleOf(t, cp)
	old := stranger(t, "client-ca@0")
	addToTheTrust(t, admin, old)
	reportRolledFor(t, cp, stamp)
	now.SetTime(stamp.Add(10 * time.Minute))
	if err := k8s.Delete(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	deleteObject(t, admin, "ConfigMap kube-system/coredns")
	if err := passWith(t, r, cp); err != nil {
		t.Fatalf("a pass without the bundle of the client CAs: %v", err)
	}
	expectTheTrust(t, admin, "without the bundle", append(slices.Clone(bundle), old)...)
	expectReported(t, cp, "without the bundle", time.Time{})
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	if !exists(t, admin, "ConfigMap kube-system/coredns") {
		t.Error("a pass without the bundle applied no addons")
	}
}

func TestAPassThatWaitsForTheFiveMinutesComesBackWhenTheyAreOver(t *testing.T) {
	cp, _, r, now := distrustingTenant(t, "tenant-trust-due")
	r.ApplyPeriod = 2 * time.Minute
	_, stamp, _ := bundleOf(t, cp)
	after := func() time.Duration {
		t.Helper()
		result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil {
			t.Fatal(err)
		}
		return result.RequeueAfter
	}
	expect := func(when string, want time.Duration) {
		t.Helper()
		if got := after(); got != want {
			t.Errorf("%s the pass comes back after %s, want %s", when, got, want)
		}
	}
	now.SetTime(stamp.Add(4*time.Minute + 30*time.Second))
	expect("30 s before the five minutes are over", 30*time.Second)
	now.SetTime(stamp.Add(time.Minute))
	expect("while the next pass over the addons comes sooner", 2*time.Minute)
	applyStatus(t, cp, "test/target", map[string]any{})
	expect("while the addons wait for a target", 4*time.Minute)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget)
}

func TestTheStampAndTheAccessAreWrittenBeforeTheFirstRequestForTheAddons(t *testing.T) {
	cp, _, r := answeredTenant(t, "tenant-trust-first")
	_, stamp, _ := bundleOf(t, cp)
	reportRolledFor(t, cp, stamp)
	answering := &answeringTenant{failing: map[string]int{}}
	var once sync.Once
	found := errors.New("the pass asked for no addon")
	r.Dial = tenantServing(t, cp, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !ofBinding(req) && !ofTrust(req) {
			once.Do(func() { found = expectWritten(t, cp, stamp) })
		}
		body, _ := io.ReadAll(req.Body)
		req.Body = io.NopCloser(bytes.NewReader(body))
		answering.ServeHTTP(w, req)
	})).dial
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	if found != nil {
		t.Error(found)
	}
}

func expectWritten(t *testing.T, cp *lodiav1alpha1.ControlPlane, stamp time.Time) error {
	stored := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), stored); err != nil {
		return err
	}
	a := stored.Status.Addons
	if a == nil || a.TrustTime == nil || !a.TrustTime.Time.Equal(stamp) || a.Version != "" {
		return fmt.Errorf("at the first request for the addons status.addons is %+v, want the stamp %s alone", a, stamp)
	}
	if !slices.ContainsFunc(stored.Status.Conditions, func(c metav1.Condition) bool {
		return c.Type == lodiav1alpha1.ConditionAccessReady && c.Status == metav1.ConditionTrue
	}) {
		return fmt.Errorf("at the first request for the addons the conditions are %+v, want AccessReady True", stored.Status.Conditions)
	}
	return nil
}

func ofTrust(r *http.Request) bool {
	return strings.HasSuffix(r.URL.Path, "/"+trustConfigMap)
}
