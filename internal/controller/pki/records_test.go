// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func putBackServerSide(t *testing.T, s *corev1.Secret, extra map[string][]byte) {
	t.Helper()
	data := maps.Clone(s.Data)
	maps.Copy(data, extra)
	secret := corev1ac.Secret(s.Name, s.Namespace).WithType(s.Type).WithLabels(s.Labels).WithData(data)
	if err := k8s.Apply(t.Context(), secret, client.FieldOwner("kubectl"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func expiredSigner(t *testing.T, cp *lodiav1alpha1.ControlPlane) []byte {
	t.Helper()
	c, err := parseTLS(t, secretOf(t, cp, "dev-cakey-client")).Issue(certs.Profile{CommonName: "kubelet-signer@1", CA: true}, time.Now().Add(-2*time.Hour), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return mustPEM(t, c.Cert)
}

func expectKeys(t *testing.T, s *corev1.Secret, want ...string) {
	t.Helper()
	if got := slices.Sorted(maps.Keys(s.Data)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
		t.Errorf("%s holds %v, want %v", s.Name, got, want)
	}
}

func TestAKeyPKINoLongerWritesIsRemovedFromASecretWithARecord(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "records-removed")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	stale := expiredSigner(t, cp)
	before := map[string]*corev1.Secret{}
	for _, name := range []string{"dev-kubelet-signer", "dev-cakey-kubeconfig-requests"} {
		before[name] = secretOf(t, cp, name)
		putBackServerSide(t, before[name], map[string][]byte{"replaced.crt": stale})
		expectKeys(t, secretOf(t, cp, name), lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey, "replaced.crt")
	}
	reconcileOnce(t, r, cp)
	for name, was := range before {
		s := secretOf(t, cp, name)
		expectKeys(t, s, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey)
		if !maps.EqualFunc(s.Data, was.Data, bytes.Equal) {
			t.Errorf("%s changed beyond the key that a run no longer writes", name)
		}
	}
	versions, _ := resourceVersions(t, cp)
	reconcileOnce(t, r, cp)
	if again, _ := resourceVersions(t, cp); !maps.Equal(versions, again) {
		t.Error("a run after the removal wrote a Secret")
	}
}

func TestARemovalLeavesEveryKeyPKIWrites(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "records-kept")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	clientCA := parseTLS(t, secretOf(t, cp, "dev-cakey-client"))
	replaced, err := clientCA.Issue(certs.Profile{CommonName: "kubelet-signer@1", CA: true}, time.Now().Add(-10*time.Minute), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	bundle := secretOf(t, cp, "dev-client-ca")
	held, err := certs.ParseCerts(bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	bundle.Data = map[string][]byte{lodiav1alpha1.CACertKey: mustBundle(t, append(held, replaced.Cert)...)}
	if err := k8s.Update(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	signer := secretOf(t, cp, "dev-kubelet-signer")
	expectKeys(t, signer, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey, "replaced.crt")
	putBackServerSide(t, signer, map[string][]byte{"stale.crt": expiredSigner(t, cp)})
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	if _, err := attempt(t, r, cp); err != nil {
		t.Errorf("a run that has nothing to apply to dev-kubelet-signer after the removal failed: %v", err)
	}
	after := secretOf(t, cp, "dev-kubelet-signer")
	expectKeys(t, after, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey, "replaced.crt")
	if !maps.EqualFunc(after.Data, signer.Data, bytes.Equal) {
		t.Error("the removal changed a key that a run writes")
	}
}

type changedBeforePatch struct {
	client.Client
	secret string
}

func (c changedBeforePatch) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if obj.GetName() == c.secret {
		s := &corev1.Secret{}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(obj), s); err != nil {
			return err
		}
		s.Data["stale.crt"] = []byte("written after the run read it")
		if err := k8s.Update(ctx, s); err != nil {
			return err
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestARemovalIsMadeOnlyOnTheSecretThePassReadAndOneOvertakenChangesNoCondition(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "records-raced")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	putBackServerSide(t, secretOf(t, cp, "dev-kubelet-signer"), map[string][]byte{"stale.crt": expiredSigner(t, cp)})
	r.Client = changedBeforePatch{Client: controller, secret: "dev-kubelet-signer"}
	reconcileOvertaken(t, r, cp)
	if got := secretOf(t, cp, "dev-kubelet-signer").Data["stale.crt"]; string(got) != "written after the run read it" {
		t.Errorf("a key written after the run read the Secret was removed: %q", got)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	r.Client = controller
	reconcileOnce(t, r, cp)
	expectKeys(t, secretOf(t, cp, "dev-kubelet-signer"), lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey)
}

func TestAnotherManagersKeyStaysOnASecretWithoutARecord(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "records-none")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	for _, name := range []string{"dev-cakey-cluster", "dev-apiserver-serving"} {
		putBackServerSide(t, secretOf(t, cp, name), map[string][]byte{"example.crt": []byte("a person's")})
	}
	reconcileOnce(t, r, cp)
	for _, name := range []string{"dev-cakey-cluster", "dev-apiserver-serving"} {
		if got := secretOf(t, cp, name).Data["example.crt"]; string(got) != "a person's" {
			t.Errorf("%s lost another manager's key: %q", name, got)
		}
	}
}
