// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

func TestAKeyThatPKIDoesNotWriteIsRemovedFromItsSecrets(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "records-removed")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	stale := expiredSigner(t, cp)
	before := map[string]*corev1.Secret{}
	for _, name := range []string{"dev-kubelet-signer", "dev-cakey-kubeconfig-requests", "dev-cakey-cluster", "dev-apiserver-serving"} {
		before[name] = secretOf(t, cp, name)
		putBackServerSide(t, before[name], map[string][]byte{"replaced.crt": stale})
		expectKeys(t, secretOf(t, cp, name), lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey, "replaced.crt")
	}
	reconcileOnce(t, r, cp)
	for name, was := range before {
		s := secretOf(t, cp, name)
		expectKeys(t, s, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey)
		if !maps.EqualFunc(s.Data, was.Data, bytes.Equal) {
			t.Errorf("%s changed beyond the key that a run does not write", name)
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
	reconcileOnce(t, r, cp)
	after := secretOf(t, cp, "dev-kubelet-signer")
	expectKeys(t, after, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey, "replaced.crt")
	if !maps.EqualFunc(after.Data, signer.Data, bytes.Equal) {
		t.Error("the removal changed a key that a run writes")
	}
}

func TestAWriteThatAnothersCameBeforeChangesNothingOfItAndEndsTheRun(t *testing.T) {
	const serving, requests = "dev-apiserver-serving", "dev-cakey-kubeconfig-requests"
	garble := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string) {
		t.Helper()
		updateSecret(t, cp, name, func(s *corev1.Secret) { s.Data[lodiav1alpha1.TLSCertKey] = []byte("garbage") })
	}
	for i, c := range []struct {
		name, secret string
		before       func(*testing.T, *lodiav1alpha1.ControlPlane)
		between      func(*testing.T, *lodiav1alpha1.ControlPlane, *corev1.Secret)
		refused      string
		unwritten    string
	}{
		{"a changed one", serving, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			garble(t, cp, serving)
			deleteSecrets(t, cp, "dev-scheduler-kubeconfig")
		}, func(t *testing.T, cp *lodiav1alpha1.ControlPlane, whole *corev1.Secret) {
			updateSecret(t, cp, serving, func(s *corev1.Secret) { s.Data = whole.Data })
		}, "", "dev-scheduler-kubeconfig"},
		{"one created since", serving, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			deleteSecrets(t, cp, serving, "dev-scheduler-kubeconfig")
		}, func(t *testing.T, _ *lodiav1alpha1.ControlPlane, whole *corev1.Secret) {
			whole.ResourceVersion, whole.UID = "", ""
			if err := k8s.Create(t.Context(), whole); err != nil {
				t.Fatal(err)
			}
		}, "", "dev-scheduler-kubeconfig"},
		{"one deleted since", serving, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			garble(t, cp, serving)
			deleteSecrets(t, cp, "dev-scheduler-kubeconfig")
		}, func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *corev1.Secret) {
			deleteSecrets(t, cp, serving)
		}, "", "dev-scheduler-kubeconfig"},
		{"a changed one after a late write that failed", requests, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			updateSecret(t, cp, requests, func(s *corev1.Secret) { s.Data["stale.crt"] = []byte("stale") })
			deleteSecrets(t, cp, "dev-kubelet-signer", "dev-etcd-client-1")
		}, func(t *testing.T, cp *lodiav1alpha1.ControlPlane, whole *corev1.Secret) {
			updateSecret(t, cp, requests, func(s *corev1.Secret) { s.Data = whole.Data })
		}, "dev-kubelet-signer-next", "dev-etcd-ca-2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("records-overtaken-%d", i))
			publishEndpoint(t, cp)
			reconcile(t, r, cp)
			whole, ready := secretOf(t, cp, c.secret), condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
			c.before(t, cp)
			var others *corev1.Secret
			r.Client = beforeApply{failingApply{Client: controller, secret: c.refused}, func(s *corev1.Secret) error {
				if s.Name == c.secret {
					c.between(t, cp, whole)
					others = secretsOf(t, cp)[c.secret]
				}
				return nil
			}}
			reconcileOvertaken(t, r, cp)
			secrets := secretsOf(t, cp)
			if !equality.Semantic.DeepEqual(secrets[c.secret], others) {
				t.Errorf("a run that had read %s before another's write left %v, want %v", c.secret, secrets[c.secret], others)
			}
			if secrets[c.unwritten] != nil {
				t.Errorf("the run wrote %s after another's write had overtaken it", c.unwritten)
			}
			if now := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); *now != *ready {
				t.Errorf("CertificatesReady is %+v after a run that was overtaken, want %+v", now, ready)
			}
			r.Client = controller
			reconcileOnce(t, r, cp)
			secrets = secretsOf(t, cp)
			parseTLS(t, secrets[c.secret])
			if secrets[c.unwritten] == nil {
				t.Errorf("the next run did not write %s", c.unwritten)
			}
		})
	}
}

func TestADenialWithTheCodeOfAnothersWriteIsAFailureThatCertificatesReadyShows(t *testing.T) {
	const serving = "dev-apiserver-serving"
	garble := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
		updateSecret(t, cp, serving, func(s *corev1.Secret) { s.Data[lodiav1alpha1.TLSCertKey] = []byte("garbage") })
	}
	for i, c := range []struct {
		name   string
		before func(*testing.T, *lodiav1alpha1.ControlPlane)
		reason metav1.StatusReason
		code   int32
	}{
		{"a create that exists", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { deleteSecrets(t, cp, serving) }, metav1.StatusReasonAlreadyExists, http.StatusConflict},
		{"a patch that conflicts", garble, metav1.StatusReasonConflict, http.StatusConflict},
		{"a patch of nothing", garble, metav1.StatusReasonNotFound, http.StatusNotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("records-denied-%d", i))
			publishEndpoint(t, cp)
			reconcile(t, r, cp)
			c.before(t, cp)
			const denial = `admission webhook "probe.lodia.io" denied the request: no`
			r.Client = beforeApply{controller, func(s *corev1.Secret) error {
				if s.Name == serving {
					return &apierrors.StatusError{ErrStatus: metav1.Status{Status: metav1.StatusFailure, Reason: c.reason, Code: c.code, Message: denial}}
				}
				return nil
			}}
			reconcileFails(t, r, cp)
			got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
			if got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonIssuing || !strings.Contains(got.Message, denial) {
				t.Errorf("CertificatesReady is %s %s: %s, want the denial", got.Status, got.Reason, got.Message)
			}
		})
	}
}

func TestAWriteLeavesTheLabelsAnnotationsOwnersAndFinalizersOfOthers(t *testing.T) {
	const serving = "dev-apiserver-serving"
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "records-others")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	owner := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "beside", UID: "8f0c6f2e-0d6e-4f4e-9e44-0d6a7c1b5a24"}
	updateSecret(t, cp, serving, func(s *corev1.Secret) {
		s.Labels["example.com/team"] = "a"
		s.Annotations = map[string]string{"example.com/note": "b"}
		s.OwnerReferences = []metav1.OwnerReference{owner}
		s.Finalizers = []string{"example.com/held"}
		s.Data[lodiav1alpha1.TLSCertKey] = []byte("garbage")
	})
	reconcileOnce(t, r, cp)
	s := secretOf(t, cp, serving)
	parseTLS(t, s)
	if s.Labels["example.com/team"] != "a" || s.Annotations["example.com/note"] != "b" || !slices.Equal(s.Finalizers, []string{"example.com/held"}) {
		t.Errorf("a write left the labels %v, the annotations %v and the finalizers %v, want another's in each", s.Labels, s.Annotations, s.Finalizers)
	}
	if !metav1.IsControlledBy(s, cp) || len(s.OwnerReferences) != 2 || !slices.Contains(s.OwnerReferences, owner) {
		t.Errorf("a write left the owners %v, want %v and the ControlPlane", s.OwnerReferences, owner)
	}
}
