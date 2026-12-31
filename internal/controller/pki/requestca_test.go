// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"crypto"
	"crypto/x509"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

func TestPKIAtRestComesBackOnlyForARenewalAndForTheDayOfAReplacedRequestCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "kcr-request-ca-day")
	comesBack := func(want time.Time) {
		t.Helper()
		before, status := resourceVersions(t, cp)
		result := reconcileOnce(t, r, cp)
		if after, statusAfter := resourceVersions(t, cp); !maps.Equal(before, after) || status != statusAfter {
			t.Errorf("a run at rest wrote: %v, then %v", before, after)
		}
		if back := clock.Now().Add(result.RequeueAfter); back.Before(want) || !back.Before(want.Add(time.Second)) {
			t.Errorf("the run at %s comes back at %s, want %s", clock.Now(), back, want)
		}
	}
	renewal := certs.RenewalTime(parseTLS(t, secretOf(t, cp, "dev-apiserver-serving")).Cert)
	comesBack(renewal)

	original := readRequestCAs(t, cp)
	if err := k8s.Delete(t.Context(), original.key); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	clock.SetTime(clock.Now().Add(propagation + 2*time.Second))
	day := startOf(readRequestCAs(t, cp).ca).Add(certs.KubeconfigRequestLifetime + time.Hour)
	comesBack(day)
	if c := certificatesReady(t, cp); c.Message != "every certificate verifies and is valid beyond its renewal time" {
		t.Errorf("beside a request CA that Lodia replaced by itself CertificatesReady says %q", c.Message)
	}
	clock.SetTime(day.Add(-time.Second))
	comesBack(day)
	if !containsCert(readRequestCAs(t, cp).bundle, original.ca) {
		t.Error("the replaced request CA left the bundle before its day was over")
	}
	clock.SetTime(day)
	reconcileOnce(t, r, cp)
	if containsCert(readRequestCAs(t, cp).bundle, original.ca) {
		t.Error("the replaced request CA is in the bundle after its day")
	}
	comesBack(renewal)
}

func TestARequestCAThatCannotBeWrittenStopsNoOtherWriteAndIsWrittenBeforeTheBundle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newReconciler(6 * time.Second)
	cp := controlPlane(t, "kcr-request-ca-order")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	first := secretsOf(t, cp)
	clientCA, signer := parseTLS(t, first["dev-cakey-client"]).Cert, parseTLS(t, first["dev-kubelet-signer"]).Cert
	original := parseTLS(t, first["dev-cakey-kubeconfig-requests"]).Cert
	for _, name := range []string{"dev-cakey-kubeconfig-requests", "dev-front-proxy-client"} {
		if err := k8s.Delete(ctx, first[name]); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Until(certs.RenewalTime(signer)) + 300*time.Millisecond)

	r.Client = failingApply{Client: controller, secret: "dev-cakey-kubeconfig-requests"}
	for range 2 {
		reconcileFails(t, r, cp)
	}
	backdate(t, cp, time.Second)
	for range 3 {
		reconcileFails(t, r, cp)
	}
	refused := secretsOf(t, cp)
	if refused["dev-cakey-kubeconfig-requests"] != nil || refused["dev-front-proxy-client"] == nil {
		t.Fatal("five runs that cannot write the request CA wrote it, or not the front-proxy client certificate")
	}
	for name, s := range first {
		if strings.Contains(name, "-cakey-") || etcdGeneration(name) > 0 ||
			slices.Contains([]string{"dev-ca-bundle", "dev-client-ca", "dev-front-proxy-ca", "dev-etcd-ca", "dev-sa-keys", "dev-encryption-config"}, name) {
			continue
		}
		if leafOf(t, refused[name]).Cert.Equal(leafOf(t, s).Cert) {
			t.Errorf("%s was not renewed while the request CA could not be written", name)
		}
	}
	expectGenerations(t, cp, 1, 2)
	renewed := parseTLS(t, refused["dev-kubelet-signer"]).Cert
	expectBundle(t, cp, clientCA, renewed, signer, original)
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonIssuing || c.Message != "not written yet: dev-cakey-kubeconfig-requests; apply Secret dev-cakey-kubeconfig-requests: the API server refused the apply" {
		t.Fatalf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}

	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	stored := parseTLS(t, secretsOf(t, cp)["dev-cakey-kubeconfig-requests"]).Cert
	if stored.Equal(original) {
		t.Fatal("no request CA was stored")
	}
	expectBundle(t, cp, clientCA, renewed, signer, original)

	r.Client = controller
	reconcileOnce(t, r, cp)
	expectBundle(t, cp, clientCA, renewed, signer, stored, original)
	before, _ := resourceVersions(t, cp)
	reconcileOnce(t, r, cp)
	if after, _ := resourceVersions(t, cp); !maps.Equal(before, after) {
		t.Error("a run after the request CA joined the bundle wrote a Secret")
	}
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func expectBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane, want ...*x509.Certificate) {
	t.Helper()
	got, err := certs.ParseCerts(secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustBundle(t, got...), mustBundle(t, want...)) {
		t.Errorf("the client CA bundle holds %v, want %v", subjects(got), subjects(want))
	}
}

func mustBundle(t *testing.T, list ...*x509.Certificate) []byte {
	t.Helper()
	out, err := certs.Bundle(list...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestASecretQuotaWithOneSlotLeftGivesItToALostRequestCA(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "kcr-request-ca-slot")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	for _, name := range []string{"dev-cakey-kubeconfig-requests", "dev-etcd-client-1"} {
		if err := k8s.Delete(ctx, secretOf(t, cp, name)); err != nil {
			t.Fatal(err)
		}
	}
	leaveOneSlot(t, cp, fillSecretQuota(t, cp))
	reconcileFails(t, r, cp)
	secrets := secretsOf(t, cp)
	if secrets["dev-cakey-kubeconfig-requests"] == nil || secrets["dev-etcd-ca-2"] != nil {
		t.Error("the last slot went to etcd generation 2 rather than the lost request CA")
	}
}

func mustPEM(t *testing.T, c *x509.Certificate) []byte {
	t.Helper()
	out, err := certs.CertPEM(c)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func mustKeyPEM(t *testing.T, key crypto.PrivateKey) []byte {
	t.Helper()
	out, err := certs.KeyPEM(key)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
