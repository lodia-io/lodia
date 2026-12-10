// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/operator"
)

func TestALeafEndingWithItsCAIsIssuedOnceAndAnExpiredCAWritesNothing(t *testing.T) {
	t.Parallel()
	r := newReconciler(6 * time.Second)
	r.CALifetime, r.TrustAnchorLifetime = 9*time.Second, 9*time.Second
	cp := controlPlane(t, "pki-ca-expiry")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	first := secretsOf(t, cp)
	ca := parseTLS(t, first["dev-cakey-cluster"]).Cert
	serving := parseTLS(t, first["dev-apiserver-serving"]).Cert
	if !serving.NotAfter.Before(ca.NotAfter) {
		t.Fatal("the first serving certificate already ends with its CA")
	}

	time.Sleep(time.Until(certs.RenewalTime(serving)) + 300*time.Millisecond)
	reconcile(t, r, cp)
	backdate(t, cp, time.Second)
	reconcile(t, r, cp)
	clamped := secretsOf(t, cp)
	for name, s := range clamped {
		if s.Data[lodiav1alpha1.TLSCertKey] == nil || strings.Contains(name, "-cakey-") || s.Labels[lodiav1alpha1.EtcdCertificatesLabel] == "1" {
			continue
		}
		c := parseTLS(t, s).Cert
		issuer := parseTLS(t, first["dev-cakey-"+caOf(name)]).Cert
		if !c.NotAfter.Equal(issuer.NotAfter) {
			t.Errorf("%s ends at %s, want its CA's %s", name, c.NotAfter, issuer.NotAfter)
		}
	}
	expectGenerations(t, cp, 1, 2)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)

	before, _ := resourceVersions(t, cp)
	time.Sleep(time.Until(certs.RenewalTime(parseTLS(t, clamped["dev-apiserver-serving"]).Cert)) + 300*time.Millisecond)
	start := time.Now()
	result := reconcile(t, r, cp)
	after, _ := resourceVersions(t, cp)
	for name, version := range after {
		if name != "dev-client-ca" && name != "dev-cakey-kubeconfig-requests" && name != "dev-kubelet-signer" && before[name] != version {
			t.Errorf("%s, which ends with its CA, was issued again", name)
		}
	}
	signer := parseTLS(t, clamped["dev-kubelet-signer"]).Cert
	if !parseTLS(t, secretsOf(t, cp)["dev-kubelet-signer"]).Cert.Equal(signer) {
		t.Error("dev-kubelet-signer, which ends with its CA, was issued again")
	}
	clientCA := parseTLS(t, first["dev-cakey-client"]).Cert
	requests := parseTLS(t, secretsOf(t, cp)["dev-cakey-kubeconfig-requests"]).Cert
	expectBundle(t, cp, clientCA, signer, parseTLS(t, first["dev-cakey-kubeconfig-requests"]).Cert, parseTLS(t, clamped["dev-cakey-kubeconfig-requests"]).Cert, requests)
	due := ca.NotAfter
	if renewal := certs.RenewalTime(requests); renewal.Before(due) {
		due = renewal
	}
	if result.RequeueAfter < time.Until(due) || result.RequeueAfter > due.Sub(start)+time.Second {
		t.Errorf("requeue after %s, want the CA's expiry or the request CA's renewal in %s", result.RequeueAfter, time.Until(due))
	}
	expectGenerations(t, cp, 1, 2)

	time.Sleep(time.Until(ca.NotAfter) + 300*time.Millisecond)
	before, _ = resourceVersions(t, cp)
	result = reconcile(t, r, cp)
	c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonCAExpired || !strings.Contains(c.Message, "cluster, client, front-proxy, etcd") {
		t.Fatalf("CertificatesReady is %s %s: %s", c.Status, c.Reason, c.Message)
	}
	after, cpBefore := resourceVersions(t, cp)
	if !maps.Equal(before, after) {
		t.Error("a Secret was written under an expired CA")
	}
	if result.RequeueAfter != 10*time.Minute {
		t.Errorf("requeue after %s: something is scheduled under an expired CA", result.RequeueAfter)
	}
	reconcile(t, r, cp)
	again, cpAfter := resourceVersions(t, cp)
	if !maps.Equal(after, again) || cpBefore != cpAfter {
		t.Error("a pass after the CA expired wrote something")
	}
	expectGenerations(t, cp, 1, 2)
}

func caOf(secret string) string {
	switch {
	case strings.Contains(secret, "-etcd-"):
		return "etcd"
	case strings.Contains(secret, "front-proxy"):
		return "front-proxy"
	case strings.Contains(secret, "kubeconfig"), strings.HasSuffix(secret, "-kubelet-signer"):
		return "client"
	default:
		return "cluster"
	}
}

func TestEtcdGenerationsAreKeptByCompleteness(t *testing.T) {
	t.Parallel()
	r := newReconciler(6 * time.Second)
	cp := controlPlane(t, "pki-etcd-partial")
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1)
	server := parseTLS(t, secretsOf(t, cp)["dev-etcd-server-1"])
	time.Sleep(time.Until(certs.RenewalTime(server.Cert)) + 300*time.Millisecond)

	r.Client = failingApply{Client: controller, secret: "dev-etcd-peer-2"}
	reconcileFails(t, r, cp)
	partial := secretsOf(t, cp)
	if partial["dev-etcd-server-2"] == nil || partial["dev-etcd-peer-2"] != nil {
		t.Fatal("generation 2 was not left incomplete")
	}

	r.Client = controller
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1, 3)
}

func TestAnUnlabelledCAKeyIsKeptNotReplaced(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-restored-ca")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	before := secretsOf(t, cp)
	key := before["dev-cakey-cluster"]
	for _, name := range []string{"dev-cakey-cluster", "dev-ca-bundle"} {
		if err := k8s.Delete(ctx, before[name]); err != nil {
			t.Fatal(err)
		}
	}
	if err := k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Type: key.Type, Data: key.Data}); err != nil {
		t.Fatal(err)
	}

	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	after := secretsOf(t, cp)
	kept := after["dev-cakey-cluster"]
	if kept == nil {
		t.Fatal("the restored key Secret did not get its labels")
	}
	if !maps.EqualFunc(kept.Data, key.Data, bytes.Equal) {
		t.Fatal("the restored CA was replaced")
	}
	if !metav1.IsControlledBy(kept, cp) {
		t.Errorf("the restored key Secret is owned by %+v", kept.OwnerReferences)
	}
	want, err := certs.Bundle(parseTLS(t, key).Cert)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after["dev-ca-bundle"].Data[lodiav1alpha1.CACertKey], want) {
		t.Error("the cluster CA bundle does not hold the restored CA")
	}
	if after["dev-apiserver-serving"].ResourceVersion != before["dev-apiserver-serving"].ResourceVersion {
		t.Error("the serving certificate was re-issued under the restored CA")
	}

	if err := k8s.Delete(ctx, after["dev-cakey-front-proxy"]); err != nil {
		t.Fatal(err)
	}
	bundle := after["dev-front-proxy-ca"]
	bundle.Labels = nil
	if err := k8s.Update(ctx, bundle); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if c.Reason != lodiav1alpha1.ReasonCAMissing || !strings.Contains(c.Message, "front-proxy") {
		t.Fatalf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}
	if secretsOf(t, cp)["dev-cakey-front-proxy"] != nil {
		t.Fatal("a new front-proxy CA was created beside its unlabelled bundle")
	}
}

func TestCAValidityIsAnnouncedOutsideReady(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	r.CALifetime, r.TrustAnchorLifetime = time.Hour, 2*time.Hour
	r.CAExpiryNotice = time.Hour - 3*time.Second
	cp := controlPlane(t, "pki-ca-notice")
	publishEndpoint(t, cp)
	start := time.Now()
	result := reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionTrue, lodiav1alpha1.ReasonValid)
	secrets := secretsOf(t, cp)
	crossing := parseTLS(t, secrets["dev-cakey-client"]).Cert.NotAfter.Add(-r.CAExpiryNotice)
	if result.RequeueAfter < time.Until(crossing) || result.RequeueAfter > crossing.Sub(start)+time.Second {
		t.Errorf("requeue after %s, want when the client CA enters its notice in %s", result.RequeueAfter, time.Until(crossing))
	}

	time.Sleep(time.Until(crossing) + 300*time.Millisecond)
	reconcile(t, r, cp)
	c := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable)
	if c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonCAExpiring {
		t.Fatalf("CAValidityAcceptable is %s %s", c.Status, c.Reason)
	}
	for _, name := range []string{"client", "front-proxy", "etcd"} {
		at := parseTLS(t, secrets["dev-cakey-"+name]).Cert.NotAfter.UTC().Format(time.RFC3339)
		if !strings.Contains(c.Message, name+" CA at "+at) {
			t.Errorf("the message %q does not name the %s CA and its expiry %s", c.Message, name, at)
		}
	}
	if strings.Contains(c.Message, "cluster CA") {
		t.Errorf("the message %q names the cluster CA, valid beyond the notice", c.Message)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	_, before := resourceVersions(t, cp)
	reconcile(t, r, cp)
	if _, after := resourceVersions(t, cp); after != before {
		t.Error("an unchanged expiring CA rewrote the status")
	}
}

func containsCert(list []*x509.Certificate, c *x509.Certificate) bool {
	for _, l := range list {
		if l.Equal(c) {
			return true
		}
	}
	return false
}

func TestAnImmutableSecretIsWrittenOnce(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-etcd-foreign")
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)
	server := secrets["dev-etcd-server-1"]
	sec1, err := x509.MarshalECPrivateKey(parseTLS(t, server).Key)
	if err != nil {
		t.Fatal(err)
	}
	encoded := map[string][]byte{lodiav1alpha1.TLSCertKey: server.Data[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1})}
	replaceSecret(t, server, encoded)
	before, cpBefore := resourceVersions(t, cp)
	reconcile(t, r, cp)
	after, cpAfter := resourceVersions(t, cp)
	for name, version := range after {
		if name != "dev-etcd-server-1" && before[name] != version {
			t.Errorf("%s was rewritten beside a member written in another encoding", name)
		}
	}
	if cpBefore != cpAfter {
		t.Error("the ControlPlane's status changed")
	}
	if got := secretsOf(t, cp)["dev-etcd-server-1"].Data; !maps.EqualFunc(got, encoded, bytes.Equal) {
		t.Error("the member written in another encoding was rewritten")
	}
	before, cpBefore = resourceVersions(t, cp)
	reconcile(t, r, cp)
	if after, cpAfter := resourceVersions(t, cp); !maps.Equal(before, after) || cpBefore != cpAfter {
		t.Error("a second pass wrote something")
	}
	expectGenerations(t, cp, 1)

	replaceSecret(t, secrets["dev-etcd-client-1"], secrets["dev-etcd-peer-1"].Data)
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1, 2)
}

func TestARenewalNotWrittenIsIssuing(t *testing.T) {
	t.Parallel()
	r := newReconciler(6 * time.Second)
	cp := controlPlane(t, "pki-renewal-unwritten")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	serving := parseTLS(t, secretsOf(t, cp)["dev-apiserver-serving"])
	time.Sleep(time.Until(certs.RenewalTime(serving.Cert)) + 300*time.Millisecond)

	r.Client = failingApply{Client: controller, secret: "dev-apiserver-serving"}
	reconcileFails(t, r, cp)
	c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonIssuing || !strings.Contains(c.Message, "dev-apiserver-serving") {
		t.Fatalf("CertificatesReady is %s %s: %s", c.Status, c.Reason, c.Message)
	}
	if !serving.Cert.Equal(parseTLS(t, secretsOf(t, cp)["dev-apiserver-serving"]).Cert) {
		t.Fatal("the serving certificate changed although its apply failed")
	}

	r.Client = controller
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestAnAdoptionNotWrittenLeavesCertificatesReady(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-adoption-unwritten")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	s := secretsOf(t, cp)["dev-front-proxy-client"]
	s.Labels = nil
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	r.Client = failingApply{Client: controller, secret: "dev-front-proxy-client"}
	reconcileFails(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestACANotWrittenIsNotCounted(t *testing.T) {
	r := newReconciler(time.Hour)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client"}
	cp := controlPlane(t, "pki-ca-unwritten")
	reconcileFails(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionUnknown, lodiav1alpha1.ReasonReconciling)
	c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if c.Reason != lodiav1alpha1.ReasonIssuing || !strings.Contains(c.Message, "dev-cakey-client") {
		t.Fatalf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}
}

func TestASecretQuotaRefusingAnEtcdGenerationLetsTheRequestCARenew(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-etcd-quota")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	issued := time.Now().Add(-50 * time.Minute)
	requests, err := certs.NewCA("kubeconfig-requests-ca@"+strconv.FormatInt(issued.UnixNano(), 10), issued, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	s := secretOf(t, cp, "dev-cakey-kubeconfig-requests")
	s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, requests.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, requests.Key)}
	if err := k8s.Update(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, secretOf(t, cp, "dev-etcd-client-1")); err != nil {
		t.Fatal(err)
	}
	quota := fillSecretQuota(t, cp)
	for range 3 {
		reconcileFails(t, r, cp)
	}
	secrets := secretsOf(t, cp)
	renewed := parseTLS(t, secrets["dev-cakey-kubeconfig-requests"]).Cert
	if renewed.Equal(requests.Cert) {
		t.Fatal("a due request CA was not renewed while the quota refused an etcd generation")
	}
	bundle, err := certs.ParseCerts(secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	if !containsCert(bundle, renewed) {
		t.Errorf("under the quota the bundle holds %v, without the renewed request CA", subjects(bundle))
	}
	if secrets["dev-etcd-ca-2"] != nil || secrets["dev-etcd-server-1"] == nil {
		t.Error("under the quota generation 2 was written or generation 1 deleted")
	}
	want := "not written yet: dev-etcd-backup-restore-2, dev-etcd-ca-2, dev-etcd-client-2, dev-etcd-peer-2, dev-etcd-server-2; the error is in the log"
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonIssuing || c.Message != want {
		t.Errorf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}

	if err := k8s.Delete(ctx, quota); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, func() bool {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		return err == nil
	})
	expectGenerations(t, cp, 2)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestAnEtcdGenerationRenewsWithoutAClientCA(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-etcd-no-client-ca")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	corrupt := secretOf(t, cp, "dev-cakey-client")
	corrupt.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("not a key")
	if err := k8s.Update(ctx, corrupt); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, secretOf(t, cp, "dev-etcd-client-1")); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	expectGenerations(t, cp, 2)
}

func TestNoCAOrKeyIsCreatedBesideAnEtcdGeneration(t *testing.T) {
	kubeconfigs := []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig", "dev-admin-kubeconfig"}
	var generations []string
	for _, g := range []string{"1", "2"} {
		for _, role := range []string{"ca", "server", "client", "peer", "backup-restore"} {
			generations = append(generations, "dev-etcd-"+role+"-"+g)
		}
	}
	rows := []struct {
		name, key, bundle, trustedBy string
		gateway                      bool
		kept                         []string
	}{
		{"cluster", "dev-cakey-cluster", "dev-ca-bundle", "which every node and every kubeconfig handed out trusts", false,
			append([]string{"dev-apiserver-serving", "dev-apiserver-kubelet-client", "dev-konnectivity-server"}, kubeconfigs...)},
		{"client", "dev-cakey-client", "dev-client-ca", "whose certificates every kubelet and every copy of the admin kubeconfig present", false,
			append([]string{"dev-kubelet-signer", "dev-cakey-kubeconfig-requests"}, kubeconfigs...)},
		{"front-proxy", "dev-cakey-front-proxy", "dev-front-proxy-ca", "which the tenant's aggregated API servers trust", false, []string{"dev-front-proxy-client"}},
		{"etcd", "dev-cakey-etcd", "dev-etcd-ca", "whose members trust only that CA", false, append([]string{"dev-apiserver-etcd-client"}, generations...)},
		{"tunnel", "dev-cakey-tunnel", "dev-tunnel-ca", "whose certificate apiserver-proxy presents on every node", true, []string{"dev-tunnel-client"}},
		{"dev-sa-keys", "dev-sa-keys", "", "", false, nil},
		{"dev-encryption-config", "dev-encryption-config", "", "", false, nil},
	}
	for _, restore := range []bool{false, true} {
		for i, row := range rows {
			name := row.name
			if restore {
				name += " restored"
			}
			t.Run(name, func(t *testing.T) {
				ctx := t.Context()
				start := time.Now()
				now := clocktesting.NewFakePassiveClock(start)
				r := newReconciler(time.Hour)
				r.Clock = now
				cp := lostCATenant(t, fmt.Sprintf("pki-lost-%t-%d", restore, i), row.gateway, restore, r)
				now.SetTime(start.Add(41 * time.Minute))
				reconcile(t, r, cp)
				reconcile(t, r, cp)
				expectGenerations(t, cp, 1, 2)
				issued := secretsOf(t, cp)
				key := issued[row.key]
				lost := []string{row.key}
				reason := lodiav1alpha1.ReasonSecretUnreadable
				message := "missing or unreadable: " + row.key + "; restore it, PKI never replaces a key it cannot read nor makes one beside an etcd generation"
				if row.bundle != "" {
					lost = append(lost, row.bundle)
					reason = lodiav1alpha1.ReasonCAMissing
					message = "missing or unreadable CA key: " + row.name + "; restore it, nothing it signs is written"
					if row.name == "client" {
						message += "; a CredentialRotation of the client CA replaces it once dev-client-ca is back, and a copy of dev-cakey-client taken before its last rotation is not the way back"
					}
					message += fmt.Sprintf("; %s and %s are gone while etcd generation 2 exists, %s: restore %s from a copy", row.key, row.bundle, row.trustedBy, row.key)
					if row.name == "client" {
						message += ", and PKI then writes dev-client-ca again from its records or names what it needs"
					}
				}
				way := wayBack(cp)

				deleteSecrets(t, cp, lost...)
				before := namespaceSecrets(t, cp.Namespace)
				reconcileOnce(t, r, cp)
				if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionFalse || c.Reason != reason || c.Message != message+way {
					t.Errorf("CertificatesReady is %s %s: %q, want %s %q", c.Status, c.Reason, c.Message, reason, message+way)
				}
				if v := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); row.bundle != "" && (v.Status != metav1.ConditionUnknown || v.Reason != lodiav1alpha1.ReasonCAMissing || v.Message != message) {
					t.Errorf("CAValidityAcceptable is %s %s: %q, want Unknown CAMissing %q", v.Status, v.Reason, v.Message, message)
				}
				if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
					t.Errorf("a pass beside etcd generation 2 wrote: %v, then %v", before, after)
				}
				expectGenerations(t, cp, 1, 2)

				if err := k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Type: key.Type, Data: key.Data}); err != nil {
					t.Fatal(err)
				}
				before = namespaceSecrets(t, cp.Namespace)
				reconcileOnce(t, r, cp)
				if restore {
					exists := "a restored ControlPlane adopts no Secret it does not control: " + row.key + "; nothing is written until they are deleted, or, for a Secret of this ControlPlane's own put back beside its etcd generation 2, until its metadata.ownerReferences name this ControlPlane, UID " + string(cp.UID) + ", as its controller"
					if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonSecretsExist || c.Message != exists {
						t.Errorf("CertificatesReady is %s: %q, want SecretsExist %q", c.Reason, c.Message, exists)
					}
					if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
						t.Errorf("a restore that found its key without an owner wrote: %v, then %v", before, after)
					}
					deleteSecrets(t, cp, row.key)
				} else {
					expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
					if adopted := secretOf(t, cp, row.key); !metav1.IsControlledBy(adopted, cp) || !maps.EqualFunc(adopted.Data, key.Data, bytes.Equal) {
						t.Errorf("%s put back without an owner was not adopted with its data", row.key)
					}
					deleteSecrets(t, cp, lost...)
				}

				before = namespaceSecrets(t, cp.Namespace)
				putBack(t, cp, key)
				reconcileOnce(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				back := secretsOf(t, cp)
				if !metav1.IsControlledBy(back[row.key], cp) || !maps.EqualFunc(back[row.key].Data, key.Data, bytes.Equal) {
					t.Errorf("%s put back with its controller was not taken with its data", row.key)
				}
				if row.bundle != "" && (back[row.bundle] == nil || !bytes.Equal(back[row.bundle].Data[lodiav1alpha1.CACertKey], issued[row.bundle].Data[lodiav1alpha1.CACertKey])) {
					t.Errorf("%s was not written again as it was", row.bundle)
				}
				for name, version := range namespaceSecrets(t, cp.Namespace) {
					if name != row.key && name != row.bundle && before[name] != version {
						t.Errorf("%s was written once %s was back", name, row.key)
					}
				}

				deleteSecrets(t, cp, lost...)
				now.SetTime(start.Add(90 * time.Minute))
				prior := secretsOf(t, cp)
				reconcileOnce(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, reason)
				later := secretsOf(t, cp)
				for _, name := range lost {
					if later[name] != nil {
						t.Errorf("%s was written beside an etcd generation", name)
					}
				}
				for _, name := range row.kept {
					if later[name] == nil || later[name].ResourceVersion != prior[name].ResourceVersion {
						t.Errorf("%s, which the %s signs, was written while it is lost", name, row.name)
					}
				}
				leaves := append([]string{"dev-apiserver-serving", "dev-apiserver-kubelet-client", "dev-konnectivity-server", "dev-front-proxy-client", "dev-apiserver-etcd-client"}, kubeconfigs...)
				if row.gateway {
					leaves = append(leaves, "dev-tunnel-serving")
				}
				for _, name := range leaves {
					if !slices.Contains(row.kept, name) && leafOf(t, later[name]).Cert.Equal(leafOf(t, prior[name]).Cert) {
						t.Errorf("%s was not renewed while %s is lost", name, row.key)
					}
				}
				if row.name == "client" && later["dev-kubelet-signer-next"] != nil {
					t.Error("a signer was staged while the client CA is lost")
				}
				if row.name == "etcd" {
					expectGenerations(t, cp, 1, 2)
				} else {
					expectGenerations(t, cp, 2, 3)
				}
			})
		}
	}
}

func lostCATenant(t *testing.T, namespace string, gateway, restore bool, r *pki.Reconciler) *lodiav1alpha1.ControlPlane {
	t.Helper()
	var change []func(*lodiav1alpha1.ControlPlaneSpec)
	if restore {
		change = append(change, restoring)
	}
	var cp *lodiav1alpha1.ControlPlane
	if gateway {
		cp = controlPlaneAt(t, namespace, gatewayEndpoint(), change...)
		publishGatewayEndpoint(t, cp)
	} else {
		cp = controlPlane(t, namespace, change...)
		publishEndpoint(t, cp)
	}
	if !restore {
		reconcile(t, r, cp)
		return cp
	}
	b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	reconcile(t, r, cp)
	restored(t, cp, b)
	return cp
}

func wayBack(cp *lodiav1alpha1.ControlPlane) string {
	return "; put a Secret of this ControlPlane's back labelled lodia.io/control-plane=" + cp.Name + ", with metadata.ownerReferences naming it, UID " + string(cp.UID) + ", as its controller"
}

func putBack(t *testing.T, cp *lodiav1alpha1.ControlPlane, s *corev1.Secret) {
	t.Helper()
	labels := maps.Clone(s.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[lodiav1alpha1.ControlPlaneLabel] = cp.Name
	annotations := maps.Clone(s.Annotations)
	delete(annotations, corev1.LastAppliedConfigAnnotation)
	secret := corev1ac.Secret(s.Name, cp.Namespace).WithLabels(labels).WithAnnotations(annotations).WithType(s.Type).WithData(s.Data).
		WithOwnerReferences(metav1ac.OwnerReference().WithAPIVersion(lodiav1alpha1.GroupVersion.String()).WithKind("ControlPlane").WithName(cp.Name).WithUID(cp.UID).WithController(true))
	if err := k8s.Apply(t.Context(), secret, client.FieldOwner("test/person"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func signedBy(list []*x509.Certificate, ca *x509.Certificate, now time.Time) []*x509.Certificate {
	var kept []*x509.Certificate
	for _, c := range list {
		if certs.Verify(c, ca, now) == nil {
			kept = append(kept, c)
		}
	}
	return kept
}

func TestNoCAIsCreatedBesideAnEtcdGenerationBeingDeleted(t *testing.T) {
	ctx := t.Context()
	cp, r, now, _ := promotedSigner(t, "pki-ca-lost-held", true)
	reconcileOnce(t, r, cp)
	copies := secretsOf(t, cp)
	signer := parseTLS(t, copies["dev-kubelet-signer"]).Cert
	clientCA := parseTLS(t, copies["dev-cakey-client"]).Cert
	requests := append([]*x509.Certificate{parseTLS(t, copies["dev-cakey-kubeconfig-requests"]).Cert}, certificatesIn(t, cp, "dev-cakey-kubeconfig-requests", "replaced.crt")...)
	if len(requests) != 2 {
		t.Fatalf("the tenant holds the request CAs %v, want two", subjects(requests))
	}
	for name, s := range copies {
		if s.Labels[lodiav1alpha1.EtcdCertificatesLabel] != "" {
			s.Finalizers = []string{"example.com/hold"}
			if err := k8s.Update(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		deleteSecrets(t, cp, name)
	}
	reconcileOnce(t, r, cp)
	clause := func(key, bundle, trustedBy string) string {
		return fmt.Sprintf("; %s and %s are gone while etcd generation 2 exists, %s: restore %s from a copy", key, bundle, trustedBy, key)
	}
	etcd := clause("dev-cakey-etcd", "dev-etcd-ca", "whose members trust only that CA")
	all := "missing or unreadable CA key: cluster, client, front-proxy, etcd, tunnel; restore it, nothing it signs is written" +
		"; a CredentialRotation of the client CA replaces it once dev-client-ca is back, and a copy of dev-cakey-client taken before its last rotation is not the way back" +
		clause("dev-cakey-cluster", "dev-ca-bundle", "which every node and every kubeconfig handed out trusts") +
		clause("dev-cakey-client", "dev-client-ca", "whose certificates every kubelet and every copy of the admin kubeconfig present") + ", and PKI then writes dev-client-ca again from its records or names what it needs" +
		clause("dev-cakey-front-proxy", "dev-front-proxy-ca", "which the tenant's aggregated API servers trust") + etcd +
		clause("dev-cakey-tunnel", "dev-tunnel-ca", "whose certificate apiserver-proxy presents on every node")
	keys := "; missing or unreadable: dev-sa-keys, dev-encryption-config; restore it, PKI never replaces a key it cannot read nor makes one beside an etcd generation"
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != all+keys+wayBack(cp) {
		t.Errorf("CertificatesReady is %s: %q, want %q", c.Reason, c.Message, all+keys+wayBack(cp))
	}
	if v := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); v.Reason != lodiav1alpha1.ReasonCAMissing || v.Message != all {
		t.Errorf("CAValidityAcceptable is %s: %q, want %q", v.Reason, v.Message, all)
	}
	for name := range secretsOf(t, cp) {
		if strings.Contains(name, "-cakey-") || name == "dev-sa-keys" || name == "dev-encryption-config" {
			t.Errorf("%s was written beside the etcd generation being deleted", name)
		}
	}

	for _, name := range []string{"dev-encryption-config", "dev-sa-keys", "dev-cakey-cluster", "dev-cakey-client", "dev-cakey-front-proxy", "dev-cakey-tunnel", "dev-cakey-kubeconfig-requests"} {
		putBack(t, cp, copies[name])
	}
	before, _ := resourceVersions(t, cp)
	reconcileOnce(t, r, cp)
	held := "missing or unreadable CA key: etcd, kubelet-signer; restore it, nothing it signs is written" + etcd +
		"; dev-kubelet-signer holds no usable signer and dev-client-ca is gone or holds no certificate while etcd generation 2 exists, whose certificates every kubelet presents: restore dev-client-ca from the tenant's client-ca-file, or, for a client CA of one's own, write that CA's certificate into it"
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != held+wayBack(cp) {
		t.Errorf("with every key but the etcd CA's back, CertificatesReady is %s: %q, want %q", c.Reason, c.Message, held+wayBack(cp))
	}
	alone := "missing or unreadable CA key: etcd; restore it, nothing it signs is written" + etcd
	if v := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable); v.Reason != lodiav1alpha1.ReasonCAMissing || v.Message != alone {
		t.Errorf("with every key but the etcd CA's back, CAValidityAcceptable is %s: %q, want %q", v.Reason, v.Message, alone)
	}
	after, _ := resourceVersions(t, cp)
	for _, name := range []string{"dev-client-ca", "dev-kubelet-signer", "dev-kubelet-signer-next"} {
		if _, written := after[name]; written {
			t.Errorf("%s was written while the signer and the bundle are lost", name)
		}
	}
	if after["dev-cakey-kubeconfig-requests"] != before["dev-cakey-kubeconfig-requests"] {
		t.Error("the request CA put back was written while the signer and the bundle are lost")
	}
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig", "dev-admin-kubeconfig"} {
		if s := secrets[name]; s == nil || certs.Verify(leafOf(t, s).Cert, clientCA, now.Now()) != nil {
			t.Errorf("%s was not written under the client CA put back", name)
		}
	}

	file, err := certs.ParseCerts(copies["dev-client-ca"].Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: mustBundle(t, signedBy(file, clientCA, now.Now())...)}})
	reconcileOnce(t, r, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != alone+wayBack(cp) {
		t.Errorf("with the bundle back, CertificatesReady is %s: %q, want %q", c.Reason, c.Message, alone+wayBack(cp))
	}
	bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	for _, c := range append([]*x509.Certificate{signer}, requests...) {
		if !containsCert(bundle, c) {
			t.Errorf("the bundle holds %v, without %s", subjects(bundle), c.Subject.CommonName)
		}
	}
}

func TestACAIsCreatedOnceTheEtcdGenerationsAreGoneToo(t *testing.T) {
	for i, c := range []struct {
		name string
		lost []string
	}{
		{"the key and the bundle", []string{"dev-cakey-cluster", "dev-ca-bundle"}},
		{"the bundle", []string{"dev-ca-bundle"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("pki-ca-generations-gone-%d", i))
			publishEndpoint(t, cp)
			reconcile(t, r, cp)
			expectGenerations(t, cp, 1)
			issued := secretsOf(t, cp)
			lost := slices.Clone(c.lost)
			for name, s := range issued {
				if s.Labels[lodiav1alpha1.EtcdCertificatesLabel] != "" {
					lost = append(lost, name)
				}
			}
			deleteSecrets(t, cp, lost...)
			reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			secrets := secretsOf(t, cp)
			cluster := parseTLS(t, secrets["dev-cakey-cluster"]).Cert
			if kept := cluster.Equal(parseTLS(t, issued["dev-cakey-cluster"]).Cert); kept != (len(c.lost) == 1) {
				t.Errorf("the cluster CA kept %t, want %t", kept, len(c.lost) == 1)
			}
			if !bytes.Equal(secrets["dev-ca-bundle"].Data[lodiav1alpha1.CACertKey], mustBundle(t, cluster)) {
				t.Error("dev-ca-bundle does not hold the cluster CA alone")
			}
			expectGenerations(t, cp, 1)
			if !bytes.Equal(secrets["dev-etcd-ca-1"].Data[lodiav1alpha1.CACertKey], issued["dev-etcd-ca"].Data[lodiav1alpha1.CACertKey]) {
				t.Error("etcd generation 1 is not under the etcd CA kept")
			}
		})
	}
}

func TestAHandWrittenCAIsTakenInPlaceOfALostOne(t *testing.T) {
	kubeconfigs := []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig", "dev-admin-kubeconfig"}
	for _, build := range []string{"libressl", "openssl3"} {
		handWritten := func(t *testing.T, ca string) (*corev1.Secret, *clocktesting.FakePassiveClock) {
			t.Helper()
			data := map[string][]byte{}
			for key, file := range map[string]string{lodiav1alpha1.TLSCertKey: ".crt", lodiav1alpha1.TLSPrivateKeyKey: ".key"} {
				content, err := os.ReadFile(filepath.Join("testdata", build+"-"+ca+"-ca"+file))
				if err != nil {
					t.Fatal(err)
				}
				data[key] = content
			}
			c, err := certs.Parse(data[lodiav1alpha1.TLSCertKey], data[lodiav1alpha1.TLSPrivateKeyKey])
			if err != nil {
				t.Fatal(err)
			}
			return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-" + ca}, Type: corev1.SecretTypeTLS, Data: data}, clocktesting.NewFakePassiveClock(c.Cert.NotBefore.Add(time.Hour))
		}
		under := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, ca *x509.Certificate, now time.Time, names ...string) {
			t.Helper()
			for _, name := range names {
				if err := certs.Verify(leafOf(t, secretOf(t, cp, name)).Cert, ca, now); err != nil {
					t.Errorf("%s is not under the hand-written CA: %v", name, err)
				}
			}
		}

		for _, kept := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s client CA, the signer kept %t", build, kept), func(t *testing.T) {
				key, now := handWritten(t, "client")
				own := parseTLS(t, key).Cert
				r := newReconciler(time.Hour)
				r.Clock = now
				cp := controlPlane(t, fmt.Sprintf("pki-hand-client-%s-%t", build, kept))
				publishEndpoint(t, cp)
				reconcile(t, r, cp)
				requests := parseTLS(t, secretOf(t, cp, "dev-cakey-kubeconfig-requests")).Cert
				lost := []string{"dev-cakey-client", "dev-client-ca"}
				if !kept {
					lost = append(lost, "dev-kubelet-signer")
				}
				deleteSecrets(t, cp, lost...)
				written := mustPEM(t, own)
				putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: written}})
				reconcileOnce(t, r, cp)
				want := "missing or unreadable CA key: client; restore it, nothing it signs is written; a CredentialRotation of the client CA replaces it, and a copy of dev-cakey-client taken before its last rotation is not the way back" + wayBack(cp)
				if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != want {
					t.Errorf("CertificatesReady is %s: %q, want CAMissing %q", c.Reason, c.Message, want)
				}
				if got := secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey]; !bytes.Equal(got, written) {
					t.Error("the bundle written by hand was changed")
				}

				putBack(t, cp, key)
				reconcileOnce(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonIssuing)
				if got := secretOf(t, cp, "dev-cakey-client").Data; !maps.EqualFunc(got, key.Data, bytes.Equal) {
					t.Error("the hand-written client CA was not taken as it is")
				}
				expectBundle(t, cp, own, requests)
				under(t, cp, own, now.Now(), append([]string{"dev-kubelet-signer-next"}, kubeconfigs...)...)
				reconcileOnce(t, r, cp)
				backdate(t, cp, appliedAt(t, secretOf(t, cp, "dev-client-ca")).Sub(now.Now().Truncate(time.Second))+time.Second)
				reconcileOnce(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				under(t, cp, own, now.Now(), "dev-kubelet-signer")
			})
		}

		for _, restore := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s cluster CA, restored %t", build, restore), func(t *testing.T) {
				key, now := handWritten(t, "cluster")
				own := parseTLS(t, key).Cert
				r := newReconciler(time.Hour)
				r.Clock = now
				cp := lostCATenant(t, fmt.Sprintf("pki-hand-cluster-%s-%t", build, restore), false, restore, r)
				generation := map[string]string{}
				for name, s := range secretsOf(t, cp) {
					if s.Labels[lodiav1alpha1.EtcdCertificatesLabel] != "" {
						generation[name] = s.ResourceVersion
					}
				}
				if restore {
					deleteSecrets(t, cp, "dev-cakey-cluster", "dev-ca-bundle")
				}
				putBack(t, cp, key)
				reconcileOnce(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				secrets := secretsOf(t, cp)
				if !bytes.Equal(secrets["dev-ca-bundle"].Data[lodiav1alpha1.CACertKey], mustBundle(t, own)) {
					t.Error("dev-ca-bundle does not hold the hand-written CA alone")
				}
				under(t, cp, own, now.Now(), "dev-apiserver-serving", "dev-apiserver-kubelet-client", "dev-konnectivity-server")
				for _, name := range kubeconfigs {
					pem := secrets[name].Data[lodiav1alpha1.CACertKey]
					if pem == nil {
						raw, err := clientcmd.Load(secrets[name].Data[lodiav1alpha1.KubeconfigKey])
						if err != nil {
							t.Fatal(err)
						}
						pem = raw.Clusters[cp.Name].CertificateAuthorityData
					}
					authority, err := certs.ParseCerts(pem)
					if err != nil || len(authority) != 1 || !authority[0].Equal(own) {
						t.Errorf("%s does not name the hand-written CA as its authority", name)
					}
				}
				for name, version := range generation {
					if secrets[name] == nil || secrets[name].ResourceVersion != version {
						t.Errorf("%s was written under the hand-written cluster CA", name)
					}
				}
			})
		}
	}
}

func TestASecretPutBackWithItsControllerWakesPKI(t *testing.T) {
	for i, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("restored %t", restore), func(t *testing.T) {
			ctx := t.Context()
			var change []func(*lodiav1alpha1.ControlPlaneSpec)
			if restore {
				change = append(change, restoring)
			}
			cp := controlPlane(t, fmt.Sprintf("pki-woken-%d", i), change...)
			publishEndpoint(t, cp)
			var b *lodiav1alpha1.Backup
			if restore {
				b = seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			}
			options, err := operator.Cache(false, operator.DiscoveryConfig{})
			if err != nil {
				t.Fatal(err)
			}
			options.DefaultNamespaces = map[string]cache.Config{cp.Namespace: {}}
			options.ReaderFailOnMissingInformer = true
			mgr, err := ctrl.NewManager(controllerCfg, ctrl.Options{
				Scheme:                 scheme,
				Metrics:                metricsserver.Options{BindAddress: "0"},
				HealthProbeBindAddress: "0",
				Cache:                  options,
				Controller:             config.Controller{SkipNameValidation: new(true)},
			})
			if err != nil {
				t.Fatal(err)
			}
			r := newReconciler(time.Hour)
			r.Client, r.Reader = mgr.GetClient(), mgr.GetAPIReader()
			if err := r.SetupWithManager(mgr, 10); err != nil {
				t.Fatal(err)
			}
			running, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- mgr.Start(running) }()
			t.Cleanup(func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			})
			reads := func(reason string) func() bool {
				return func() bool {
					c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
					return c != nil && c.Reason == reason
				}
			}
			waitFor(t, 30*time.Second, reads(lodiav1alpha1.ReasonIssued))
			if restore {
				restored(t, cp, b)
			}
			settled(t, cp)
			key := secretOf(t, cp, "dev-cakey-cluster")
			lose := func() {
				t.Helper()
				deleteSecrets(t, cp, "dev-cakey-cluster", "dev-ca-bundle")
				pass := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.com/pass":"`+time.Now().Format(time.RFC3339Nano)+`"}}}`))
				if err := k8s.Patch(ctx, freshControlPlane(t, cp), pass); err != nil {
					t.Fatal(err)
				}
				waitFor(t, 30*time.Second, reads(lodiav1alpha1.ReasonCAMissing))
				settled(t, cp)
			}

			lose()
			putBack(t, cp, key)
			waitFor(t, 10*time.Second, reads(lodiav1alpha1.ReasonIssued))

			lose()
			if err := k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Type: key.Type, Data: key.Data}); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
				if !reads(lodiav1alpha1.ReasonCAMissing)() {
					t.Fatal("a Secret put back without an owner brought a pass within ten seconds")
				}
			}
		})
	}
}

// A previous etcd generation is kept only if its ca.crt holds the etcd CA alone and the etcd CA signed each of its leaves, expired or not.
func TestAPreviousEtcdGenerationIsKeptOnlyIfItChains(t *testing.T) {
	other, err := certs.NewCA("etcd-ca@1", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	etcdAlone := func(etcd *certs.Certificate) []*x509.Certificate { return []*x509.Certificate{etcd.Cert} }
	signedByOther := func(leaf string) func(*certs.Certificate, string) *certs.Certificate {
		return func(etcd *certs.Certificate, role string) *certs.Certificate {
			if role == leaf {
				return other
			}
			return etcd
		}
	}
	for i, c := range []struct {
		name   string
		bundle func(etcd *certs.Certificate) []*x509.Certificate
		signer func(etcd *certs.Certificate, role string) *certs.Certificate
		issued time.Time
		want   []int
	}{
		{"of another etcd CA", func(*certs.Certificate) []*x509.Certificate { return []*x509.Certificate{other.Cert} },
			func(*certs.Certificate, string) *certs.Certificate { return other }, time.Now(), []int{1, 3}},
		{"whose ca.crt holds the etcd CA before another", func(etcd *certs.Certificate) []*x509.Certificate { return []*x509.Certificate{etcd.Cert, other.Cert} },
			func(etcd *certs.Certificate, _ string) *certs.Certificate { return etcd }, time.Now(), []int{1, 3}},
		{"whose ca.crt holds the etcd CA after another", func(etcd *certs.Certificate) []*x509.Certificate { return []*x509.Certificate{other.Cert, etcd.Cert} },
			func(etcd *certs.Certificate, _ string) *certs.Certificate { return etcd }, time.Now(), []int{1, 3}},
		{"with a server leaf another CA signed", etcdAlone, signedByOther("server"), time.Now(), []int{1, 3}},
		{"with a client leaf another CA signed", etcdAlone, signedByOther("client"), time.Now(), []int{1, 3}},
		{"with a peer leaf another CA signed", etcdAlone, signedByOther("peer"), time.Now(), []int{1, 3}},
		{"with a backup-restore leaf another CA signed", etcdAlone, signedByOther("backup-restore"), time.Now(), []int{1, 3}},
		{"whose leaves expired", func(etcd *certs.Certificate) []*x509.Certificate { return []*x509.Certificate{etcd.Cert} },
			func(etcd *certs.Certificate, _ string) *certs.Certificate { return etcd }, time.Now().Add(-2 * time.Hour), []int{2, 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newReconciler(time.Hour)
			cp := controlPlane(t, "pki-etcd-chain-"+strconv.Itoa(i))
			reconcile(t, r, cp)
			etcd := parseTLS(t, secretOf(t, cp, "dev-cakey-etcd"))
			writeGeneration(t, cp, 2, c.bundle(etcd), func(role string) *certs.Certificate { return c.signer(etcd, role) }, c.issued)
			reconcile(t, r, cp)
			expectGenerations(t, cp, c.want...)
			for name, s := range secretsOf(t, cp) {
				if s.Labels[lodiav1alpha1.EtcdCertificatesLabel] != "" && !metav1.IsControlledBy(s, cp) {
					t.Errorf("%s, which PKI keeps, was not adopted", name)
				}
			}
		})
	}
}

// A current etcd generation whose ca Secret holds the etcd CA beside another, or is not immutable, is replaced by the next, and the old one is kept as previous only if it still chains.
func TestACurrentEtcdGenerationNeedsItsCASecretImmutableAndHoldingTheEtcdCAAlone(t *testing.T) {
	other, err := certs.NewCA("etcd-ca@1", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range []struct {
		name      string
		bundle    func(etcd []byte) []byte
		immutable bool
		want      []int
	}{
		{"holding another CA beside the etcd CA", func(etcd []byte) []byte { return append(etcd, mustPEM(t, other.Cert)...) }, true, []int{2}},
		{"not immutable", func(etcd []byte) []byte { return etcd }, false, []int{1, 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			r := newReconciler(time.Hour)
			cp := controlPlane(t, "pki-etcd-current-ca-"+strconv.Itoa(i))
			reconcile(t, r, cp)
			expectGenerations(t, cp, 1)
			s := secretOf(t, cp, "dev-etcd-ca-1")
			if err := k8s.Delete(ctx, s); err != nil {
				t.Fatal(err)
			}
			replaced := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace, Labels: s.Labels, OwnerReferences: s.OwnerReferences}, Type: s.Type,
				Data: map[string][]byte{lodiav1alpha1.CACertKey: c.bundle(s.Data[lodiav1alpha1.CACertKey])}, Immutable: new(c.immutable)}
			if err := k8s.Create(ctx, replaced); err != nil {
				t.Fatal(err)
			}
			reconcile(t, r, cp)
			expectGenerations(t, cp, c.want...)
		})
	}
}

func writeGeneration(t *testing.T, cp *lodiav1alpha1.ControlPlane, g int, bundle []*x509.Certificate, signer func(role string) *certs.Certificate, issued time.Time) {
	t.Helper()
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.EtcdCertificatesLabel: strconv.Itoa(g)}
	write := func(role string, typ corev1.SecretType, data map[string][]byte) {
		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: cp.Name + "-etcd-" + role + "-" + strconv.Itoa(g), Namespace: cp.Namespace, Labels: labels}, Type: typ, Data: data, Immutable: new(true)}
		if err := k8s.Create(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	var ca []byte
	for _, c := range bundle {
		ca = append(ca, mustPEM(t, c)...)
	}
	write("ca", corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: ca})
	for _, role := range []string{"server", "client", "peer", "backup-restore"} {
		c, err := signer(role).Issue(certs.Profile{CommonName: cp.Name + "-etcd-" + role, Usages: serverClientAuth}, issued, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		write(role, corev1.SecretTypeTLS, map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, c.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, c.Key)})
	}
}
