// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/volumewatch"
)

func TestEtcdGenerationsAreKeptByCompleteness(t *testing.T) {
	t.Parallel()
	r, clock := hourlyReconciler()
	cp := controlPlane(t, "pki-etcd-partial")
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	server := parseTLS(t, secretsOf(t, cp)["dev-etcd-server-1"])
	clock.SetTime(certs.RenewalTime(server.Cert).Add(time.Second))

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
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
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
	c := certificatesReady(t, cp)
	if c.Reason != lodiav1alpha1.ReasonCAMissing || !strings.Contains(c.Message, "front-proxy") {
		t.Fatalf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}
	if secretsOf(t, cp)["dev-cakey-front-proxy"] != nil {
		t.Fatal("a new front-proxy CA was created beside its unlabelled bundle")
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
		t.Error("a second run wrote something")
	}
	expectGenerations(t, cp, 1)

	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	replaceSecret(t, secrets["dev-etcd-client-1"], secrets["dev-etcd-peer-1"].Data)
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1, 2)
}

func TestARenewalNotWrittenIsIssuing(t *testing.T) {
	t.Parallel()
	r, clock := hourlyReconciler()
	cp := controlPlane(t, "pki-renewal-unwritten")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	first := secretsOf(t, cp)
	serving := parseTLS(t, first["dev-apiserver-serving"])
	clock.SetTime(certs.RenewalTime(serving.Cert).Add(time.Second))

	r.Client = failingApply{Client: controller, secret: "dev-apiserver-serving"}
	reconcileFails(t, r, cp)
	c := certificatesReady(t, cp)
	if c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonIssuing || !strings.Contains(c.Message, "dev-apiserver-serving") {
		t.Fatalf("CertificatesReady is %s %s: %s", c.Status, c.Reason, c.Message)
	}
	if !serving.Cert.Equal(parseTLS(t, secretsOf(t, cp)["dev-apiserver-serving"]).Cert) {
		t.Fatal("the serving certificate changed although its apply failed")
	}
	if !leafOf(t, first["dev-front-proxy-client"]).Cert.Equal(leafOf(t, secretsOf(t, cp)["dev-front-proxy-client"]).Cert) {
		t.Error("a run went on past a Secret that it could not write")
	}

	r.Client = controller
	reconcile(t, r, cp)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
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
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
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
	const pending = "not written yet: dev-etcd-backup-restore-2, dev-etcd-ca-2, dev-etcd-client-2, dev-etcd-peer-2, dev-etcd-server-2; apply Secret dev-etcd-"
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonIssuing || !strings.HasPrefix(c.Message, pending) || !strings.Contains(c.Message, " is forbidden: exceeded quota: secrets, ") {
		t.Errorf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}

	if err := k8s.Delete(ctx, quota); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, func() bool {
		_, err := attempt(t, r, cp)
		return err == nil
	})
	expectGenerations(t, cp, 2)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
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

func TestALostCAOrKeyOfATenantWithAnEtcdIsReportedAndTakenOnceItIsPutBack(t *testing.T) {
	kubeconfigs := []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"}
	var generations []string
	for _, g := range []string{"1", "2"} {
		for _, role := range []string{"ca", "server", "client", "peer", "backup-restore"} {
			generations = append(generations, "dev-etcd-"+role+"-"+g)
		}
	}
	rows := []struct {
		name, key, bundle string
		gateway           bool
		kept              []string
	}{
		{"cluster", "dev-cakey-cluster", "dev-ca-bundle", false, []string{"dev-apiserver-serving", "dev-apiserver-kubelet-client", "dev-konnectivity-server"}},
		{"client", "dev-cakey-client", "dev-client-ca", false,
			append([]string{"dev-kubelet-signer", "dev-cakey-kubeconfig-requests"}, kubeconfigs...)},
		{"front-proxy", "dev-cakey-front-proxy", "dev-front-proxy-ca", false, []string{"dev-front-proxy-client"}},
		{"etcd", "dev-cakey-etcd", "dev-etcd-ca", false, append([]string{"dev-apiserver-etcd-client"}, generations...)},
		{"tunnel", "dev-cakey-tunnel", "dev-tunnel-ca", true, []string{"dev-tunnel-client"}},
		{"dev-sa-keys", "dev-sa-keys", "", false, nil},
		{"dev-encryption-config", "dev-encryption-config", "", false, nil},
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
				etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
				now.SetTime(start.Add(41 * time.Minute))
				for range 3 {
					reconcileOnce(t, r, cp)
				}
				expectGenerations(t, cp, 1, 2)
				issued := secretsOf(t, cp)
				key := issued[row.key]
				lost, way := []string{row.key}, wayBack(cp)
				reason := lodiav1alpha1.ReasonSecretUnreadable
				message := "missing or unreadable: " + row.key + "; restore " + row.key + ": Lodia makes no other key in its place"
				if row.key == "dev-sa-keys" {
					message = "missing or unreadable: dev-sa-keys; " + serviceAccountKeyLost
				}
				if row.bundle != "" {
					lost = append(lost, row.bundle)
					reason = lodiav1alpha1.ReasonCAMissing
					message = "missing or unreadable CA key: " + row.name + "; nothing it signs is written"
					switch row.name {
					case "cluster":
						message, way = clusterCALost+"not replaced before "+stampOf(parseTLS(t, issued["dev-apiserver-serving"]).Cert.NotAfter.Add(-15*time.Minute))+seeRunbook, ""
					case "client":
						message += "; put the newest copy of dev-cakey-client back, or have a CredentialRotation of the client CA with ifLost Replace"
					default:
						message += replaceInternalCAs(row.key)
					}
				}

				deleteSecrets(t, cp, lost...)
				before := namespaceSecrets(t, cp.Namespace)
				reconcileOnce(t, r, cp)
				if c := certificatesReady(t, cp); c.Status != metav1.ConditionFalse || c.Reason != reason || c.Message != message+way {
					t.Errorf("CertificatesReady is %s %s: %q, want %s %q", c.Status, c.Reason, c.Message, reason, message+way)
				}
				if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
					t.Errorf("a run beside etcd generation 2 wrote: %v, then %v", before, after)
				}
				expectGenerations(t, cp, 1, 2)

				if err := k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Type: key.Type, Data: key.Data}); err != nil {
					t.Fatal(err)
				}
				before = namespaceSecrets(t, cp.Namespace)
				reconcileOnce(t, r, cp)
				if restore {
					exists := "a restored ControlPlane adopts no Secret it does not control: " + row.key + "; nothing is written until they are deleted, or, for a Secret of this ControlPlane's own that was put back, until its metadata.ownerReferences name this ControlPlane, UID " + string(cp.UID) + ", as its controller"
					if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonSecretsExist || c.Message != exists {
						t.Errorf("CertificatesReady is %s: %q, want SecretsExist %q", c.Reason, c.Message, exists)
					}
					if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
						t.Errorf("a restore that found its key without an owner wrote: %v, then %v", before, after)
					}
					deleteSecrets(t, cp, row.key)
				} else {
					expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
					if adopted := secretOf(t, cp, row.key); !metav1.IsControlledBy(adopted, cp) || !sameKeys(adopted, key) {
						t.Errorf("%s put back without an owner was not adopted with its data", row.key)
					}
					deleteSecrets(t, cp, lost...)
				}

				before = namespaceSecrets(t, cp.Namespace)
				putBack(t, cp, key)
				reconcileOnce(t, r, cp)
				expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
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
				etcdRuns(t, cp, contract.EtcdMembers{Generation: 2, Ready: true})
				now.SetTime(start.Add(90 * time.Minute))
				prior := secretsOf(t, cp)
				reconcileOnce(t, r, cp)
				expectCertificatesReady(t, cp, metav1.ConditionFalse, reason)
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
				if row.name == "etcd" {
					expectGenerations(t, cp, 1, 2)
				} else {
					expectGenerations(t, cp, 2, 3)
				}
			})
		}
	}
}

func lostCATenant(t *testing.T, namespace string, gateway, restore bool, r *pki.Part) *lodiav1alpha1.ControlPlane {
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

func replaceInternalCAs(keys ...string) string {
	return "; put the newest copy of " + strings.Join(keys, ", ") + " back, or have a CredentialRotation of the internal CAs with ifLost Replace"
}

func wayBack(cp *lodiav1alpha1.ControlPlane) string {
	return "; put a Secret of this ControlPlane's back labelled lodia.io/control-plane=" + cp.Name + ", with metadata.ownerReferences naming it, UID " + string(cp.UID) + ", as its controller"
}

func putBack(t *testing.T, cp *lodiav1alpha1.ControlPlane, s *corev1.Secret) {
	t.Helper()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: s.Name, Namespace: cp.Namespace, Labels: maps.Clone(s.Labels), Annotations: s.Annotations,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: cp.UID, Controller: new(true)}},
		},
		Type: s.Type,
		Data: s.Data,
	}
	metav1.SetMetaDataLabel(&secret.ObjectMeta, lodiav1alpha1.ControlPlaneLabel, cp.Name)
	err := k8s.Update(t.Context(), secret, client.FieldOwner("test/person"))
	if apierrors.IsNotFound(err) {
		err = k8s.Create(t.Context(), secret, client.FieldOwner("test/person"))
	}
	if err != nil {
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

func TestNoCAOrKeyIsMadeForATenantThatHasHadAnEtcd(t *testing.T) {
	cp, r, now, _ := promotedSigner(t, "pki-ca-lost-held", true)
	reconcileOnce(t, r, cp)
	copies := secretsOf(t, cp)
	signer := parseTLS(t, copies["dev-kubelet-signer"]).Cert
	clientCA := parseTLS(t, copies["dev-cakey-client"]).Cert
	requests := append([]*x509.Certificate{parseTLS(t, copies["dev-cakey-kubeconfig-requests"]).Cert}, certificatesIn(t, cp, "dev-cakey-kubeconfig-requests", "replaced.crt")...)
	if len(requests) != 2 {
		t.Fatalf("the tenant holds the request CAs %v, want two", subjects(requests))
	}
	deleteSecrets(t, cp, slices.Collect(maps.Keys(copies))...)
	etcdRuns(t, cp, contract.EtcdMembers{})
	reconcileOnce(t, r, cp)
	all := "missing or unreadable CA key: cluster, client, etcd, tunnel, front-proxy; nothing it signs is written" +
		replaceClusterCA + "at once, since dev-apiserver-serving is lost or has ended, too" + seeRunbook +
		"; put the newest copy of dev-cakey-client back, or have a CredentialRotation of the client CA with ifLost Replace" +
		replaceInternalCAs("dev-cakey-etcd", "dev-cakey-tunnel", "dev-cakey-front-proxy")
	keys := "; missing or unreadable: dev-sa-keys, dev-encryption-config; restore dev-encryption-config: Lodia makes no other key in its place" +
		"; " + serviceAccountKeyLost
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != all+keys {
		t.Errorf("CertificatesReady is %s: %q, want %q", c.Reason, c.Message, all+keys)
	}
	for name := range secretsOf(t, cp) {
		if strings.Contains(name, "-cakey-") || name == "dev-sa-keys" || name == "dev-encryption-config" {
			t.Errorf("%s was written for a tenant whose etcd can hold data", name)
		}
	}

	for _, name := range []string{"dev-encryption-config", "dev-sa-keys", "dev-cakey-cluster", "dev-cakey-client", "dev-cakey-front-proxy", "dev-cakey-tunnel", "dev-cakey-kubeconfig-requests"} {
		putBack(t, cp, copies[name])
	}
	before, _ := resourceVersions(t, cp)
	reconcileOnce(t, r, cp)
	held := "missing or unreadable CA key: etcd, kubelet-signer; nothing it signs is written" + replaceInternalCAs("dev-cakey-etcd") +
		"; dev-kubelet-signer holds no usable signer, and dev-client-ca is gone or holds no certificate: restore dev-client-ca, see https://docs.lodia.io/runbooks/ca-key/"
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != held+wayBack(cp) {
		t.Errorf("with every key but the etcd CA's back, CertificatesReady is %s: %q, want %q", c.Reason, c.Message, held+wayBack(cp))
	}
	after, _ := resourceVersions(t, cp)
	for _, name := range []string{"dev-client-ca", "dev-kubelet-signer"} {
		if _, written := after[name]; written {
			t.Errorf("%s was written while the signer and the bundle are lost", name)
		}
	}
	if after["dev-cakey-kubeconfig-requests"] != before["dev-cakey-kubeconfig-requests"] {
		t.Error("the request CA put back was written while the signer and the bundle are lost")
	}
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"} {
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
	alone := "missing or unreadable CA key: etcd; nothing it signs is written" + replaceInternalCAs("dev-cakey-etcd")
	if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonCAMissing || c.Message != alone+wayBack(cp) {
		t.Errorf("with the bundle back, CertificatesReady is %s: %q, want %q", c.Reason, c.Message, alone+wayBack(cp))
	}
	bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	for _, c := range append([]*x509.Certificate{signer}, requests...) {
		if !containsCert(bundle, c) {
			t.Errorf("the bundle holds %v, without %s", subjects(bundle), c.Subject.CommonName)
		}
	}
}

func TestAClusterCABundlePutBackWithoutATimeGetsOneWhileItsKeyIsLost(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-bundle-back")
	copied := secretOf(t, cp, "dev-ca-bundle").Data[lodiav1alpha1.CACertKey]
	deleteSecrets(t, cp, "dev-cakey-cluster", "dev-ca-bundle")
	pass(t, r, clock, cp)
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-ca-bundle"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{lodiav1alpha1.CACertKey: copied}})
	pass(t, r, clock, cp)
	bundle := secretOf(t, cp, "dev-ca-bundle")
	if at := bundle.Annotations[lodiav1alpha1.RestartTimeAnnotation]; at == "" || string(bundle.Data[volumewatch.TimeFile]) != at || !bytes.Equal(bundle.Data[lodiav1alpha1.CACertKey], copied) {
		t.Errorf("the bundle has the time %q beside %q, for which a controller manager waits", bundle.Annotations[lodiav1alpha1.RestartTimeAnnotation], bundle.Data)
	}
}

func TestACAOrKeyThatIsLostBeforeTheFirstEtcdIsMadeAgain(t *testing.T) {
	for i, c := range []struct {
		name  string
		lost  []string
		made  string
		inUse []int
	}{
		{"the cluster CA", []string{"dev-cakey-cluster", "dev-ca-bundle"}, "dev-cakey-cluster", []int{1}},
		{"the bundle of the cluster CA", []string{"dev-ca-bundle"}, "", []int{1}},
		{"etcd's CA", []string{"dev-cakey-etcd", "dev-etcd-ca"}, "dev-cakey-etcd", []int{2}},
		{"the front proxy's CA", []string{"dev-cakey-front-proxy", "dev-front-proxy-ca"}, "dev-cakey-front-proxy", []int{1}},
		{"the ServiceAccount key", []string{"dev-sa-keys"}, "dev-sa-keys", []int{1}},
		{"the encryption key", []string{"dev-encryption-config"}, "dev-encryption-config", []int{1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("pki-lost-first-%d", i))
			publishEndpoint(t, cp)
			reconcile(t, r, cp)
			issued := secretsOf(t, cp)
			deleteSecrets(t, cp, c.lost...)
			for range 2 {
				attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
			}
			expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			secrets := secretsOf(t, cp)
			for _, name := range []string{"dev-cakey-cluster", "dev-cakey-client", "dev-cakey-etcd", "dev-cakey-front-proxy", "dev-sa-keys", "dev-encryption-config"} {
				if kept := maps.EqualFunc(secrets[name].Data, issued[name].Data, bytes.Equal); kept != (name != c.made) {
					t.Errorf("%s is the one that was there: %t, want %t", name, kept, name != c.made)
				}
			}
			for key, bundle := range map[string]string{"dev-cakey-cluster": "dev-ca-bundle", "dev-cakey-etcd": "dev-etcd-ca", "dev-cakey-front-proxy": "dev-front-proxy-ca"} {
				if ca := parseTLS(t, secrets[key]).Cert; !bytes.Equal(secrets[bundle].Data[lodiav1alpha1.CACertKey], mustBundle(t, ca)) {
					t.Errorf("%s does not hold the CA of %s alone", bundle, key)
				}
			}
			expectGenerations(t, cp, c.inUse...)
		})
	}
}

func TestAnEncryptionKeyThatIsLostBeforeTheFirstEtcdOfARestoreIsTakenFromTheBackupAgain(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-restore-lost-first", restoring)
	publishEndpoint(t, cp)
	b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	reconcile(t, r, cp)
	deleteSecrets(t, cp, "dev-encryption-config")
	attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	if want, got := backupProviders(t, b), writtenProviders(t, cp); len(got) != 2 || !reflect.DeepEqual(got[1:], want) {
		t.Errorf("dev-encryption-config holds %+v, want a new key and the Backup's %+v", got, want)
	}
}

func TestAnEncryptionKeyThatIsLostBeforeTheFirstEtcdOfARestoreWaitsForTheBackup(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-restore-lost-waits", restoring)
	publishEndpoint(t, cp)
	b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	reconcile(t, r, cp)
	setReady(t, b, metav1.ConditionFalse, "Probe")
	deleteSecrets(t, cp, "dev-encryption-config")
	attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
	if secretsOf(t, cp)["dev-encryption-config"] != nil {
		t.Error("dev-encryption-config was made anew without the Backup's keys")
	}
}

func TestTwoOperatorsInAFirstRunLeaveOneSetOfKeys(t *testing.T) {
	for i, name := range []string{"dev-cakey-cluster", "dev-cakey-etcd", "dev-sa-keys", "dev-encryption-config", "dev-etcd-ca-1"} {
		t.Run(name, func(t *testing.T) {
			cp := controlPlane(t, fmt.Sprintf("pki-first-two-%d", i))
			publishEndpoint(t, cp)
			var issued map[string]*corev1.Secret
			r := newReconciler(time.Hour)
			r.Client = beforeApply{controller, func(s *corev1.Secret) error {
				if s.Name == name && issued == nil {
					reconcile(t, newReconciler(time.Hour), cp)
					issued = secretsOf(t, cp)
				}
				return nil
			}}
			reconcileOvertaken(t, r, cp)
			if issued == nil {
				t.Fatalf("a first run wrote no %s", name)
			}
			for name, s := range secretsOf(t, cp) {
				if made := issued[name]; made == nil || !maps.EqualFunc(s.Data, made.Data, bytes.Equal) {
					t.Errorf("%s is not the one of the operator that has made the whole set", name)
				}
			}
		})
	}
}

func TestAFirstRunThatIsStoppedNamesNoGenerationBeforeEveryCAAndKeyIsThereAndTheNextOneEndsIt(t *testing.T) {
	firstRun := func(t *testing.T, namespace string, nth int) int {
		t.Helper()
		writes := 0
		r := newReconciler(time.Hour)
		r.Client = refusingNth{Client: controller, writes: &writes, nth: nth, rest: nth > 0}
		cp := controlPlane(t, namespace)
		publishEndpoint(t, cp)
		first := answer(t, r, freshControlPlane(t, cp), pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true}, &pki.Memory{})
		if g := first.Answer.EtcdGeneration; (g > 0) != (nth == 0) {
			t.Errorf("the run names generation %d of etcd's certificates", g)
		}
		done := writes
		r.Client = controller
		attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
		expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		return done
	}
	writes := firstRun(t, "pki-first-run", 0)
	for nth := 1; nth <= writes; nth++ {
		t.Run(fmt.Sprintf("write %d and those after it", nth), func(t *testing.T) {
			t.Parallel()
			firstRun(t, fmt.Sprintf("pki-first-run-%d", nth), nth)
		})
	}
}

func writeGeneration(t *testing.T, cp *lodiav1alpha1.ControlPlane, g int, bundle []*x509.Certificate, signer func(role string) *certs.Certificate, issued time.Time) {
	t.Helper()
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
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
