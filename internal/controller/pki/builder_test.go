// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"maps"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

func startBuilder(t *testing.T, cp *lodiav1alpha1.ControlPlane, r *pki.Part) {
	t.Helper()
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	options.NewInformer = testenv.Within(cp.Namespace)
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
	recorded, err := testenv.Records(mgr, operator.Served{})
	if err != nil {
		t.Fatal(err)
	}
	b := buildertest.Builder(nil, nil, "lodia-test")
	b.Record, b.Client, b.Reader = recorded()
	b.PKI, b.Parts.GatewayAPI = r, false
	if err := b.SetupWithManager(mgr, 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

func waitForCertificates(t *testing.T, cp *lodiav1alpha1.ControlPlane, reason string) {
	t.Helper()
	waitFor(t, 30*time.Second, func() bool {
		c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
		return c != nil && c.Reason == reason
	})
}

func TestTheEndpointsCertificatesWaitForTheLoadBalancers(t *testing.T) {
	cp := discoveredControlPlane(t, "pki-builder")
	startBuilder(t, cp, newReconciler(time.Hour))
	waitForCertificates(t, cp, lodiav1alpha1.ReasonWaitingForEndpoint)
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-apiserver-serving", "dev-konnectivity-server"} {
		if secrets[name] != nil {
			t.Errorf("%s issued before the endpoint is known", name)
		}
	}
	for _, name := range []string{"dev-cakey-cluster", "dev-kubelet-signer", "dev-lodia-kubeconfig", "dev-sa-keys", "dev-etcd-server-1"} {
		if secrets[name] == nil {
			t.Errorf("%s not issued while waiting for the endpoint", name)
		}
	}

	for _, name := range []string{"dev-kube-apiserver", "dev-konnectivity"} {
		testenv.Eventually(t, func() error {
			svc := &corev1.Service{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, svc); err != nil {
				return err
			}
			svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: endpointHost, IPMode: new(corev1.LoadBalancerIPModeVIP)}}
			return k8s.Status().Update(t.Context(), svc)
		})
	}
	waitForCertificates(t, cp, lodiav1alpha1.ReasonIssued)
	fresh := freshControlPlane(t, cp)
	ready := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if ready.Status != metav1.ConditionTrue || ready.ObservedGeneration != fresh.Generation {
		t.Errorf("CertificatesReady is %s at generation %d, want True at %d", ready.Status, ready.ObservedGeneration, fresh.Generation)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionTrue, lodiav1alpha1.ReasonValid)
	trusted := func(previous *x509.Certificate) func() bool {
		return func() bool {
			secrets := secretsOf(t, cp)
			if secrets["dev-cakey-kubeconfig-requests"] == nil || secrets["dev-client-ca"] == nil {
				return false
			}
			stored := parseTLS(t, secrets["dev-cakey-kubeconfig-requests"]).Cert
			bundle, err := certs.ParseCerts(secrets["dev-client-ca"].Data[lodiav1alpha1.CACertKey])
			return err == nil && !stored.Equal(previous) && containsCert(bundle, stored)
		}
	}
	waitFor(t, 30*time.Second, trusted(nil))
	lost := secretsOf(t, cp)["dev-cakey-kubeconfig-requests"]
	if err := k8s.Delete(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, trusted(parseTLS(t, lost).Cert))

	secrets = secretsOf(t, cp)
	rows := secretTable(cp.Name)
	for _, row := range rows {
		s := secrets[row.name]
		if s == nil {
			t.Errorf("%s is missing", row.name)
			continue
		}
		if s.Type != row.typ {
			t.Errorf("%s has type %s, want %s", row.name, s.Type, row.typ)
		}
		want := row.keys
		if row.name == "dev-cakey-kubeconfig-requests" {
			want = []string{"replaced.crt", lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey}
		}
		if keys := slices.Sorted(maps.Keys(s.Data)); !slices.Equal(keys, want) {
			t.Errorf("%s has keys %v, want %v", row.name, keys, want)
		}
		if !slices.ContainsFunc(s.OwnerReferences, func(o metav1.OwnerReference) bool {
			return o.Kind == "ControlPlane" && o.Name == cp.Name && o.UID == cp.UID && o.Controller != nil && *o.Controller
		}) {
			t.Errorf("%s is not owned by the ControlPlane: %+v", row.name, s.OwnerReferences)
		}
		if immutable(s) != row.immutable {
			t.Errorf("%s immutable: %t, want %t", row.name, immutable(s), row.immutable)
		}
	}
	if len(secrets) != len(rows) {
		t.Errorf("%d Secrets, want %d: %v", len(secrets), len(rows), slices.Sorted(maps.Keys(secrets)))
	}
}

func TestASecretPutBackWithItsControllerIsTakenUp(t *testing.T) {
	for i, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("restored %t", restore), func(t *testing.T) {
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
			startBuilder(t, cp, newReconciler(time.Hour))
			waitForCertificates(t, cp, lodiav1alpha1.ReasonIssued)
			if restore {
				restored(t, cp, b)
			}
			settled(t, cp)
			key := secretOf(t, cp, "dev-cakey-cluster")
			deleteSecrets(t, cp, "dev-cakey-cluster", "dev-ca-bundle")
			waitForCertificates(t, cp, lodiav1alpha1.ReasonCAMissing)
			settled(t, cp)
			putBack(t, cp, key)
			waitFor(t, 10*time.Second, func() bool {
				return condition(t, cp, lodiav1alpha1.ConditionCertificatesReady).Reason == lodiav1alpha1.ReasonIssued
			})
		})
	}
}

func TestARestoreGoesOnWhenItsBackupCompletes(t *testing.T) {
	cp := controlPlane(t, "pki-restore-watch-"+strconv.FormatInt(time.Now().UnixNano(), 36), restoring)
	publishEndpoint(t, cp)
	b := newBackup(t, cp.Namespace)
	setReady(t, b, metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying)
	startBuilder(t, cp, newReconciler(time.Hour))
	waitForCertificates(t, cp, lodiav1alpha1.ReasonWaitingForBackup)
	settled(t, cp)
	if secrets := secretsOf(t, cp); len(secrets) != 0 {
		t.Fatalf("a restore wrote %v before its Backup completed", slices.Sorted(maps.Keys(secrets)))
	}
	writeBackupKeys(t, b, controllerOf(b), true, encryptionConfiguration(t, secretboxKey()))
	setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	waitForCertificates(t, cp, lodiav1alpha1.ReasonIssued)
	if secretsOf(t, cp)["dev-etcd-ca-1"] == nil {
		t.Error("the certificates are issued without those of etcd")
	}
	if got := writtenProviders(t, cp)[1:]; !reflect.DeepEqual(got, backupProviders(t, b)) {
		t.Errorf("the configuration holds %+v after its new key, want the Backup's", got)
	}
}

func TestAnObjectCreatedBesideATenantAtRestStartsItsRotation(t *testing.T) {
	cp := controlPlane(t, "driver-watch")
	publishEndpoint(t, cp)
	r := longLived()
	r.SignerPropagation = propagation
	startBuilder(t, cp, r)
	waitForCertificates(t, cp, lodiav1alpha1.ReasonIssued)
	settled(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	waitFor(t, 10*time.Second, func() bool { return secretsOf(t, cp)["dev-cakey-client-next"] != nil })
	if got := uidOn(t, secretOf(t, cp, "dev-cakey-client-next")); got != o.UID {
		t.Errorf("the staged CA names %s, want the object %s", got, o.UID)
	}
}

const overQuota = `not written yet: dev-kubelet-signer-next; apply Secret dev-kubelet-signer-next: secrets "dev-kubelet-signer-next" is forbidden: exceeded quota: secrets, requested: count/secrets=1, `

func TestASecretQuotaHoldsTheStagedSignerUntilItGoes(t *testing.T) {
	cp := discoveredControlPlane(t, "signer-quota")
	publishDiscovered(t, cp, endpointHost)
	r := newReconciler(time.Hour)
	reconcile(t, r, cp)
	due := dueSigner(t, cp)
	before := secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey]
	quota := fillSecretQuota(t, cp)
	r.SignerPropagation = 2 * time.Second
	startBuilder(t, cp, r)

	const moved = "203.0.113.11"
	publishDiscovered(t, cp, moved)
	waitFor(t, 30*time.Second, func() bool {
		c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
		ips := parseTLS(t, secretsOf(t, cp)["dev-apiserver-serving"]).Cert.IPAddresses
		return c != nil && c.Reason == lodiav1alpha1.ReasonIssuing && strings.HasPrefix(c.Message, overQuota) &&
			slices.ContainsFunc(ips, func(ip net.IP) bool { return ip.String() == moved })
	})
	time.Sleep(2 * time.Second)
	secrets := secretsOf(t, cp)
	if !bytes.Equal(secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey], before) || !parseTLS(t, secrets["dev-kubelet-signer"]).Cert.Equal(due) {
		bundle, _ := certs.ParseCerts(secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey])
		t.Fatalf("under the quota the client CA bundle changed to %v or the signer was replaced", subjects(bundle))
	}

	if err := k8s.Delete(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	waitForASlot(t, cp)
	if err := k8s.Patch(t.Context(), freshControlPlane(t, cp), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"example.com/quota":"gone"}}}`))); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, func() bool {
		secrets := secretsOf(t, cp)
		signer := parseTLS(t, secrets["dev-kubelet-signer"]).Cert
		bundle, _ := certs.ParseCerts(secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey])
		c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
		return !signer.Equal(due) && containsCert(bundle, signer) && secrets["dev-kubelet-signer-next"] == nil && c.Reason == lodiav1alpha1.ReasonIssued
	})
	was, err := certs.ParseCerts(before)
	if err != nil {
		t.Fatal(err)
	}
	expectBundle(t, cp, append(was, parseTLS(t, secretsOf(t, cp)["dev-kubelet-signer"]).Cert)...)
}
