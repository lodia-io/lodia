// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"crypto/x509"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		c := certificatesReady(t, cp)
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
	ready := certificatesReady(t, cp)
	if ready.Status != metav1.ConditionTrue || ready.ObservedGeneration != fresh.Generation {
		t.Errorf("CertificatesReady is %s at generation %d, want True at %d", ready.Status, ready.ObservedGeneration, fresh.Generation)
	}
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
			want = []string{"replaced.crt", "rotation-grace-seconds", "rotation-since", lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey}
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

func hasRun(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	volume := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-dev-etcd-0", Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID)}}}
	volume.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	volume.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	if err := k8s.Create(t.Context(), volume); err != nil {
		t.Fatal(err)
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
			hasRun(t, cp)
			key := secretOf(t, cp, "dev-cakey-cluster")
			deleteSecrets(t, cp, "dev-cakey-cluster", "dev-ca-bundle")
			waitForCertificates(t, cp, lodiav1alpha1.ReasonCAMissing)
			settled(t, cp)
			putBack(t, cp, key)
			waitFor(t, 10*time.Second, func() bool {
				return certificatesReady(t, cp).Reason == lodiav1alpha1.ReasonIssued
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
	waitFor(t, 10*time.Second, func() bool { return slices.Contains(uidsOn(secretOf(t, cp, "dev-cakey-client")), o.UID) })
}

func TestAnObjectThatWaitsForALostKeyGoesOnOnceItSaysReplace(t *testing.T) {
	cp := controlPlane(t, "driver-word")
	publishEndpoint(t, cp)
	startBuilder(t, cp, longLived())
	waitForCertificates(t, cp, lodiav1alpha1.ReasonIssued)
	settled(t, cp)
	hasRun(t, cp)
	deleteSecrets(t, cp, "dev-sa-keys")
	o := newRotation(t, cp, "rotate", 90000, ofServiceAccountKey)
	waitForCertificates(t, cp, lodiav1alpha1.ReasonSecretUnreadable)
	waitFor(t, 10*time.Second, func() bool {
		ready := meta.FindStatusCondition(freshRotation(t, o).Status.Conditions, lodiav1alpha1.ConditionReady)
		return ready != nil && strings.HasPrefix(ready.Message, "Secret dev-sa-keys is lost")
	})
	settled(t, cp)
	_, run := shellFolder(t)
	run(strings.ReplaceAll(pageCommands(t, cp, "runbooks/ca-key.md", "Without a copy"), cp.Name+"-cluster-ca-2026-12", o.Name))
	waitFor(t, 10*time.Second, func() bool {
		s := secretsOf(t, cp)["dev-sa-keys"]
		return s != nil && slices.Contains(uidsOn(s), o.UID)
	})
}
