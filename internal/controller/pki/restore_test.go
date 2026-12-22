// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/client-go/tools/events"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

const backupName = "a-1"

var backupKeys = lodiav1alpha1.BackupEncryptionConfigSecretName(backupName)

func restoring(spec *lodiav1alpha1.ControlPlaneSpec) {
	spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: backupName}}
}

func TestARestoreAdoptsNoSecret(t *testing.T) {
	other := types.UID("0b6c1c2e-5d0a-4a43-9a1e-2f1a7d3c9e10")
	configMap := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "restore", UID: other}
	for i, c := range []struct {
		name     string
		labelled bool
		plant    func(cp *lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference
		reason   string
		requeue  time.Duration
	}{
		{"an ownerless CA bundle", true, ownerless("dev-ca-bundle"), lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"an ownerless encryption configuration", false, ownerless("dev-encryption-config"), lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"an ownerless CA key", false, ownerless("dev-cakey-cluster"), lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"an ownerless staged kubelet signer", true, ownerless("dev-kubelet-signer-next"), lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"an ownerless request CA", false, ownerless("dev-cakey-kubeconfig-requests"), lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"an ownerless etcd generation", true, ownerless("dev-etcd-ca-1", "dev-etcd-server-1"), lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"owners but no controller", true, func(*lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference {
			return map[string][]metav1.OwnerReference{"dev-sa-keys": {configMap}}
		}, lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"this ControlPlane as an owner but not the controller", false, func(cp *lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference {
			return map[string][]metav1.OwnerReference{"dev-lodia-kubeconfig": {{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: cp.UID}}}
		}, lodiav1alpha1.ReasonSecretsExist, time.Minute},
		{"a controller of another kind beside an ownerless Secret", true, func(*lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference {
			controller := configMap
			controller.Controller = new(true)
			return map[string][]metav1.OwnerReference{"dev-front-proxy-client": {controller}, "dev-ca-bundle": nil}
		}, lodiav1alpha1.ReasonSecretsControlledElsewhere, time.Minute},
		{"a predecessor's reference", true, func(*lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference {
			return map[string][]metav1.OwnerReference{"dev-apiserver-kubelet-client": {{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: other}}}
		}, lodiav1alpha1.ReasonSecretsControlledElsewhere, 10 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("pki-restore-adopts-%d", i), restoring)
			publishEndpoint(t, cp)
			planted := c.plant(cp)
			for name, owners := range planted {
				s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace, OwnerReferences: owners}, Data: map[string][]byte{"restored": []byte(name)}}
				if c.labelled {
					s.Labels = map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
				}
				if err := k8s.Create(ctx, s); err != nil {
					t.Fatal(err)
				}
			}

			before := namespaceSecrets(t, cp.Namespace)
			result := reconcile(t, r, cp)
			got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
			if got.Status != metav1.ConditionFalse || got.Reason != c.reason {
				t.Fatalf("CertificatesReady is %s %s: %s", got.Status, got.Reason, got.Message)
			}
			if c.reason == lodiav1alpha1.ReasonSecretsExist {
				for name := range planted {
					if !strings.Contains(got.Message, name) {
						t.Errorf("the message %q does not name %s", got.Message, name)
					}
				}
				if !strings.HasSuffix(got.Message, "; nothing is written until they are deleted") {
					t.Errorf("the message %q names a Secret of its own put back, without an etcd generation of its own", got.Message)
				}
			}
			if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
				t.Errorf("a restore wrote Secrets beside the ones it found: %v, then %v", before, after)
			}
			if result.RequeueAfter != c.requeue {
				t.Errorf("requeue after %s, want %s", result.RequeueAfter, c.requeue)
			}

			for name := range planted {
				if err := k8s.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace}}); err != nil {
					t.Fatal(err)
				}
			}
			waiting := namespaceSecrets(t, cp.Namespace)
			reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForBackup)
			if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(waiting, after) {
				t.Errorf("a restore wrote Secrets before its Backup completed: %v, then %v", waiting, after)
			}
			seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			for name := range planted {
				if s := secretsOf(t, cp)[name]; name != "dev-kubelet-signer-next" && (s == nil || !metav1.IsControlledBy(s, cp)) {
					t.Errorf("%s was not written as its own once its Backup completed", name)
				}
			}
		})
	}
}

func ownerless(names ...string) func(*lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference {
	return func(*lodiav1alpha1.ControlPlane) map[string][]metav1.OwnerReference {
		planted := map[string][]metav1.OwnerReference{}
		for _, name := range names {
			planted[name] = nil
		}
		return planted
	}
}

func TestARestoreWaitsForItsBackup(t *testing.T) {
	notItsKeys := backupKeys + " does not exist, or is not Backup " + backupName + "'s"
	quoted := func(reason string) string { return "Backup " + backupName + " is " + reason + ": " + reason }
	failed := func(reason string) string { return quoted(reason) + "; restore another Backup" }
	for i, c := range []struct {
		name    string
		prepare func(t *testing.T, namespace string)
		reason  string
		message string
	}{
		{"no Backup", func(*testing.T, string) {}, lodiav1alpha1.ReasonWaitingForBackup, "no Backup " + backupName},
		{"a Backup that is copying, its keys written", func(t *testing.T, namespace string) {
			b := newBackup(t, namespace)
			setReady(t, b, metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying)
			writeBackupKeys(t, b, controllerOf(b), true, encryptionConfiguration(t, secretboxKey()))
		}, lodiav1alpha1.ReasonWaitingForBackup, quoted(lodiav1alpha1.ReasonCopying)},
		{"a Backup waiting for its source", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
		}, lodiav1alpha1.ReasonWaitingForBackup, quoted(lodiav1alpha1.ReasonWaitingForDatastore)},
		{"a Backup whose source is not created yet", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
		}, lodiav1alpha1.ReasonWaitingForBackup, quoted(lodiav1alpha1.ReasonControlPlaneNotFound)},
		{"a Backup whose source is gone", func(t *testing.T, namespace string) {
			b := newBackup(t, namespace)
			b.Status.StartTime = new(metav1.Now())
			setReady(t, b, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
		}, lodiav1alpha1.ReasonRestoreFailed, failed(lodiav1alpha1.ReasonControlPlaneNotFound)},
		{"a Backup that failed", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonFailed)
		}, lodiav1alpha1.ReasonRestoreFailed, failed(lodiav1alpha1.ReasonFailed)},
		{"a Backup without a store", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore)
		}, lodiav1alpha1.ReasonRestoreFailed, failed(lodiav1alpha1.ReasonNoBackupStore)},
		{"a Backup whose seal is lost", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonSealLost)
		}, lodiav1alpha1.ReasonRestoreFailed, failed(lodiav1alpha1.ReasonSealLost)},
		{"a Backup whose keys another controls", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere)
		}, lodiav1alpha1.ReasonRestoreFailed, failed(lodiav1alpha1.ReasonObjectsControlledElsewhere)},
		{"no keys", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
		}, lodiav1alpha1.ReasonWaitingForBackup, notItsKeys},
		{"the keys of a predecessor of the Backup", func(t *testing.T, namespace string) {
			b := newBackup(t, namespace)
			setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			predecessor := controllerOf(b)
			predecessor.UID = "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30"
			writeBackupKeys(t, b, predecessor, true, encryptionConfiguration(t, secretboxKey()))
		}, lodiav1alpha1.ReasonWaitingForBackup, notItsKeys},
		{"keys without an owner", func(t *testing.T, namespace string) {
			b := newBackup(t, namespace)
			setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			writeBackupKeys(t, b, metav1.OwnerReference{}, true, encryptionConfiguration(t, secretboxKey()))
		}, lodiav1alpha1.ReasonWaitingForBackup, notItsKeys},
		{"mutable keys", func(t *testing.T, namespace string) {
			b := newBackup(t, namespace)
			setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			writeBackupKeys(t, b, controllerOf(b), false, encryptionConfiguration(t, secretboxKey()))
		}, lodiav1alpha1.ReasonWaitingForBackup, notItsKeys},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newReconciler(time.Hour)
			cp := controlPlane(t, fmt.Sprintf("pki-restore-waits-%d", i), restoring)
			publishEndpoint(t, cp)
			c.prepare(t, cp.Namespace)
			before := namespaceSecrets(t, cp.Namespace)
			reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, c.reason)
			if got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady).Message; got != c.message {
				t.Errorf("the message is %q, want %q", got, c.message)
			}
			if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
				t.Errorf("a restore wrote Secrets while it waits for its Backup: %v, then %v", before, after)
			}

			b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			if got := writtenProviders(t, cp)[1:]; !reflect.DeepEqual(got, backupProviders(t, b)) {
				t.Errorf("the configuration holds %+v after its new key, want the Backup's %+v", got, backupProviders(t, b))
			}
		})
	}
}

func TestARestoreIssuesNothingBeforeItsKeys(t *testing.T) {
	for i, c := range []struct {
		name    string
		prepare func(t *testing.T, namespace string)
		message string
	}{
		{"no Backup", func(*testing.T, string) {}, "no Backup " + backupName},
		{"a Backup waiting for its source", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)
		}, "Backup " + backupName + " is WaitingForDatastore: WaitingForDatastore"},
		{"a Backup that is copying", func(t *testing.T, namespace string) {
			setReady(t, newBackup(t, namespace), metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying)
		}, "Backup " + backupName + " is Copying: Copying"},
		{"a Backup without Ready", func(t *testing.T, namespace string) { newBackup(t, namespace) }, "Backup " + backupName + " has no Ready yet"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, fmt.Sprintf("pki-restore-nothing-%d", i), restoring)
			publishEndpoint(t, cp)
			c.prepare(t, cp.Namespace)
			before := namespaceSecrets(t, cp.Namespace)
			reconcile(t, newReconciler(time.Hour), cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForBackup)
			if got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady).Message; got != c.message {
				t.Errorf("CertificatesReady says %q, want %q", got, c.message)
			}
			if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
				t.Errorf("a restore wrote Secrets before it had its Backup's keys: %v, then %v", before, after)
			}
			expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionUnknown, lodiav1alpha1.ReasonWaitingForBackup)
			want := "the restore issues no CA until it has the keys of Backup " + backupName + "; CertificatesReady says why it has none"
			if got := condition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable).Message; got != want {
				t.Errorf("CAValidityAcceptable says %q, want %q", got, want)
			}
		})
	}

	t.Run("a Backup that failed, before the endpoint", func(t *testing.T) {
		cp := controlPlane(t, "pki-restore-nothing-failed", restoring)
		setReady(t, newBackup(t, cp.Namespace), metav1.ConditionFalse, lodiav1alpha1.ReasonFailed)
		recorded := events.NewFakeRecorder(10)
		r := newReconciler(time.Hour)
		r.Events = recorded
		before := namespaceSecrets(t, cp.Namespace)
		reconcile(t, r, cp)
		want := "Backup " + backupName + " is Failed: Failed; restore another Backup"
		if got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonRestoreFailed || got.Message != want {
			t.Fatalf("CertificatesReady is %s %s: %q, want RestoreFailed %q", got.Status, got.Reason, got.Message, want)
		}
		if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
			t.Errorf("a restore of a failed Backup wrote Secrets: %v, then %v", before, after)
		}
		var warned bool
		for len(recorded.Events) > 0 {
			if event := <-recorded.Events; event == "Warning "+lodiav1alpha1.ReasonRestoreFailed+" "+want {
				warned = true
			}
		}
		if !warned {
			t.Error("no Warning event for the failed restore")
		}
	})

	t.Run("keys that cannot be read", func(t *testing.T) {
		cp := controlPlane(t, "pki-restore-nothing-unreadable", restoring)
		publishEndpoint(t, cp)
		seal(t, cp.Namespace, []byte("not an encryption configuration"))
		before := namespaceSecrets(t, cp.Namespace)
		reconcile(t, newReconciler(time.Hour), cp)
		want := backupKeys + ", the keys of Backup " + backupName + ", cannot be read, and nothing writes them again; restore another Backup"
		if got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); got.Reason != lodiav1alpha1.ReasonRestoreFailed || got.Message != want {
			t.Fatalf("CertificatesReady is %s: %q, want RestoreFailed %q", got.Reason, got.Message, want)
		}
		if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
			t.Errorf("a restore whose Backup's keys cannot be read wrote Secrets: %v, then %v", before, after)
		}
	})

	t.Run("the Backup completed", func(t *testing.T) {
		cp := controlPlane(t, "pki-restore-nothing-completed", restoring)
		publishEndpoint(t, cp)
		r := newReconciler(time.Hour)
		reconcileOnce(t, r, cp)
		seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
		reconcileOnce(t, r, cp)
		if got, want := len(secretsOf(t, cp)), len(secretTable(cp.Name)); got != want {
			t.Errorf("the pass after the Backup completed wrote %d Secrets, want %d", got, want)
		}
		expectGenerations(t, cp, 1)
		expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionTrue, lodiav1alpha1.ReasonValid)
	})

	t.Run("a generation refused in that pass", func(t *testing.T) {
		cp := controlPlane(t, "pki-restore-nothing-refused", restoring)
		publishEndpoint(t, cp)
		seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
		r := newReconciler(time.Hour)
		r.Client = failingApply{Client: controller, secret: "dev-etcd-ca-1"}
		reconcileFails(t, r, cp)
		if secretsOf(t, cp)["dev-encryption-config"] == nil {
			t.Fatal("the configuration was not written beside the refused generation")
		}
		expectGenerations(t, cp)
		expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonIssuing)
		r.Client = controller
		reconcile(t, r, cp)
		expectGenerations(t, cp, 1)
		expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	})

	for _, gone := range []bool{false, true} {
		t.Run(fmt.Sprintf("the configuration lost after the restore, the Backup gone %t", gone), func(t *testing.T) {
			start := time.Now()
			now := clocktesting.NewFakePassiveClock(start)
			r := newReconciler(time.Hour)
			r.Clock = now
			cp := controlPlane(t, fmt.Sprintf("pki-restore-nothing-lost-%t", gone), restoring)
			publishEndpoint(t, cp)
			b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			reconcile(t, r, cp)
			restored(t, cp, b)
			if gone {
				removedByHand(t, b)
			}
			deleteSecrets(t, cp, "dev-encryption-config")
			now.SetTime(start.Add(41 * time.Minute))
			reconcileOnce(t, r, cp)
			want := "missing or unreadable: dev-encryption-config; restore it, PKI never replaces a key it cannot read nor makes one beside an etcd generation" + wayBack(cp)
			if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonSecretUnreadable || c.Message != want {
				t.Errorf("CertificatesReady is %s: %q, want SecretUnreadable %q", c.Reason, c.Message, want)
			}
			if secretsOf(t, cp)["dev-encryption-config"] != nil {
				t.Error("a configuration was written beside the restore's etcd generation")
			}
			expectGenerations(t, cp, 1, 2)
		})
	}
}

func TestABackupsKeysPutBackAreTaken(t *testing.T) {
	for i, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("restored %t", restore), func(t *testing.T) {
			ctx := t.Context()
			r := newReconciler(time.Hour)
			cp := lostCATenant(t, fmt.Sprintf("pki-backup-keys-back-%d", i), false, restore, r)
			own := secretOf(t, cp, "dev-encryption-config")
			b := &lodiav1alpha1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "self-1", Namespace: cp.Namespace}, Spec: lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}}}
			if err := k8s.Create(ctx, b); err != nil {
				t.Fatal(err)
			}
			setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			keys := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.BackupEncryptionConfigSecretName(b.Name), Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
					OwnerReferences: []metav1.OwnerReference{controllerOf(b)}, Finalizers: []string{lodiav1alpha1.RestoreSourceFinalizer}},
				Type:      corev1.SecretTypeOpaque,
				Immutable: new(true),
				Data:      own.Data,
			}
			if err := k8s.Create(ctx, keys); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				err := k8s.Patch(context.Background(), keys, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
				if client.IgnoreNotFound(err) != nil {
					t.Error(err)
				}
			})
			deleteSecrets(t, cp, "dev-encryption-config")

			withOwner := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-encryption-config", Namespace: cp.Namespace, Labels: keys.Labels, OwnerReferences: keys.OwnerReferences}, Type: keys.Type, Immutable: keys.Immutable, Data: keys.Data}
			if err := k8s.Create(ctx, withOwner); err != nil {
				t.Fatal(err)
			}
			reconcileOnce(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonSecretsControlledElsewhere)
			deleteSecrets(t, cp, "dev-encryption-config")

			taken := func(t *testing.T, passes int) {
				t.Helper()
				for range passes {
					reconcileOnce(t, r, cp)
					expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				}
				s := secretOf(t, cp, "dev-encryption-config")
				if !metav1.IsControlledBy(s, cp) || !maps.EqualFunc(s.Data, own.Data, bytes.Equal) {
					t.Error("the configuration from the Backup's keys was not taken as it is")
				}
				if s.DeletionTimestamp != nil || len(s.Finalizers) > 0 || immutable(s) {
					t.Errorf("the configuration put back is being deleted %t, has finalizers %v, immutable %t", s.DeletionTimestamp != nil, s.Finalizers, immutable(s))
				}
			}
			putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-encryption-config", Labels: keys.Labels}, Type: keys.Type, Data: keys.Data})
			taken(t, 1)

			deleteSecrets(t, cp, "dev-encryption-config", keys.Name)
			terminating := &corev1.Secret{}
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(keys), terminating); err != nil || terminating.DeletionTimestamp == nil {
				t.Fatalf("%s is not being deleted: %v", keys.Name, err)
			}
			putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-encryption-config", Labels: terminating.Labels}, Type: terminating.Type, Data: terminating.Data})
			taken(t, 2)
		})
	}
}

func TestARestoreCopiesTheBackupsKeysBehindANewOne(t *testing.T) {
	ctx := t.Context()
	cp := controlPlane(t, "pki-restore-keys", restoring)
	publishEndpoint(t, cp)
	b := seal(t, cp.Namespace, encryptionConfiguration(t, aescbcKey(), secretboxKey(), apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}}))
	want := backupProviders(t, b)

	r := newReconciler(time.Hour)
	r.Client = failingApply{Client: controller, secret: "dev-encryption-config"}
	reconcileFails(t, r, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Reason != lodiav1alpha1.ReasonIssuing || !strings.Contains(c.Message, "dev-encryption-config") {
		t.Fatalf("CertificatesReady is %s while the configuration cannot be written: %s", c.Reason, c.Message)
	}
	if secretsOf(t, cp)["dev-encryption-config"] != nil {
		t.Fatal("the configuration was written although its apply failed")
	}
	r.Client = controller
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	providers := writtenProviders(t, cp)
	if len(providers) != len(want)+1 || providers[0].Secretbox == nil || len(providers[0].Secretbox.Keys) != 1 || !newKeyName.MatchString(providers[0].Secretbox.Keys[0].Name) {
		t.Fatalf("the configuration is %+v, want a new secretbox key first, then the Backup's %+v", providers, want)
	}
	if !reflect.DeepEqual(providers[1:], want) {
		t.Errorf("the configuration holds %+v after its new key, want the Backup's %+v in its order", providers[1:], want)
	}
	if key := providers[0].Secretbox.Keys[0]; key.Name == want[0].AESCBC.Keys[0].Name || key.Name == want[1].Secretbox.Keys[0].Name || key.Secret == want[1].Secretbox.Keys[0].Secret {
		t.Errorf("the new key %s is one of the Backup's", key.Name)
	}

	written := secretOf(t, cp, "dev-encryption-config").Data[lodiav1alpha1.EncryptionConfigKey]
	for _, obj := range []client.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: backupKeys, Namespace: cp.Namespace}},
		&lodiav1alpha1.Backup{ObjectMeta: metav1.ObjectMeta{Name: backupName, Namespace: cp.Namespace}},
	} {
		if err := k8s.Delete(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	restarted := newReconciler(time.Hour)
	restarted.Reader = noBackupKeyReads{apiReader}
	for _, restore := range []bool{false, true} {
		if restore {
			restored(t, cp, b)
			restarted.Client = noBackupReads{controller}
		}
		reconcile(t, restarted, cp)
		expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		if got := secretOf(t, cp, "dev-encryption-config").Data[lodiav1alpha1.EncryptionConfigKey]; !bytes.Equal(got, written) {
			t.Errorf("the configuration changed once the Backup was gone, status.restore set %t:\n%s", restore, got)
		}
	}
}

func TestARestoreWithoutEncryptionHoldsIdentityOnce(t *testing.T) {
	cp := controlPlane(t, "pki-restore-identity", restoring, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{Encryption: &lodiav1alpha1.Encryption{Provider: "identity"}}
	})
	publishEndpoint(t, cp)
	identity := apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}}
	b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey(), identity))
	reconcile(t, newReconciler(time.Hour), cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	want := []apiserverv1.ProviderConfiguration{identity, backupProviders(t, b)[0]}
	if got := writtenProviders(t, cp); !reflect.DeepEqual(got, want) {
		t.Errorf("the configuration is %+v, want identity once, first, then the Backup's secretbox key", got)
	}
}

func TestUnreadableBackupKeysAreNeverReplaced(t *testing.T) {
	cp := controlPlane(t, "pki-restore-unreadable", restoring)
	publishEndpoint(t, cp)
	short := base64.StdEncoding.EncodeToString(make([]byte, 16))
	unreadable := []byte("apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - secretbox:\n      keys:\n      - name: key-1761350400123456789\n        secret: " + short + "\n")
	seal(t, cp.Namespace, unreadable)
	before := namespaceSecrets(t, cp.Namespace)
	reconcile(t, newReconciler(time.Hour), cp)
	want := backupKeys + ", the keys of Backup " + backupName + ", cannot be read, and nothing writes them again; restore another Backup"
	if got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); got.Reason != lodiav1alpha1.ReasonRestoreFailed || got.Message != want {
		t.Fatalf("CertificatesReady is %s: %q, want %s: %q", got.Reason, got.Message, lodiav1alpha1.ReasonRestoreFailed, want)
	}
	if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
		t.Errorf("a restore whose Backup's keys cannot be read wrote: %v, then %v", before, after)
	}
}

func TestARestoreTakesKeysBeingDeleted(t *testing.T) {
	ctx := t.Context()
	cp := controlPlane(t, "pki-restore-keys-deleted", restoring)
	publishEndpoint(t, cp)
	b := seal(t, cp.Namespace, encryptionConfiguration(t, aescbcKey(), secretboxKey()))
	want := backupProviders(t, b)
	keys := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: backupKeys, Namespace: cp.Namespace}}
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":["`+lodiav1alpha1.RestoreSourceFinalizer+`"]}}`))
	if err := k8s.Patch(ctx, keys, patch); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := k8s.Patch(context.Background(), keys, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
			t.Error(err)
		}
	})
	if err := k8s.Delete(ctx, keys); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(keys), keys); err != nil || keys.DeletionTimestamp.IsZero() {
		t.Fatalf("%s is not being deleted: %v", backupKeys, err)
	}
	reconcile(t, newReconciler(time.Hour), cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	if got := writtenProviders(t, cp)[1:]; !reflect.DeepEqual(got, want) {
		t.Errorf("the configuration holds %+v after its new key, want the Backup's %+v", got, want)
	}
}

func TestATransientErrorReadingTheBackupWritesNothing(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-restore-read-fails", restoring)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForBackup)
	first := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	secrets, status := resourceVersions(t, cp)
	for _, down := range []struct {
		name   string
		client client.Client
		reader client.Reader
	}{
		{"the Backup", noBackupReads{controller}, apiReader},
		{"its keys", controller, noBackupKeyReads{apiReader}},
	} {
		r.Client, r.Reader = down.client, down.reader
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil || err.Error() != "the API server is down" {
			t.Errorf("a pass that cannot read %s returned %v, want the read's error", down.name, err)
		}
		if after, afterStatus := resourceVersions(t, cp); !maps.Equal(after, secrets) || afterStatus != status {
			t.Errorf("a pass that cannot read %s wrote", down.name)
		}
	}
	r.Client, r.Reader = controller, apiReader
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)

	removedByHand(t, first)
	seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForBackup)
	secrets, status = resourceVersions(t, cp)
	r.Client = noBackupReads{controller}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil || err.Error() != "the API server is down" {
		t.Errorf("a pass that cannot read the Backup after its keys were copied returned %v, want the read's error", err)
	}
	if after, afterStatus := resourceVersions(t, cp); !maps.Equal(after, secrets) || afterStatus != status {
		t.Error("a pass that cannot read the Backup after its keys were copied wrote")
	}
}

func TestARestoreGoesOnWhenItsBackupCompletes(t *testing.T) {
	cp := controlPlane(t, "pki-restore-watch-"+strconv.FormatInt(time.Now().UnixNano(), 36), restoring)
	publishEndpoint(t, cp)
	b := newBackup(t, cp.Namespace)
	setReady(t, b, metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying)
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
	r := newReconciler(time.Hour)
	recorded, err := testenv.Records(mgr, operator.Served{})
	if err != nil {
		t.Fatal(err)
	}
	r.Record, r.Client, r.Reader = recorded()
	if err := r.SetupWithManager(mgr, 10); err != nil {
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

	waitFor(t, 30*time.Second, func() bool {
		c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
		return c != nil && c.Reason == lodiav1alpha1.ReasonWaitingForBackup
	})
	settled(t, cp)
	if secrets := secretsOf(t, cp); len(secrets) != 0 {
		t.Fatalf("a restore wrote %v before its Backup completed", slices.Sorted(maps.Keys(secrets)))
	}
	writeBackupKeys(t, b, controllerOf(b), true, encryptionConfiguration(t, secretboxKey()))
	setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	waitFor(t, 30*time.Second, func() bool {
		c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
		return c != nil && c.Status == metav1.ConditionTrue && c.Reason == lodiav1alpha1.ReasonIssued && secretsOf(t, cp)["dev-etcd-ca-1"] != nil
	})
	if got := writtenProviders(t, cp)[1:]; !reflect.DeepEqual(got, backupProviders(t, b)) {
		t.Errorf("the configuration holds %+v after its new key, want the Backup's", got)
	}
}

func TestARestoreTakesKeysOnlyFromTheBackupItsStatusNames(t *testing.T) {
	for i, c := range []struct {
		name   string
		copied bool
	}{
		{"no keys copied before the restore completed", false},
		{"the successor's keys copied before the restore completed", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, fmt.Sprintf("pki-restore-successor-%d", i), restoring)
			publishEndpoint(t, cp)
			first := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			removedByHand(t, first)
			r := newReconciler(time.Hour)
			if !c.copied {
				restored(t, cp, first)
				reconcile(t, r, cp)
				if got, want := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady).Message, "Backup "+backupName+" with UID "+string(first.UID)+", which the restore was of, is gone, and its keys with it; restore another Backup"; got != want {
					t.Errorf("without a Backup of its name the message is %q, want %q", got, want)
				}
			}
			second := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			if c.copied {
				reconcile(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				restored(t, cp, first)
			}

			reconcile(t, r, cp)
			says := "Backup " + backupName + " has UID " + string(second.UID) + ", and the restore was of UID " + string(first.UID) + ", whose keys the restored data needs; restore another Backup"
			if c.copied {
				says = "dev-encryption-config holds the keys of Backup " + backupName + " with UID " + string(second.UID) + ", and the restore was of UID " + string(first.UID) + ", whose keys the restored data needs; restore another Backup"
			}
			mismatch := func() {
				t.Helper()
				got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
				if got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonWaitingForBackup || got.Message != says {
					t.Errorf("CertificatesReady is %s %s: %q, want WaitingForBackup %q", got.Status, got.Reason, got.Message, says)
				}
			}
			mismatch()
			if !c.copied {
				if secretsOf(t, cp)["dev-encryption-config"] != nil {
					t.Fatal("the restore got the keys of a Backup its status does not name")
				}
				return
			}
			editEncryption(t, cp, aescbcKey())
			reconcile(t, r, cp)
			if first := writtenProviders(t, cp)[0]; first.Secretbox == nil {
				t.Fatalf("the configuration a hand edit moved was not written again for the spec's provider: %+v", first)
			}
			mismatch()
		})
	}
}

func TestABackupReplacedAfterItsKeysWereCopiedHoldsTheRestoreUntilItsStatusNamesOne(t *testing.T) {
	sealed := func(t *testing.T, namespace string) *lodiav1alpha1.Backup {
		return seal(t, namespace, encryptionConfiguration(t, secretboxKey()))
	}
	at := func(reason string) func(*testing.T, string) *lodiav1alpha1.Backup {
		return func(t *testing.T, namespace string) *lodiav1alpha1.Backup {
			b := newBackup(t, namespace)
			setReady(t, b, metav1.ConditionFalse, reason)
			return b
		}
	}
	ofAnotherMinor := func(t *testing.T, namespace string) *lodiav1alpha1.Backup {
		b := sealed(t, namespace)
		b.Status.KubernetesVersion = "v1.37.4"
		if err := k8s.Status().Update(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		return b
	}
	for i, c := range []struct {
		name      string
		successor func(*testing.T, string) *lodiav1alpha1.Backup
		restores  string
	}{
		{"a sealed successor before the copy", sealed, "successor"},
		{"a sealed successor after the copy and before the cleanup", sealed, ""},
		{"a sealed successor being deleted, held by its finalizer", sealed, "deleted"},
		{"a sealed successor after the cleanup", sealed, "predecessor"},
		{"a failed successor before the copy", at(lodiav1alpha1.ReasonNoBackupStore), ""},
		{"a failed successor after the cleanup", at(lodiav1alpha1.ReasonNoBackupStore), "predecessor"},
		{"a successor never sealed, its source gone", at(lodiav1alpha1.ReasonControlPlaneNotFound), ""},
		{"a sealed successor of another minor", ofAnotherMinor, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, fmt.Sprintf("pki-restore-replaced-%d", i), restoring)
			publishEndpoint(t, cp)
			first := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			copied := backupProviders(t, first)
			r := newReconciler(time.Hour)
			reconcile(t, r, cp)
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			removedByHand(t, first)
			second := c.successor(t, cp.Namespace)
			mismatch := func(when, says string) {
				t.Helper()
				got := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
				if got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonWaitingForBackup || got.Message != says {
					t.Errorf("%s: CertificatesReady is %s %s: %q, want WaitingForBackup %q", when, got.Status, got.Reason, got.Message, says)
				}
			}
			reconcile(t, r, cp)
			wait := "dev-encryption-config holds the keys of Backup " + backupName + " with UID " + string(first.UID) + ", and the Backup of that name now has UID " + string(second.UID) +
				"; PKI checks the Backup's UID and not its keys, and waits while the Backup of that name exists, until status.restore names UID " + string(first.UID) + "; DatastoreReady says how the restore goes"
			mismatch("before status.restore", wait)

			switch c.restores {
			case "successor":
				restored(t, cp, second)
				reconcile(t, r, cp)
				held := "dev-encryption-config holds the keys of Backup " + backupName + " with UID " + string(first.UID) + ", and the restore was of UID " + string(second.UID) + ", whose keys the restored data needs; restore another Backup"
				mismatch("once status.restore names the successor", held)
				for _, gone := range []client.Object{second, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: backupKeys, Namespace: cp.Namespace}}} {
					if err := k8s.Delete(t.Context(), gone); err != nil {
						t.Fatal(err)
					}
				}
				reconcile(t, r, cp)
				mismatch("once the successor the restore was of is deleted", held)
			case "deleted":
				if err := k8s.Patch(t.Context(), second, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":["`+lodiav1alpha1.RestoreSourceFinalizer+`"]}}`))); err != nil {
					t.Fatal(err)
				}
				if err := k8s.Delete(t.Context(), second); err != nil {
					t.Fatal(err)
				}
				if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(second), second); err != nil || second.DeletionTimestamp.IsZero() {
					t.Fatalf("the successor is not being deleted: %v", err)
				}
				reconcile(t, r, cp)
				mismatch("while the successor is being deleted", wait)
				if err := k8s.Patch(t.Context(), second, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
					t.Fatal(err)
				}
				reconcile(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				if freshControlPlane(t, cp).Status.Restore != (lodiav1alpha1.RestoreStatus{}) {
					t.Error("status.restore is set once the successor is gone")
				}
			case "predecessor":
				restored(t, cp, first)
				reconcile(t, r, cp)
				expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			default:
				reconcile(t, r, cp)
				mismatch("while status.restore is unset", wait)
			}
			if got := writtenProviders(t, cp)[1:]; !reflect.DeepEqual(got, copied) {
				t.Errorf("the configuration holds %+v after its new key, want the keys it copied", got)
			}
		})
	}
}

func TestARewriteOfAnUnchangedRestoredConfigurationKeepsItsRecord(t *testing.T) {
	cp := controlPlane(t, "pki-restore-rewritten", restoring)
	publishEndpoint(t, cp)
	b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	r := newReconciler(time.Hour)
	reconcile(t, r, cp)
	s := secretsOf(t, cp)["dev-encryption-config"]
	if err := k8s.Patch(t.Context(), s, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DataHashAnnotation+`":null}}}`)), client.FieldOwner("test/person")); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	s = secretsOf(t, cp)["dev-encryption-config"]
	if s.Annotations[lodiav1alpha1.DataHashAnnotation] == "" {
		t.Fatal("PKI did not write the configuration again")
	}
	if got := s.Labels["lodia.io/backup-uid"]; got != string(b.UID) {
		t.Errorf("the configuration written again records Backup UID %q, want %s", got, b.UID)
	}
}

func TestARestoreKeepsTheKeysOfTheBackupItsStatusNames(t *testing.T) {
	cp := controlPlane(t, "pki-restore-named", restoring)
	publishEndpoint(t, cp)
	b := seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
	r := newReconciler(time.Hour)
	reconcile(t, r, cp)
	restored(t, cp, b)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	if got := writtenProviders(t, cp)[1:]; !reflect.DeepEqual(got, backupProviders(t, b)) {
		t.Errorf("the configuration holds %+v after its new key, want the Backup's", got)
	}
}

func removedByHand(t *testing.T, b *lodiav1alpha1.Backup) {
	t.Helper()
	ctx := t.Context()
	if err := k8s.Patch(ctx, b, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":["`+lodiav1alpha1.RestoreSourceFinalizer+`"]}}`))); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Patch(ctx, b, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: backupKeys, Namespace: b.Namespace}}); err != nil {
		t.Fatal(err)
	}
}

func restored(t *testing.T, cp *lodiav1alpha1.ControlPlane, b *lodiav1alpha1.Backup) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status": map[string]any{"restore": map[string]any{
			"backupRef":      map[string]any{"name": b.Name, "uid": string(b.UID)},
			"sourceRef":      map[string]any{"name": "source", "uid": "5e1f7c3a-0000-4000-8000-000000000001"},
			"completionTime": metav1.Now().UTC().Format(time.RFC3339),
		}},
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/datastore"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func settled(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	secrets, status := resourceVersions(t, cp)
	since := time.Now()
	waitFor(t, 30*time.Second, func() bool {
		after, afterStatus := resourceVersions(t, cp)
		if !maps.Equal(after, secrets) || afterStatus != status {
			secrets, status, since = after, afterStatus, time.Now()
		}
		return time.Since(since) >= 2*time.Second
	})
}

type noBackupReads struct {
	client.Client
}

func (c noBackupReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, backup := obj.(*lodiav1alpha1.Backup); backup {
		return errors.New("the API server is down")
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type noBackupKeyReads struct {
	client.Reader
}

func (r noBackupKeyReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == backupKeys {
		return errors.New("the API server is down")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func newBackup(t *testing.T, namespace string) *lodiav1alpha1.Backup {
	t.Helper()
	b := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: backupName, Namespace: namespace},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "source"}},
	}
	if err := k8s.Create(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	return b
}

func setReady(t *testing.T, b *lodiav1alpha1.Backup, status metav1.ConditionStatus, reason string) {
	t.Helper()
	meta.SetStatusCondition(&b.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: status, Reason: reason, Message: reason, ObservedGeneration: b.Generation})
	if err := k8s.Status().Update(t.Context(), b); err != nil {
		t.Fatal(err)
	}
}

func controllerOf(b *lodiav1alpha1.Backup) metav1.OwnerReference {
	return *metav1.NewControllerRef(b, lodiav1alpha1.GroupVersion.WithKind("Backup"))
}

func writeBackupKeys(t *testing.T, b *lodiav1alpha1.Backup, owner metav1.OwnerReference, immutable bool, configuration []byte) {
	t.Helper()
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: backupKeys, Namespace: b.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: b.Spec.ControlPlaneRef.Name}},
		Type:       corev1.SecretTypeOpaque,
		Immutable:  new(immutable),
		Data:       map[string][]byte{lodiav1alpha1.EncryptionConfigKey: configuration},
	}
	if owner.UID != "" {
		s.OwnerReferences = []metav1.OwnerReference{owner}
	}
	if err := k8s.Create(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func seal(t *testing.T, namespace string, configuration []byte) *lodiav1alpha1.Backup {
	t.Helper()
	b := &lodiav1alpha1.Backup{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: backupName}, b); err != nil {
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		b = newBackup(t, namespace)
	}
	setReady(t, b, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: backupKeys, Namespace: namespace}})
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	writeBackupKeys(t, b, controllerOf(b), true, configuration)
	return b
}

func encryptionConfiguration(t *testing.T, providers ...apiserverv1.ProviderConfiguration) []byte {
	t.Helper()
	out, err := yaml.Marshal(apiserverv1.EncryptionConfiguration{
		TypeMeta:  metav1.TypeMeta{APIVersion: apiserverv1.SchemeGroupVersion.String(), Kind: "EncryptionConfiguration"},
		Resources: []apiserverv1.ResourceConfiguration{{Resources: []string{"secrets"}, Providers: providers}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func randomKey() []apiserverv1.Key {
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	return []apiserverv1.Key{{Name: "key-" + strconv.FormatInt(time.Now().UnixNano(), 10), Secret: base64.StdEncoding.EncodeToString(secret)}}
}

func secretboxKey() apiserverv1.ProviderConfiguration {
	return apiserverv1.ProviderConfiguration{Secretbox: &apiserverv1.SecretboxConfiguration{Keys: randomKey()}}
}

func aescbcKey() apiserverv1.ProviderConfiguration {
	return apiserverv1.ProviderConfiguration{AESCBC: &apiserverv1.AESConfiguration{Keys: randomKey()}}
}

func providersIn(t *testing.T, s *corev1.Secret) []apiserverv1.ProviderConfiguration {
	t.Helper()
	cfg := &apiserverv1.EncryptionConfiguration{}
	if err := yaml.UnmarshalStrict(s.Data[lodiav1alpha1.EncryptionConfigKey], cfg); err != nil {
		t.Fatalf("%s: %v", s.Name, err)
	}
	if len(cfg.Resources) != 1 || !slices.Equal(cfg.Resources[0].Resources, []string{"secrets"}) {
		t.Fatalf("%s holds %+v", s.Name, cfg.Resources)
	}
	return cfg.Resources[0].Providers
}

func writtenProviders(t *testing.T, cp *lodiav1alpha1.ControlPlane) []apiserverv1.ProviderConfiguration {
	t.Helper()
	return providersIn(t, secretOf(t, cp, cp.Name+"-encryption-config"))
}

func backupProviders(t *testing.T, b *lodiav1alpha1.Backup) []apiserverv1.ProviderConfiguration {
	t.Helper()
	s := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: b.Namespace, Name: backupKeys}, s); err != nil {
		t.Fatal(err)
	}
	return providersIn(t, s)
}
