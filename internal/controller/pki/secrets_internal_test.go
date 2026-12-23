// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

func TestTheControlledEtcdGenerationIsTheNewestWhateverTheOrder(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "ns", UID: "cp-uid"}}
	cp.APIVersion, cp.Kind = lodiav1alpha1.GroupVersion.String(), "ControlPlane"
	mine := []metav1.OwnerReference{{APIVersion: cp.APIVersion, Kind: cp.Kind, Name: cp.Name, UID: cp.UID, Controller: new(true)}}
	other := []metav1.OwnerReference{{APIVersion: cp.APIVersion, Kind: cp.Kind, Name: cp.Name, UID: "other-uid", Controller: new(true)}}
	now := metav1.NewTime(time.Now())
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	for _, c := range []struct {
		name             string
		newest           metav1.ObjectMeta
		controlled, runs int
	}{
		{"whole", metav1.ObjectMeta{Labels: labels, OwnerReferences: mine}, 12, 12},
		{"without its label", metav1.ObjectMeta{OwnerReferences: mine}, 12, 11},
		{"being deleted", metav1.ObjectMeta{Labels: labels, OwnerReferences: mine, DeletionTimestamp: &now}, 12, 11},
		{"another owner's", metav1.ObjectMeta{Labels: labels, OwnerReferences: other}, 11, 11},
		{"nobody's", metav1.ObjectMeta{Labels: labels}, 11, 11},
	} {
		t.Run(c.name, func(t *testing.T) {
			tn := newTenant(cp, now.Time, "lodia/controlplane")
			for _, g := range []int{2, 9, 11, 12} {
				for _, role := range contract.EtcdCertificateRoles() {
					s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Labels: labels, OwnerReferences: mine}}
					if g == 12 {
						s.ObjectMeta = c.newest
					}
					s.Name, s.Namespace = contract.EtcdCertificateSecretName(cp.Name, role, g), cp.Namespace
					tn.existing[s.Name] = s
				}
			}
			for range 64 {
				if controlled, runs := tn.controlledEtcdGeneration(), tn.completeEtcdGeneration(); controlled != c.controlled || runs != c.runs {
					t.Fatalf("the newest generation is %d by the owner, and %d that an Etcd can take, want %d and %d", controlled, runs, c.controlled, c.runs)
				}
			}
		})
	}
}
