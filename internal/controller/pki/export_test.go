// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const CopyWaits = copyWaits

func (m *Memory) LeavesOut(obj client.Object, listed bool) bool {
	cp, name := m.inputs.ControlPlane, obj.GetName()
	switch o := obj.(type) {
	case *corev1.Secret, *metav1.PartialObjectMetadata:
		if _, ok := (&tenant{cp: cp}).reserved(name); !ok {
			return !listed && name != lodiav1alpha1.BackupEncryptionConfigSecretName(cp.Spec.RestoreFrom.BackupRef.Name)
		}
		if o.GetLabels()[lodiav1alpha1.ControlPlaneLabel] != cp.Name {
			return false
		}
		if _, whole := o.(*corev1.Secret); whole {
			return m.inputs.Secrets[name] != versionOf(o)
		}
		return m.inputs.Secrets[name] == (version{})
	case *lodiav1alpha1.CredentialRotation:
		return !listed && m.inputs.Rotations[name].UID != o.UID
	case *lodiav1alpha1.Backup:
		return m.inputs.Backup != versionOf(o)
	case *admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding:
		return false
	}
	return true
}
