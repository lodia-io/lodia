// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package ownership says whose an object is (docs/decisions/independent-controllers.md).
package ownership

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// ControlledElsewhere returns the reference by which obj is another owner's, nil where it is cp's or nobody's.
func ControlledElsewhere(obj metav1.Object, cp *lodiav1alpha1.ControlPlane) *metav1.OwnerReference {
	refs := obj.GetOwnerReferences()
	for i := range refs {
		if refs[i].UID != cp.UID && (ptr.Deref(refs[i].Controller, false) || IsControlPlane(refs[i])) {
			return &refs[i]
		}
	}
	return nil
}

// ControlledBy is how a message names an object of another owner's, as kubectl describe does.
func ControlledBy(object string, owner *metav1.OwnerReference) string {
	return fmt.Sprintf("%s is controlled by %s %s (UID %s)", object, owner.Kind, owner.Name, owner.UID)
}

func IsControlPlane(ref metav1.OwnerReference) bool {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	return err == nil && gv.Group == lodiav1alpha1.GroupVersion.Group && ref.Kind == "ControlPlane"
}
