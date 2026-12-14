// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const otherRevision = "v1.1.0+fedcba9876543210"

func revisionOn(cp *lodiav1alpha1.ControlPlane) string {
	if cp.Status.Target == nil {
		return ""
	}
	return cp.Status.Target.OperatorRevision
}
