// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestTheLabelsAreTheAPIs(t *testing.T) {
	if ControlPlaneLabel != lodiav1alpha1.ControlPlaneLabel {
		t.Errorf("ControlPlaneLabel is %s, the API's %s", ControlPlaneLabel, lodiav1alpha1.ControlPlaneLabel)
	}
	if ControlPlaneUIDLabel != lodiav1alpha1.ControlPlaneUIDLabel {
		t.Errorf("ControlPlaneUIDLabel is %s, the API's %s", ControlPlaneUIDLabel, lodiav1alpha1.ControlPlaneUIDLabel)
	}
}
