// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestAComponentCredentialIsNamedAfterItsControlPlaneAndComponent(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const refused = "the name is the ControlPlane's name, a dot and the component's name, a DNS label"
	for _, c := range []struct{ name, want string }{
		{"prod.ccm", ""},
		{"prod-2.ccm", ""},
		{strings.Repeat("a", 32) + "." + strings.Repeat("b", 63), ""},
		{"prod-ccm", refused},
		{"ccm", refused},
		{"prod.", refused},
		{"prod.a.b", refused},
		{"2prod.ccm", refused},
		{strings.Repeat("a", 33) + ".ccm", refused},
		{"prod." + strings.Repeat("c", 64), refused},
	} {
		t.Run(c.name, func(t *testing.T) {
			expect(t, k8s.Create(context.Background(), example(t, "componentcredential.yaml", c.name), client.DryRunAll), c.want)
		})
	}
}
