// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient_test

import (
	"strings"
	"testing"
	"unsafe"

	"go.lodia.io/lodia/internal/tenantclient"
)

func TestCutReturnsACopyAndHoldsNoneOfTheStringItWasCutFrom(t *testing.T) {
	for _, c := range []struct {
		name string
		s    string
		most int
		want string
	}{
		{"a string past its bound", strings.Repeat("a", 4096), 253, strings.Repeat("a", 254)},
		{"a string within its bound", strings.Repeat("b", 100), 253, strings.Repeat("b", 100)},
	} {
		got := tenantclient.Cut(c.s, c.most)
		if got != c.want {
			t.Errorf("%s: Cut keeps %d bytes, want %d", c.name, len(got), len(c.want))
		}
		if unsafe.StringData(got) == unsafe.StringData(c.s) {
			t.Errorf("%s: Cut returns a slice of the string it was given, which keeps all %d bytes of it in memory", c.name, len(c.s))
		}
	}
}
