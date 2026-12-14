// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !race

package health

import (
	"testing"

	"go.lodia.io/lodia/internal/tenantclient"
)

const mostHeapOfAWorker = 30 << 20

func TestNoAnswerOfATenantHoldsMoreThan30MiBOfHeapForAWorker(t *testing.T) {
	for _, c := range amplifiers(tenantclient.MaxResponseBytes) {
		t.Run(c.name, func(t *testing.T) {
			r, tenant := tenantOverTLS(t, answering(c))
			var outcome string
			peaks := measureLiveHeap(func() { outcome = c.read(t.Context(), tenant, r) })
			t.Logf("a response of %d bytes: heap in use %.1f MiB, live heap %.1f MiB", len(c.body), mib(peaks.inUse), mib(peaks.live))
			if outcome != c.want {
				t.Errorf("the read says %q, want %q", outcome, c.want)
			}
			if peaks.inUse > mostHeapOfAWorker {
				t.Errorf("the read held %.1f MiB of heap in use, more than the %.0f MiB that docs/operate/sizing.md adds for each worker", mib(peaks.inUse), mib(mostHeapOfAWorker))
			}
		})
	}
}
