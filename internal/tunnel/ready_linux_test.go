// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"testing"
	"time"
)

func TestTwoProxiesOnOneAddressEachAnswerTheReadyQuestionByTheirOwnUpstream(t *testing.T) {
	const asks = 20
	ca := newCA(t, "cluster")
	working := startCheckedProxy(t, startAPIServer(t, issue(t, ca, advertiseProfile, time.Now())).addr, caFiles(t, ca), nil)
	broken := startCheckedProxy(t, freeAddr(t), caFiles(t, ca), func(p *Proxy) { p.Listen = working.Listen })
	if broken.Listen != working.Listen {
		t.Fatalf("the second proxy listens on %s, want the first's %s", broken.Listen, working.Listen)
	}
	for i := range asks {
		if err := Ready(context.Background(), working.Socket); err != nil {
			t.Fatalf("ask %d of the proxy with a working upstream: %v", i+1, err)
		}
		if err := Ready(context.Background(), broken.Socket); err == nil {
			t.Fatalf("ask %d of the proxy without an upstream answered ready", i+1)
		}
	}
}
