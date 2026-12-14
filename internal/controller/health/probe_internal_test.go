// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/tenantclient"
)

func TestEveryProbeTransportCutsAHeadAtTheBoundOfTheTenantClients(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	r := &Reconciler{Timeout: 5 * time.Second}
	p := r.prober(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
	for name, client := range map[string]*http.Client{"direct": p.direct, "through the tunnel": r.throughTunnel(&prober{roots: p.roots, client: &server.TLS.Certificates[0]}, lodiav1alpha1.HostPort{Host: "tunnel.example.com", Port: 443})} {
		if got := client.Transport.(*http.Transport).MaxResponseHeaderBytes; got != tenantclient.MaxResponseHeaderBytes {
			t.Errorf("the probe %s reads a head of up to %d bytes, want %d", name, got, tenantclient.MaxResponseHeaderBytes)
		}
	}
}
