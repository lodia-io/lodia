// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"time"
)

func SetBudget(d time.Duration) func() {
	was := budget
	budget = d
	return func() { budget = was }
}

func SetPatience(d time.Duration) func() {
	was := patience
	patience = d
	return func() { patience = was }
}

func SetEnding(d time.Duration) func() {
	was := ending
	ending = d
	return func() { ending = was }
}

func SetLeaving(d time.Duration) func() {
	was := leaving
	leaving = d
	return func() { leaving = was }
}

func (h *Handle) TrustRoots(pool *x509.CertPool) {
	h.store.(*hiding).store.(*s3Store).client.Options().HTTPClient.(*patient).client.Transport.(*http.Transport).TLSClientConfig.RootCAs = pool
}

func (h *Handle) ConnectBy(dial func(ctx context.Context, network, address string) (net.Conn, error)) {
	var client *http.Client
	switch store := h.store.(*hiding).store.(type) {
	case *s3Store:
		client = store.client.Options().HTTPClient.(*patient).client
	case *gcsStore:
		client = store.client.(*patient).client
	}
	transport := client.Transport.(*http.Transport)
	transport.DialContext = dial
	newPatient(client, transport)
}
