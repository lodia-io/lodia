// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	// The tenant's administrator can make an answer as long as they like.
	MaxResponseBytes = 8 << 20

	// net/http reads up to 10 MiB of status line and headers otherwise. A
	// kube-apiserver's are under 512 bytes (envtest, 1.35.0).
	MaxResponseHeaderBytes = 64 << 10

	// Every pass of a tenant at rest uses this one again.
	IdleConnections = 1
)

var ErrResponseTooLong = fmt.Errorf("the response is longer than maxResponseBytes, %d bytes", MaxResponseBytes)

func capResponses(next http.RoundTripper, connections int, timeout time.Duration) http.RoundTripper {
	// The transport is this client's alone: client-go shares none of a config that
	// sets a proxy
	// (https://github.com/kubernetes/client-go/blob/v0.37.4/transport/cache.go#L259-L262).
	if transport, ok := next.(*http.Transport); ok {
		transport.MaxResponseHeaderBytes = MaxResponseHeaderBytes
		transport.MaxConnsPerHost = connections
		transport.MaxIdleConnsPerHost = IdleConnections
		transport.TLSHandshakeTimeout = timeout
	}
	return cappedTransport{next}
}

type (
	cappedTransport struct{ next http.RoundTripper }
	// cutKey is the key of a *bool that says whether the body was cut: client-go
	// puts the status error of an answer outside 2xx in the place of the read's.
	cutKey struct{}
)

func (c cappedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	resp, err := c.next.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	cut, _ := req.Context().Value(cutKey{}).(*bool)
	resp.Body = cappedBody{http.MaxBytesReader(nil, resp.Body, MaxResponseBytes), cut, cancel}
	return resp, nil
}

// WrappedRoundTripper is for utilnet.CloseIdleConnectionsFor.
func (c cappedTransport) WrappedRoundTripper() http.RoundTripper { return c.next }

type cappedBody struct {
	io.ReadCloser
	cut    *bool
	cancel context.CancelFunc
}

func (b cappedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if tooLong := new(http.MaxBytesError); errors.As(err, &tooLong) {
		err = ErrResponseTooLong
		if b.cut != nil {
			*b.cut = true
		}
	}
	return n, err
}

func (b cappedBody) Close() error {
	// Before the close, where net/http would drain a body not read to its end, to
	// use the connection again. One read to its end has given it back already.
	b.cancel()
	return b.ReadCloser.Close()
}
