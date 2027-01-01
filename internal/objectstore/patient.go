// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"
)

// patience is how long a request of a Handle may move no byte.
var patience = 30 * time.Second

// patient gives up a request, or the body of its answer, whose connection moved no byte for so long.
type patient struct {
	client *http.Client
	bound  time.Duration
}

// newPatient takes HTTP/1.1 alone, where a connection carries one request at a time, so that its bytes are that request's.
func newPatient(client *http.Client, transport *http.Transport) *patient {
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	if transport.TLSClientConfig != nil {
		// A clone of the default transport still offers HTTP/2 here, whatever its Protocols say, and could not speak it.
		transport.TLSClientConfig.NextProtos = nil
	}
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		c, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &countedConn{Conn: c}, nil
	}
	return &patient{client: client, bound: patience}
}

func (p *patient) Do(request *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(request.Context())
	w := &watch{bound: p.bound}
	w.timer = time.AfterFunc(p.bound, func() {
		cancel(&stalled{said: "the store moved no byte for " + p.bound.String(), cause: context.DeadlineExceeded})
	})
	w.resume()
	traced := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(got httptrace.GotConnInfo) { w.follow(got.Conn) }})
	response, err := p.client.Do(request.WithContext(traced)) // #nosec G704 -- the request is the SDK's, to the endpoint of the store.
	w.pause()
	if err != nil {
		defer cancel(nil)
		return nil, err
	}
	response.Body = &patientBody{ReadCloser: response.Body, ctx: ctx, cancel: cancel, watch: w}
	return response, nil
}

// patientBody waits for the store only inside of a Read: between two of them it is the reader who takes its time.
type patientBody struct {
	io.ReadCloser
	ctx    context.Context
	cancel context.CancelCauseFunc
	watch  *watch
}

func (b *patientBody) Read(p []byte) (int, error) {
	b.watch.resume()
	n, err := b.ReadCloser.Read(p)
	b.watch.pause()
	if s, ok := errors.AsType[*stalled](context.Cause(b.ctx)); ok && err != nil && !errors.Is(err, io.EOF) {
		// The transport gives the cause to the first Read alone, and the SDK reads again a body that listingRoot could not
		// (https://github.com/golang/go/blob/go1.27.5/src/net/http/transport.go#L3255-L3276).
		return n, s
	}
	return n, err
}

func (b *patientBody) Close() error {
	defer b.cancel(nil)
	return b.ReadCloser.Close()
}

// watch runs out unless a byte moves while it runs.
type watch struct {
	bound   time.Duration
	mu      sync.Mutex
	timer   *time.Timer
	running bool
}

func (w *watch) resume() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.running = true
	w.timer.Reset(w.bound)
}

func (w *watch) pause() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.running = false
	w.timer.Stop()
}

func (w *watch) moved() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.running {
		w.timer.Reset(w.bound)
	}
}

// follow has the watch see what a connection moves from now on, below its TLS.
func (w *watch) follow(c net.Conn) {
	for {
		layer, ok := c.(*tls.Conn)
		if !ok {
			break
		}
		c = layer.NetConn()
	}
	if counted, ok := c.(*countedConn); ok {
		counted.watch.Store(w)
	}
}

// countedConn tells the watch of the request that it carries of every byte that it moved.
type countedConn struct {
	net.Conn
	watch atomic.Pointer[watch]
}

func (c *countedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.tell(n)
	return n, err
}

func (c *countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.tell(n)
	return n, err
}

func (c *countedConn) tell(n int) {
	if w := c.watch.Load(); w != nil && n > 0 {
		w.moved()
	}
}
