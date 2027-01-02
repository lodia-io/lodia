// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package storetest

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
)

// Pipes is a listener in memory for a test in a bubble of testing/synctest, whose clock stands still while a socket is read.
// Its connections buffer nothing.
type Pipes struct {
	dialed chan net.Conn
	closed chan struct{}
	end    func()
}

func NewPipes() *Pipes {
	closed := make(chan struct{})
	return &Pipes{dialed: make(chan net.Conn), closed: closed, end: sync.OnceFunc(func() { close(closed) })}
}

// Dial connects to whoever accepts, whatever the address.
func (p *Pipes) Dial(context.Context, string, string) (net.Conn, error) {
	ours, theirs := net.Pipe()
	select {
	case p.dialed <- theirs:
		return ours, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}

func (p *Pipes) Accept() (net.Conn, error) {
	select {
	case c := <-p.dialed:
		return c, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}

func (p *Pipes) Close() error {
	p.end()
	return nil
}

func (p *Pipes) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

// Unstarted is httptest.NewUnstartedServer behind pipes, or behind a socket where there are none.
func Unstarted(h http.Handler, p *Pipes) *httptest.Server {
	server := httptest.NewUnstartedServer(h)
	if p != nil {
		_ = server.Listener.Close()
		server.Listener = p
	}
	return server
}
