// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"
)

const (
	probeTimeout = time.Second
	maxAnswer    = 1024

	askLive  byte = 'l'
	askReady byte = 'r'
	yes           = "k"
)

// listenSocket replaces whatever file is at path: an emptyDir outlives a
// container, and a leftover socket would otherwise crash-loop the next one.
func listenSocket(ctx context.Context, path string) (net.Listener, error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return (&net.ListenConfig{}).Listen(ctx, "unix", path)
}

// answer answers the question a connection to the socket asks with its first
// byte within probeTimeout, and closes a connection that asks none it knows:
// whether the proxy is live at once, and whether it is ready once check ends.
func (p *Proxy) answer(ctx context.Context) func(net.Conn) {
	return func(c net.Conn) {
		go recovered(ctx, p.Log, func() {
			defer func() { _ = c.Close() }()
			_ = c.SetReadDeadline(time.Now().Add(probeTimeout))
			question := make([]byte, 1)
			if _, err := io.ReadFull(c, question); err != nil {
				return
			}
			var err error
			switch question[0] {
			case askLive:
			case askReady:
				err = p.check(ctx)
			default:
				return
			}
			answer := yes
			if err != nil {
				answer = err.Error()
				answer = answer[:min(len(answer), maxAnswer)]
			}
			_ = c.SetWriteDeadline(time.Now().Add(probeTimeout))
			_, _ = io.WriteString(c, answer)
		})
	}
}

// check is a pod's connection without the pod: it dials the upstream as
// forward does, in a slot of MaxConns and of no address's MaxPerIP, and
// completes the TLS handshake a pod's client would with the API server behind
// it, for the listen address's host and against the CA of CADir, within
// AttemptTimeout after the dial.
func (p *Proxy) check(ctx context.Context) error {
	if !p.limits.acquireTotal(p.MaxConns) {
		return fmt.Errorf("the proxy carries its cap of %d connections", p.MaxConns)
	}
	defer p.limits.releaseTotal()
	roots := p.ca.current.Load()
	if roots == nil {
		return fmt.Errorf("no CA has loaded from %s", p.CADir)
	}
	host, _, _ := net.SplitHostPort(p.Listen)
	upstream, err := p.dialUpstream(ctx)
	if err != nil {
		return fmt.Errorf("the upstream %s: %w", net.JoinHostPort(p.host, strconv.Itoa(int(p.port))), err)
	}
	if plain, ok := upstream.(*answering); ok {
		upstream = checkSide{plain}
	}
	defer func() { _ = upstream.Close() }()
	handshake, cancel := context.WithTimeout(ctx, p.AttemptTimeout)
	defer cancel()
	if err := tls.Client(upstream, &tls.Config{ServerName: host, RootCAs: roots, MinVersion: tls.VersionTLS12}).HandshakeContext(handshake); err != nil {
		return fmt.Errorf("the API server's TLS handshake for %s: %w", host, err)
	}
	return nil
}

// checkSide is an upstream without the tunnel as check holds it. A handshake
// that gives up closes it while its read waits, so closing ends check's side
// first, as a pod that gives up ends its own, and that read fails nothing.
type checkSide struct {
	*answering
}

func (s checkSide) Close() error {
	s.podEnded.Store(true)
	return s.answering.Close()
}

// Live reports whether the Proxy behind socket runs its accept loop.
func Live(ctx context.Context, socket string) error {
	return ask(ctx, socket, askLive, probeTimeout)
}

// Ready reports whether a connection through the Proxy behind socket
// completes a TLS handshake with the API server, as a pod's does, and why not
// when it does not; it waits for the check's bounds and probeTimeout.
func Ready(ctx context.Context, socket string) error {
	return ask(ctx, socket, askReady, dialTimeout+attemptTimeout+probeTimeout)
}

func ask(ctx context.Context, socket string, question byte, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	deadline, _ := ctx.Deadline()
	_ = c.SetDeadline(deadline)
	if _, err := c.Write([]byte{question}); err != nil {
		return err
	}
	answer, err := io.ReadAll(c)
	switch {
	case err != nil:
		return err
	case len(answer) == 0:
		return errors.New("the proxy closed the socket without an answer")
	case string(answer) != yes:
		return errors.New(string(answer))
	}
	return nil
}
