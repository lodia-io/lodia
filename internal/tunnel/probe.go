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

func listenSocket(ctx context.Context, path string) (net.Listener, error) {
	// An emptyDir outlives its container, and a socket left there would crash-loop
	// the next one.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return (&net.ListenConfig{}).Listen(ctx, "unix", path)
}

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

// check does what a pod's connection does, up to the TLS handshake with the API
// server.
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

// checkSide ends its own side before it closes, as a pod that gives up does.
// Else a handshake that check gave up on would count as a failure of the
// upstream.
type checkSide struct {
	*answering
}

func (s checkSide) Close() error {
	s.podEnded.Store(true)
	return s.answering.Close()
}

func Live(ctx context.Context, socket string) error {
	return ask(ctx, socket, askLive, probeTimeout)
}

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
