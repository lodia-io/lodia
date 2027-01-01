// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package tunnel

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func dialWithASmallWindow(t *testing.T, addr string, cfg *tls.Config) *tls.Conn {
	t.Helper()
	dialer := &net.Dialer{Timeout: waitFor, Control: func(_, _ string, c syscall.RawConn) error {
		var err error
		ctlErr := c.Control(func(fd uintptr) {
			err = errors.Join(unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_MAXSEG, 1460),
				unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, leftClientBuffer))
		})
		return errors.Join(ctlErr, err)
	}}
	raw, err := dialer.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	c := tls.Client(raw, cfg)
	if err := errors.Join(c.SetDeadline(time.Now().Add(waitFor)), c.Handshake()); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestASessionEndsOnceItsClientTakesNothingForAWhile(t *testing.T) {
	const unread = 2 * time.Second
	fill := func(c net.Conn) {
		chunk := make([]byte, 16<<10)
		for {
			if _, err := c.Write(chunk); err != nil {
				return
			}
		}
	}
	answers := func(c *net.TCPConn) { fill(c) }
	for name, tc := range map[string]struct {
		upstream func(*net.TCPConn)
		client   func(*testing.T, *tls.Conn)
		ends     bool
	}{
		"it asks without end and reads nothing": {answers, func(_ *testing.T, c *tls.Conn) { go fill(c) }, true},
		"it reads more slowly than it is sent": {answers, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			start := time.Now()
			for range 4 * unread / (500 * time.Millisecond) {
				if _, err := io.CopyN(io.Discard, c, 32<<10); err != nil {
					t.Fatalf("the client that reads on is cut off after %s: %v", time.Since(start), err)
				}
				time.Sleep(500 * time.Millisecond)
			}
		}, false},
		"nothing waits for it": {echo, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			for _, quiet := range []time.Duration{0, 4 * unread} {
				time.Sleep(quiet)
				if err := roundTrip(c); err != nil {
					t.Errorf("the client is cut off after %s in which it was sent nothing: %v", quiet, err)
				}
			}
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			ended := make(chan struct{})
			upstream := startPlainUpstream(t, func(c *net.TCPConn) {
				defer close(ended)
				tc.upstream(c)
			})
			f := startServer(t, func(s *Server) { s.Upstream, s.UnreadTimeout, s.DrainTimeout = upstream.addr, unread, unread })
			client := dialWithASmallWindow(t, f.Listen, f.config())
			if err := client.SetDeadline(time.Now().Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			tc.client(t, client)
			if !tc.ends {
				select {
				case <-ended:
					t.Error("the upstream's connection has ended")
				default:
				}
				return
			}
			select {
			case <-ended:
			case <-time.After(waitFor):
				t.Fatal("the upstream still sends to a client that takes nothing")
			}
			eventually(t, "the place to be free", func() bool { return f.sessions.Load() == 0 })
			if log := f.logs.String(); strings.Count(log, "session failed") != 1 || !strings.Contains(log, client.LocalAddr().String()) || !strings.Contains(log, "i/o timeout") {
				t.Errorf("serve logs %q, want one line that names the client and says that the write timed out", log)
			}
		})
	}
}
