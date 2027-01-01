// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package tunnel

import (
	"crypto/tls"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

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
			for range 4 * unread / (500 * time.Millisecond) {
				if _, err := io.CopyN(io.Discard, c, 256<<10); err != nil {
					t.Fatalf("the client that reads on is cut off: %v", err)
				}
				time.Sleep(500 * time.Millisecond)
			}
		}, false},
		"nothing waits for it": {echo, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			time.Sleep(4 * unread)
			if err := roundTrip(c); err != nil {
				t.Errorf("the client that was sent nothing is cut off: %v", err)
			}
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			ended := make(chan struct{})
			upstream := startPlainUpstream(t, func(c *net.TCPConn) {
				defer close(ended)
				tc.upstream(c)
			})
			f := startServer(t, func(s *Server) { s.Upstream, s.UnreadTimeout = upstream.addr, unread })
			client, err := dialTLS(t, f.Listen, f.config())
			if err != nil {
				t.Fatal(err)
			}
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
			if log := f.logs.String(); strings.Count(log, "session failed") != 1 || !strings.Contains(log, client.LocalAddr().String()) || !strings.Contains(log, "connection timed out") {
				t.Errorf("serve logs %q, want one line that names the client and says that the connection timed out", log)
			}
		})
	}
}
