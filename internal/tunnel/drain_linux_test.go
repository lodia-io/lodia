// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package tunnel

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	leftAnswer       = 96 << 10
	leftClientBuffer = 16 << 10
)

type closeSignal struct {
	conn
	closed func()
}

func (c *closeSignal) Close() error {
	defer c.closed()
	return c.conn.Close()
}

func clientLeaves(t *testing.T, client *tls.Conn, _ *net.TCPConn) {
	t.Helper()
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := client.NetConn().(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
}

func upstreamFails(t *testing.T, _ *tls.Conn, upstream *net.TCPConn) {
	t.Helper()
	reset(t, upstream)
}

func endedWithAnAnswerLeft(t *testing.T, timeout time.Duration, end func(*testing.T, *tls.Conn, *net.TCPConn)) (*serverFixture, *tls.Conn) {
	t.Helper()
	upstreams, closed := make(chan *net.TCPConn, 1), make(chan struct{})
	upstream := startPlainUpstream(t, func(c *net.TCPConn) {
		_, _ = c.Read(make([]byte, 1))
		_, _ = c.Write(make([]byte, leftAnswer))
		upstreams <- c
		_, _ = io.Copy(io.Discard, c)
	})
	f := startServer(t, func(s *Server) {
		s.Upstream, s.DrainTimeout = upstream.addr, timeout
		dial := s.dial
		s.dial = func(ctx context.Context) (conn, error) {
			c, err := dial(ctx)
			return &closeSignal{conn: c, closed: sync.OnceFunc(func() { close(closed) })}, err
		}
	})
	dialer := &net.Dialer{Timeout: waitFor, Control: func(_, _ string, c syscall.RawConn) error {
		var err error
		ctlErr := c.Control(func(fd uintptr) { err = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, leftClientBuffer) })
		return errors.Join(ctlErr, err)
	}}
	raw, err := dialer.Dial("tcp", f.Listen)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	client := tls.Client(raw, f.config())
	if _, err := client.Write([]byte("?")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	answered := <-upstreams
	eventually(t, "the kernel to hold what the client does not read", func() bool { return unsent(t, f.Listen) > 0 })
	end(t, client, answered)
	select {
	case <-closed:
	case <-time.After(waitFor):
		t.Fatal("the upstream stayed open")
	}
	return f, client
}

func unsent(t *testing.T, listen string) int {
	t.Helper()
	table, err := os.ReadFile("/proc/net/tcp")
	if err != nil {
		t.Fatal(err)
	}
	port := fmt.Sprintf(":%04X", netip.MustParseAddrPort(listen).Port())
	total := 0
	for line := range strings.Lines(string(table)) {
		fields := strings.Fields(line)
		if len(fields) < 5 || !strings.HasSuffix(fields[1], port) {
			continue
		}
		var queued, received int
		if _, err := fmt.Sscanf(fields[4], "%X:%X", &queued, &received); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		total += queued
	}
	return total
}

func TestAnEndedSessionKeepsItsPlaceUntilItsAnswerIsTaken(t *testing.T) {
	const long, short = time.Minute, 3 * time.Second
	nothing := func(*testing.T, *tls.Conn) {}
	for name, tc := range map[string]struct {
		timeout time.Duration
		end     func(*testing.T, *tls.Conn, *net.TCPConn)
		then    func(*testing.T, *tls.Conn)
	}{
		"the client reads on": {long, clientLeaves, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			if n, err := io.Copy(io.Discard, c); err != nil || n != leftAnswer-1 {
				t.Errorf("the client gets %d of the %d bytes that are left: %v", n, leftAnswer-1, err)
			}
		}},
		"the client resets its side": {long, clientLeaves, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			reset(t, c.NetConn().(*net.TCPConn))
		}},
		"the client reads nothing":                         {short, clientLeaves, nothing},
		"the upstream fails, and the client reads nothing": {short, upstreamFails, nothing},
	} {
		t.Run(name, func(t *testing.T) {
			f, client := endedWithAnAnswerLeft(t, tc.timeout, tc.end)
			time.Sleep(500 * time.Millisecond)
			if held, left := f.sessions.Load(), unsent(t, f.Listen); held != 1 || left == 0 {
				t.Errorf("serve counts %d sessions while the kernel holds %d bytes for the ended one, want one", held, left)
			}
			tc.then(t, client)
			eventually(t, "the place to be free", func() bool { return f.sessions.Load() == 0 })
			if left := unsent(t, f.Listen); left != 0 {
				t.Errorf("the kernel holds %d bytes for a session that serve no longer counts", left)
			}
		})
	}
}

func TestServeEndsOnItsSignalWithoutWaitingForAnEndedSession(t *testing.T) {
	f, _ := endedWithAnAnswerLeft(t, time.Minute, clientLeaves)
	start := time.Now()
	if err := f.stop(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("took %s to stop", took)
	}
}
