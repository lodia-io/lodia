// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package tunnel

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestAnAnswerThatNobodyReadsTakesLittleOfAnAPIServerThatSetsNoBuffer(t *testing.T) {
	const (
		whole  = 32 << 20
		little = 1 << 20
	)
	asOnALoopback := func(s *Server) {
		s.dial = func(ctx context.Context) (conn, error) {
			dialed, err := tcpDialer().DialContext(ctx, "tcp", s.Upstream)
			if err != nil {
				return nil, err
			}
			c := dialed.(*net.TCPConn)
			return c, boundBuffers(c, answerBuffer, requestBuffer)
		}
	}
	for name, tc := range map[string]struct {
		tune  func(*Server)
		large bool
	}{
		"as serve dials":                        {tune: func(*Server) {}},
		"by a dial that announces the loopback": {tune: asOnALoopback, large: true},
	} {
		t.Run(name, func(t *testing.T) {
			accepted := make(chan *net.TCPConn, 1)
			upstream := startPlainUpstream(t, func(c *net.TCPConn) {
				accepted <- c
				<-t.Context().Done()
			})
			f := startServer(t, func(s *Server) {
				s.Upstream = upstream.addr
				tc.tune(s)
			})
			client, err := dialTLS(t, f.Listen, f.config())
			if err != nil {
				t.Fatal(err)
			}
			if err := client.NetConn().(*net.TCPConn).SetReadBuffer(requestBuffer); err != nil {
				t.Fatal(err)
			}
			sender := <-accepted
			if err := sender.SetDeadline(time.Now().Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			var sent atomic.Int64
			go func() {
				chunk := make([]byte, 16<<10)
				for sent.Load() < whole {
					if _, err := sender.Write(chunk); err != nil {
						return
					}
					sent.Add(int64(len(chunk)))
				}
			}()
			eventually(t, "the sender to stand still", func() bool {
				before := sent.Load()
				time.Sleep(500 * time.Millisecond)
				return sent.Load() == before
			})
			held := sent.Load()
			t.Logf("a sender that sets no buffer got rid of %d KiB that nobody reads", held>>10)
			if large := held > little; large != tc.large {
				t.Errorf("a sender that sets no buffer got rid of %d KiB that nobody reads, want more than %d: %v", held>>10, little>>10, tc.large)
			}
		})
	}
}

func TestADialThatCannotAnnounceItsSegmentFails(t *testing.T) {
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	raw, err := c.(*net.UDPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if err := announceSegment("", "", raw); !errors.Is(err, unix.ENOPROTOOPT) {
		t.Errorf("a socket that has no segment answers %v, want %v", err, unix.ENOPROTOOPT)
	}
}
