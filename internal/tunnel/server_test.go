// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

func TestServerBoundsAreTheDesigns(t *testing.T) {
	s := NewServer(":6444", tunnelHost, "c", "127.0.0.1:6443", ":8135", nil)
	if s.HandshakeTimeout != 10*time.Second || s.MaxSessions != 10_000 || s.DialTimeout != 2*time.Second || s.HealthTimeout != 5*time.Second || s.DrainTimeout != 30*time.Second || s.UnreadTimeout != time.Minute {
		t.Fatalf("handshake %s, sessions %d, dial %s, health %s, drain %s, unread %s", s.HandshakeTimeout, s.MaxSessions, s.DialTimeout, s.HealthTimeout, s.DrainTimeout, s.UnreadTimeout)
	}
}

func TestServeSplicesASessionOfAClientWithoutACertificate(t *testing.T) {
	f := startServer(t, nil)
	c, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(c); err != nil {
		t.Fatal(err)
	}
	if state := c.ConnectionState(); state.Version != tls.VersionTLS13 {
		t.Fatalf("negotiated %x, want TLS 1.3", state.Version)
	}
}

func TestServeRefuses(t *testing.T) {
	f := startServer(t, nil)

	for _, tc := range []struct {
		name string
		tune func(*tls.Config)
		want string
	}{
		{"an empty server name", func(c *tls.Config) { c.ServerName, c.InsecureSkipVerify = "", true }, "internal error"},
		{"another server name", func(c *tls.Config) { c.ServerName, c.InsecureSkipVerify = "other.lodia.test", true }, "internal error"},
		{"TLS 1.2", func(c *tls.Config) { c.MinVersion, c.MaxVersion = tls.VersionTLS12, tls.VersionTLS12 }, "protocol version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := f.config()
			tc.tune(cfg)
			c, err := dialTLS(t, f.Listen, cfg)
			if err == nil {
				err = roundTrip(c)
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want a refusal with %q", err, tc.want)
			}
			if n := f.upstream.accepted.Load(); n != 0 {
				t.Fatalf("the upstream was dialled %d times", n)
			}
		})
	}

	c, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(c); err != nil {
		t.Fatalf("the server those were refused by: %v", err)
	}
}

type anyKeySessions struct {
	mu    sync.Mutex
	state *tls.ClientSessionState
}

func (s *anyKeySessions) Get(string) (*tls.ClientSessionState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, s.state != nil
}

func (s *anyKeySessions) Put(_ string, state *tls.ClientSessionState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if state != nil {
		s.state = state
	}
}

func TestAResumedSessionCannotChangeItsServerName(t *testing.T) {
	f := startServer(t, nil)
	sessions := &anyKeySessions{}

	cfg := f.config()
	cfg.ClientSessionCache = sessions
	c, err := dialTLS(t, f.Listen, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(c); err != nil {
		t.Fatal(err)
	}

	again, err := dialTLS(t, f.Listen, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !again.ConnectionState().DidResume {
		t.Fatal("the same name did not resume, so this test proves nothing")
	}
	if err := roundTrip(again); err != nil {
		t.Fatal(err)
	}
	dialled := f.upstream.accepted.Load()

	for _, name := range []string{"", "other.lodia.test"} {
		other := f.config()
		other.ClientSessionCache = sessions
		other.ServerName, other.InsecureSkipVerify = name, true
		c, err := dialTLS(t, f.Listen, other)
		if err == nil {
			err = roundTrip(c)
		}
		if err == nil {
			t.Fatalf("a session resumed under the name %q", name)
		}
	}
	if n := f.upstream.accepted.Load(); n != dialled {
		t.Fatalf("the upstream was dialled %d more times", n-dialled)
	}
}

func TestAStalledHandshakeClosesAtItsDeadlineAndNeverDialsTheUpstream(t *testing.T) {
	const deadline = 200 * time.Millisecond
	f := startServer(t, func(s *Server) { s.HandshakeTimeout = deadline })

	for name, stall := range map[string]func(c net.Conn, stop <-chan struct{}){
		"silent": func(net.Conn, <-chan struct{}) {},
		"trickling a ClientHello": func(c net.Conn, stop <-chan struct{}) {
			for _, b := range []byte{0x16, 0x03, 0x01, 0x02, 0x00, 0x01, 0x00} {
				select {
				case <-stop:
					return
				case <-time.After(deadline / 5):
					_, _ = c.Write([]byte{b})
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			c := dialTCP(t, f.Listen)
			stop := make(chan struct{})
			defer close(stop)
			go stall(c, stop)
			requireClosed(t, c)
			if took := time.Since(start); took < deadline {
				t.Fatalf("closed after %s, before its deadline of %s", took, deadline)
			}
			if n := f.upstream.accepted.Load(); n != 0 {
				t.Fatalf("the upstream was dialled %d times", n)
			}
		})
	}
}

func TestTheSessionCapCountsFromTheAcceptOn(t *testing.T) {
	f := startServer(t, func(s *Server) { s.MaxSessions = 2 })
	session, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(session); err != nil {
		t.Fatal(err)
	}
	stalled := dialTCP(t, f.Listen)
	requireOpen(t, stalled)

	requireClosed(t, dialTCP(t, f.Listen))
	if err := roundTrip(session); err != nil {
		t.Fatalf("the session after the refusal: %v", err)
	}
	requireOpen(t, stalled)
	if f.logs.count("sessions at their cap") != 1 {
		t.Fatal("the refusal is not in the log")
	}

	if err := stalled.Close(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the slot to free", func() bool { return f.sessions.Load() == 1 })
	next, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(next); err != nil {
		t.Fatalf("a session after the slot freed: %v", err)
	}
}

func TestAClientThatSendsAMessageOfTLSWithoutEndIsClosed(t *testing.T) {
	f := startServer(t, nil)
	c, err := messageWithoutEnd(t, f.Listen, f.config(), 2*maxWithoutData)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, c); isTimeout(err) {
		t.Error("the connection stayed open")
	}
	eventually(t, "the slot to free", func() bool { return f.sessions.Load() == 0 })
}

func TestASessionOfDataTakesMoreThanOneWithoutData(t *testing.T) {
	f := startServer(t, nil)
	c, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	sent := bytes.Repeat([]byte("data"), maxWithoutData)
	written := make(chan error, 1)
	go func() {
		_, err := c.Write(sent)
		written <- err
	}()
	got := make([]byte, len(sent))
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("of %d bytes sent: %v", len(sent), err)
	}
	if err := <-written; err != nil || !bytes.Equal(got, sent) {
		t.Fatalf("the echo is the same: %v, the write answers %v", bytes.Equal(got, sent), err)
	}
}

func TestWhatAPeerDoesNotReadStaysWithItsSender(t *testing.T) {
	const (
		whole      = 16 << 20
		readFirst  = 8 << 20
		onTheWay   = 2 << 20
		testBuffer = 64 << 10
	)
	for name, answer := range map[string]bool{"an answer": true, "a request": false} {
		t.Run(name, func(t *testing.T) {
			accepted := make(chan *net.TCPConn, 1)
			upstream := startPlainUpstream(t, func(c *net.TCPConn) {
				accepted <- c
				<-t.Context().Done()
			})
			f := startServer(t, func(s *Server) { s.Upstream = upstream.addr })
			client, err := dialTLS(t, f.Listen, f.config())
			if err != nil {
				t.Fatal(err)
			}
			sender, reader := net.Conn(<-accepted), net.Conn(client)
			for _, c := range []*net.TCPConn{sender.(*net.TCPConn), client.NetConn().(*net.TCPConn)} {
				if err := errors.Join(c.SetReadBuffer(testBuffer), c.SetWriteBuffer(testBuffer), c.SetDeadline(time.Now().Add(time.Minute))); err != nil {
					t.Fatal(err)
				}
			}
			if !answer {
				sender, reader = reader, sender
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
			if _, err := io.CopyN(io.Discard, reader, readFirst); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the sender to stand still", func() bool {
				before := sent.Load()
				time.Sleep(500 * time.Millisecond)
				return sent.Load() == before
			})
			unread := sent.Load() - readFirst
			t.Logf("%d KiB are on the way", unread>>10)
			if unread > onTheWay {
				t.Errorf("the sender got rid of %d KiB that nobody reads, want at most %d", unread>>10, onTheWay>>10)
			}
			if n, err := io.CopyN(io.Discard, reader, whole-readFirst); err != nil {
				t.Errorf("the reader that goes on gets %d of the %d bytes that are left: %v", n, whole-readFirst, err)
			}
		})
	}
}

func TestASessionClosesWithoutWaitingForRoomForItsLastAlert(t *testing.T) {
	cluster := newCA(t, "cluster")
	sessions := make(chan *session, 1)
	upstream := startPlainUpstream(t, func(c *net.TCPConn) {
		s := newSession(c, &tls.Config{Certificates: []tls.Certificate{tlsPair(t, serving(t, cluster))}, MinVersion: tls.VersionTLS13}, waitFor)
		if err := s.Handshake(); err != nil {
			t.Error(err)
		}
		sessions <- s
		<-t.Context().Done()
	})
	if _, err := dialTLS(t, upstream.addr, &tls.Config{ServerName: tunnelHost, RootCAs: roots(cluster), MinVersion: tls.VersionTLS13}); err != nil {
		t.Fatal(err)
	}
	s := <-sessions
	for full := false; !full; {
		if err := s.raw.SetWriteDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		_, err := s.raw.TCPConn.Write(make([]byte, answerBuffer))
		if full = isTimeout(err); err != nil && !full {
			t.Fatal(err)
		}
	}
	start := time.Now()
	_ = s.Close()
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %s to close to a client that reads nothing", took)
	}
}

func TestASessionEndsOnceNeitherSideCanGoOn(t *testing.T) {
	const unread = time.Second
	fill := func(c net.Conn) {
		chunk := make([]byte, 16<<10)
		for {
			if _, err := c.Write(chunk); err != nil {
				return
			}
		}
	}
	readsOn := func(t *testing.T, c *tls.Conn) {
		t.Helper()
		if _, err := io.CopyN(io.Discard, c, 4<<20); err != nil {
			t.Errorf("the client is cut off: %v", err)
		}
	}
	for name, tc := range map[string]struct {
		upstream func(*net.TCPConn)
		client   func(*testing.T, *tls.Conn)
		ends     bool
	}{
		"the client reads nothing, and its requests wait, too": {func(c *net.TCPConn) { fill(c) }, func(_ *testing.T, c *tls.Conn) { go fill(c) }, true},
		"the client reads nothing for a while after its request": {func(c *net.TCPConn) {
			go fill(c)
			_, _ = io.Copy(io.Discard, c)
		}, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			if _, err := c.Write([]byte("ping")); err != nil {
				t.Error(err)
			}
			time.Sleep(4 * unread)
			readsOn(t, c)
		}, false},
		"the client reads nothing for a while, and its requests move slowly": {func(c *net.TCPConn) {
			go fill(c)
			for {
				if _, err := io.CopyN(io.Discard, c, 64<<10); err != nil {
					return
				}
				time.Sleep(unread / 10)
			}
		}, func(t *testing.T, c *tls.Conn) {
			t.Helper()
			go fill(c)
			time.Sleep(4 * unread)
			readsOn(t, c)
		}, false},
		"nothing waits": {echo, func(t *testing.T, c *tls.Conn) {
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
			t.Parallel()
			ended := make(chan struct{})
			upstream := startPlainUpstream(t, func(c *net.TCPConn) {
				defer close(ended)
				tc.upstream(c)
			})
			f := startServer(t, func(s *Server) { s.Upstream, s.UnreadTimeout, s.DrainTimeout = upstream.addr, unread, unread })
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
			if log := f.logs.String(); strings.Count(log, "session failed") != 1 || !strings.Contains(log, client.LocalAddr().String()) || !strings.Contains(log, "i/o timeout") {
				t.Errorf("serve logs %q, want one line that names the client and says that the write timed out", log)
			}
		})
	}
}

func TestAnHonestHandshakeHasRoomUnderItsLimit(t *testing.T) {
	const room = 2 << 10
	host := strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("b", 61)
	cluster := newCA(t, "cluster")
	p, err := NewProxy("240.0.0.1:6443", host+":443", true, t.TempDir(), "s", discardLog())
	if err != nil {
		t.Fatal(err)
	}
	p.ca = caSource(t.TempDir(), p.ReloadRetry, discardLog())
	p.ca.current.Store(roots(cluster))
	profile := servingProfile
	profile.DNSNames = []string{host}
	serve := &tls.Config{
		Certificates: []tls.Certificate{tlsPair(t, issue(t, cluster, profile, time.Now()))}, MinVersion: tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
	}
	sent := make(chan int, 1)
	upstream := startPlainUpstream(t, func(c *net.TCPConn) {
		s := newSession(c, serve, waitFor)
		if err := s.Handshake(); err != nil {
			t.Error(err)
		}
		sent <- maxHandshake - s.raw.left
		_, _ = io.Copy(s, s)
	})
	for _, resumed := range []bool{false, true} {
		c, err := dialTLS(t, upstream.addr, p.tlsConfig())
		if err != nil {
			t.Fatal(err)
		}
		state := c.ConnectionState()
		if state.DidResume != resumed || !state.HelloRetryRequest {
			t.Errorf("resumed %v and asked for its hello again %v, want %v and true", state.DidResume, state.HelloRetryRequest, resumed)
		}
		took := <-sent
		t.Logf("with a name of %d, resumed %v, a handshake takes %d bytes", len(host), resumed, took)
		if took > maxHandshake-room {
			t.Errorf("a handshake takes %d bytes, want at least %d of room under %d", took, room, maxHandshake)
		}
		if err := roundTrip(c); err != nil {
			t.Fatal(err)
		}
	}
}

func TestServeReadsOfAHandshakeItsLimitAndNoByteMore(t *testing.T) {
	f := startServer(t, nil)
	for _, tc := range []struct {
		size     int
		answered bool
	}{{maxHandshake, true}, {maxHandshake + 2, false}} {
		c := dialTCP(t, f.Listen)
		if err := c.SetDeadline(time.Now().Add(waitFor)); err != nil {
			t.Fatal(err)
		}
		hello := helloOfBinders(t, tc.size)
		if len(hello) != tc.size {
			t.Fatalf("a hello of %d bytes, want %d", len(hello), tc.size)
		}
		if _, err := c.Write(hello); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(c, make([]byte, 100)); (err == nil) != tc.answered {
			t.Errorf("a hello of %d bytes under a limit of %d is answered with %v, want an answer: %v", tc.size, maxHandshake, err, tc.answered)
		}
	}
}

func TestAMessageWithoutEndIsReadToItsLimitAndNoByteMore(t *testing.T) {
	taken := make(chan int, 1)
	upstream := startPlainUpstream(t, func(c *net.TCPConn) {
		counted, total := &counted{TCPConn: c, left: maxWithoutData}, 0
		for {
			n, err := counted.Read(make([]byte, 2*maxWithoutData))
			total += n
			if err != nil {
				if !errors.Is(err, errWithoutData) {
					t.Errorf("read %d bytes, then %v", total, err)
				}
				taken <- total
				<-t.Context().Done()
				return
			}
		}
	})
	c := dialTCP(t, upstream.addr)
	if _, err := c.Write(make([]byte, maxWithoutData+1)); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if total := <-taken; total != maxWithoutData {
		t.Errorf("read %d bytes, want %d", total, maxWithoutData)
	}
}

func TestAtTheirCapTheHandshakesStayWithinTheMemoryOfServe(t *testing.T) {
	const limit = 48 << 20
	untold := debug.SetMemoryLimit(limit)
	f := newServerFixture(t, nil, newCA(t, "cluster"))
	debug.SetMemoryLimit(untold)
	f.HandshakeTimeout = time.Minute
	writeVolume(t, f.certDir, pairFiles(t, serving(t, f.cluster)))
	f.start(t)
	f.waitHealthy(t)

	const typeApplicationData, ofTheLongestRecord = 23, 0x4100
	announced := []byte{typeApplicationData, 3, 3, ofTheLongestRecord >> 8, ofTheLongestRecord & 0xff}
	hello := helloOfBinders(t, maxHandshake-len(announced))
	before := liveMemory()
	for range f.MaxSessions {
		c := dialTCP(t, f.Listen)
		if err := c.SetDeadline(time.Now().Add(waitFor)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(hello); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(c, make([]byte, 100)); err != nil {
			t.Fatalf("serve does not answer the hello: %v", err)
		}
		if _, err := c.Write(announced); err != nil {
			t.Fatal(err)
		}
	}
	taken, held := liveMemory()-before, f.sessions.Load()
	t.Logf("%d handshakes take %d KiB of the heap each", held, taken/f.MaxSessions>>10)
	if held != f.MaxSessions {
		t.Errorf("%d handshakes are held, want the cap of %d", held, f.MaxSessions)
	}
	if taken > f.MaxSessions*sessionHeap {
		t.Errorf("%d handshakes take %d KiB of the heap each, want at most %d", held, taken/f.MaxSessions>>10, sessionHeap>>10)
	}
}

func helloOfBinders(t *testing.T, size int) []byte {
	t.Helper()
	const (
		typeClientHello, recordTypeHandshake, recordHeader, longestRecord = 1, 22, 5, 16 << 10
		serverName, groups, signatures, preSharedKey, versions, keyShares = 0, 10, 13, 41, 43, 51
	)
	sized := func(b []byte) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(b))), b...) }
	extension := func(kind uint16, data []byte) []byte {
		return append(binary.BigEndian.AppendUint16(nil, kind), sized(data)...)
	}
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	build := func(binders int) []byte {
		identity := append(sized([]byte{1}), 0, 0, 0, 0)
		body := slices.Concat([]byte{3, 3}, make([]byte, 32), []byte{0}, sized([]byte{0x13, 0x01}), []byte{1, 0}, sized(slices.Concat(
			extension(serverName, sized(append([]byte{0}, sized([]byte(tunnelHost))...))),
			extension(versions, []byte{2, 3, 4}),
			extension(groups, sized([]byte{0, byte(tls.X25519)})),
			extension(signatures, sized([]byte{4, 3})),
			extension(keyShares, sized(append([]byte{0, byte(tls.X25519)}, sized(key.PublicKey().Bytes())...))),
			extension(preSharedKey, append(sized(identity), sized(bytes.Repeat([]byte{1, 0}, binders))...)),
		)))
		message := slices.Concat([]byte{typeClientHello, 0}, sized(body))
		var wire []byte
		for part := range slices.Chunk(message, longestRecord) {
			wire = slices.Concat(wire, []byte{recordTypeHandshake, 3, 1}, sized(part))
		}
		return wire
	}
	furtherRecords := size / (recordHeader + longestRecord) * recordHeader
	return build((size - len(build(0)) - furtherRecords) / 2)
}

func TestAtTheirCapTheSessionsStayWithinTheMemoryOfServe(t *testing.T) {
	const limit = 96 << 20
	untold := debug.SetMemoryLimit(limit)
	f := newServerFixture(t, nil, newCA(t, "cluster"))
	debug.SetMemoryLimit(untold)
	f.Upstream = startPlainUpstream(t, func(c *net.TCPConn) { _, _ = c.Read(make([]byte, 1)) }).addr
	writeVolume(t, f.certDir, pairFiles(t, serving(t, f.cluster)))
	f.start(t)
	f.waitHealthy(t)

	before := liveMemory()
	held := int64(0)
	for ; held <= limit/sessionMemory; held++ {
		if _, err := messageWithoutEnd(t, f.Listen, f.config(), maxWithoutData-4<<10); err != nil {
			break
		}
	}
	taken := liveMemory() - before
	t.Logf("%d sessions take %d KiB of the heap each", held, taken/held>>10)
	if held != f.MaxSessions || f.sessions.Load() != held {
		t.Errorf("%d sessions were taken and %d are held, want both at the cap of %d", held, f.sessions.Load(), f.MaxSessions)
	}
	if taken > held*sessionHeap {
		t.Errorf("%d sessions take %d KiB of the heap each, want at most %d", held, taken/held>>10, sessionHeap>>10)
	}
}

func liveMemory() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc + m.StackInuse)
}

func messageWithoutEnd(t *testing.T, addr string, cfg *tls.Config, size int) (*net.TCPConn, error) {
	t.Helper()
	var secrets bytes.Buffer
	cfg.KeyLogWriter = &secrets
	raw := dialTCP(t, addr)
	if err := raw.SetDeadline(time.Now().Add(waitFor)); err != nil {
		return nil, err
	}
	c := tls.Client(raw, cfg)
	if err := c.Handshake(); err != nil {
		return nil, err
	}
	if suite := c.ConnectionState().CipherSuite; suite != tls.TLS_AES_128_GCM_SHA256 {
		t.Fatalf("negotiated %s, whose records this test does not write", tls.CipherSuiteName(suite))
	}
	_, line, _ := strings.Cut(secrets.String(), "CLIENT_TRAFFIC_SECRET_0 ")
	line, _, _ = strings.Cut(line, "\n")
	_, line, _ = strings.Cut(line, " ")
	secret, err := hex.DecodeString(line)
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(expandLabel(t, secret, "key", 16))
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	iv := expandLabel(t, secret, "iv", gcm.NonceSize())
	const typeCertificate, recordTypeHandshake, recordTypeData = 11, 22, 23
	message := make([]byte, size)
	message[0], message[1] = typeCertificate, 4
	for seq := byte(0); len(message) > 0; seq++ {
		part := message[:min(len(message), 16<<10)]
		message = message[len(part):]
		nonce := bytes.Clone(iv)
		nonce[len(nonce)-1] ^= seq
		sealed := len(part) + 1 + gcm.Overhead()
		header := []byte{recordTypeData, 3, 3, byte(sealed >> 8), byte(sealed)}
		_, _ = raw.Write(gcm.Seal(header, nonce, append(bytes.Clone(part), recordTypeHandshake), header))
	}
	return raw, nil
}

func expandLabel(t *testing.T, secret []byte, label string, size int) []byte {
	t.Helper()
	label = "tls13 " + label
	key, err := hkdf.Expand(sha256.New, secret, string([]byte{0, byte(size), byte(len(label))})+label+"\x00", size)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestAFailedUpstreamDialClosesTheSession(t *testing.T) {
	f := startServer(t, func(s *Server) { s.Upstream = refusing })
	c, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	requireClosed(t, c)
	eventually(t, "the slot to free", func() bool { return f.sessions.Load() == 0 })
	if f.logs.count("upstream dial failed") != 1 {
		t.Fatal("the failed dial is not in the log")
	}
}

func TestAResetClientEndsItsSessionAndIsNotLogged(t *testing.T) {
	f := startServer(t, nil)
	raw := dialTCP(t, f.Listen)
	c := tls.Client(raw, f.config())
	if err := roundTrip(c); err != nil {
		t.Fatal(err)
	}
	reset(t, raw)
	eventually(t, "the slot to free", func() bool { return f.sessions.Load() == 0 })
	if n := f.logs.count("session failed"); n != 0 {
		t.Fatalf("the client's reset was logged as a failure:\n%s", f.logs)
	}
}

func TestServeServesANewPairToNewSessionsWhileAnOldOneKeepsWorking(t *testing.T) {
	f := startServer(t, nil)
	old, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(old); err != nil {
		t.Fatal(err)
	}

	renewed := serving(t, f.cluster)
	writeVolume(t, f.certDir, pairFiles(t, renewed))
	eventually(t, "the new pair", func() bool { return serialServed(t, f) == renewed.Cert.SerialNumber.String() })
	if err := roundTrip(old); err != nil {
		t.Fatalf("the old session after the reload: %v", err)
	}
}

func serialServed(t *testing.T, f *serverFixture) string {
	t.Helper()
	c, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	return c.ConnectionState().PeerCertificates[0].SerialNumber.String()
}

func TestServeDoesNotListenUntilItHasLoaded(t *testing.T) {
	cluster := newCA(t, "cluster")
	good := pairFiles(t, serving(t, cluster))

	for name, setUp := range map[string]func(t *testing.T, f *serverFixture){
		"an empty directory": func(*testing.T, *serverFixture) {},
		"a bad pair": func(t *testing.T, f *serverFixture) {
			t.Helper()
			writeVolume(t, f.certDir, map[string][]byte{tlsCertFile: []byte("garbage"), tlsKeyFile: []byte("garbage")})
		},
		"a directory that does not exist yet": func(t *testing.T, f *serverFixture) {
			t.Helper()
			if err := os.RemoveAll(f.certDir); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newServerFixture(t, func(s *Server) { s.ReloadRetry = 20 * time.Millisecond }, cluster)
			setUp(t, f)
			f.start(t)

			eventually(t, "a report in the log", func() bool {
				return f.logs.count("not loaded") >= 2
			})
			if c, err := net.DialTimeout("tcp", f.Listen, time.Second); err == nil {
				_ = c.Close()
				t.Fatal("listening with nothing good loaded")
			}
			if f.healthy() {
				t.Fatal("/healthz answers with no accept loop")
			}

			if err := os.MkdirAll(f.certDir, 0o700); err != nil {
				t.Fatal(err)
			}
			writeVolume(t, f.certDir, good)
			f.waitHealthy(t)
			c, err := dialTLS(t, f.Listen, f.config())
			if err != nil {
				t.Fatal(err)
			}
			if err := roundTrip(c); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestServeReadsAPlainDirectoryToo(t *testing.T) {
	cluster := newCA(t, "cluster")
	f := newServerFixture(t, nil, cluster)
	for name, data := range pairFiles(t, serving(t, cluster)) {
		if err := os.WriteFile(filepath.Join(f.certDir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f.start(t)
	f.waitHealthy(t)
}

func TestServeClosesAtOnceOnItsSignal(t *testing.T) {
	f := startServer(t, nil)
	session, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(session); err != nil {
		t.Fatal(err)
	}
	stalled := dialTCP(t, f.Listen)
	if !f.healthy() {
		t.Fatal("/healthz does not answer while the accept loop runs")
	}

	start := time.Now()
	if err := f.stop(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("took %s to stop", took)
	}
	requireClosed(t, session)
	requireClosed(t, stalled)
	if f.healthy() {
		t.Fatal("/healthz answers after the accept loop stopped")
	}
	if c, err := net.DialTimeout("tcp", f.Listen, time.Second); err == nil {
		_ = c.Close()
		t.Fatal("still listening")
	}
}

func TestHealthClosesAConnectionAtItsTimeout(t *testing.T) {
	f := startServer(t, func(s *Server) { s.HealthTimeout = 200 * time.Millisecond })
	for name, sent := range map[string]string{
		"silent":                "",
		"idle after a request":  "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n",
		"its body never coming": "POST /healthz HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			c := dialTCP(t, f.HealthAddr)
			if _, err := c.Write([]byte(sent)); err != nil {
				t.Fatal(err)
			}
			requireClosedAfterData(t, c)
		})
	}
}

func TestHealthClosesAClientThatDoesNotRead(t *testing.T) {
	f := startServer(t, func(s *Server) { s.HealthTimeout = 200 * time.Millisecond })
	c := dialTCP(t, f.HealthAddr)
	requests := bytes.Repeat([]byte("GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"), 1024)
	for {
		if err := c.SetWriteDeadline(time.Now().Add(100 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(requests); err != nil {
			if isTimeout(err) {
				t.Fatal("/healthz still holds a client that reads nothing")
			}
			return
		}
	}
}

func TestServeStopsBeforeItHasLoaded(t *testing.T) {
	f := newServerFixture(t, nil, newCA(t, "cluster"))
	f.start(t)
	eventually(t, "the first failed load", func() bool { return f.logs.count("not loaded") >= 1 })
	if err := f.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestServeFailsWhenItCannotBind(t *testing.T) {
	for name, tune := range map[string]func(s *Server, taken string){
		"the listener": func(s *Server, taken string) { s.Listen = taken },
		"/healthz":     func(s *Server, taken string) { s.HealthAddr = taken },
	} {
		t.Run(name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			cluster := newCA(t, "cluster")
			f := newServerFixture(t, func(s *Server) { tune(s, ln.Addr().String()) }, cluster)
			writeVolume(t, f.certDir, pairFiles(t, serving(t, cluster)))
			ctx, cancel := context.WithTimeout(context.Background(), waitFor)
			defer cancel()
			var opErr *net.OpError
			if err := f.Run(ctx); !errors.As(err, &opErr) || ctx.Err() != nil {
				t.Fatalf("Run returned %v, context %v, want the bind's error at once", err, ctx.Err())
			}
		})
	}
}

type plainUpstream struct {
	addr     string
	accepted atomic.Int64
}

func startPlainUpstream(t *testing.T, handle func(*net.TCPConn)) *plainUpstream {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	u := &plainUpstream{addr: ln.Addr().String()}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			u.accepted.Add(1)
			go func() {
				defer func() { _ = c.Close() }()
				handle(c.(*net.TCPConn))
			}()
		}
	}()
	return u
}

func echo(c *net.TCPConn) {
	_, _ = io.Copy(c, c)
}

type serverFixture struct {
	*Server
	certDir      string
	cluster      *certs.Certificate
	upstream     *plainUpstream
	logs         *logBuffer
	process      *runner
	pickedListen string
	pickedHealth string
}

func startServer(t *testing.T, tune func(*Server)) *serverFixture {
	t.Helper()
	cluster := newCA(t, "cluster")
	f := newServerFixture(t, tune, cluster)
	writeVolume(t, f.certDir, pairFiles(t, serving(t, cluster)))
	f.start(t)
	f.waitHealthy(t)
	return f
}

func newServerFixture(t *testing.T, tune func(*Server), cluster *certs.Certificate) *serverFixture {
	t.Helper()
	log, logs := newLog(t)
	upstream := startPlainUpstream(t, echo)
	listen, health := freeAddr(t), freeAddr(t)
	s := NewServer(listen, tunnelHost, t.TempDir(), upstream.addr, health, log)
	if tune != nil {
		tune(s)
	}
	return &serverFixture{
		Server: s, certDir: s.CertDir, cluster: cluster, upstream: upstream, logs: logs,
		pickedListen: listen, pickedHealth: health,
	}
}

func (f *serverFixture) start(t *testing.T) {
	t.Helper()
	f.process = startRunner(t, f.Run)
}

func (f *serverFixture) stop() error {
	return f.process.stop()
}

func (f *serverFixture) healthy() bool {
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+f.HealthAddr+"/healthz", http.NoBody)
	if err != nil {
		return false
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode == http.StatusOK
}

func (f *serverFixture) waitHealthy(t *testing.T) {
	t.Helper()
	if err := f.awaitHealthy(t); err != nil {
		t.Fatal(err)
	}
}

func (f *serverFixture) awaitHealthy(t *testing.T) error {
	t.Helper()
	for attempt := 1; !f.process.await(t, "serve's /healthz", f.healthy); attempt++ {
		err := f.process.err
		if attempt == bindAttempts || !f.rebind(t, err) {
			return fmt.Errorf("serve returned before /healthz answered: %w", err)
		}
		f.start(t)
	}
	return nil
}

func (f *serverFixture) rebind(t *testing.T, err error) bool {
	t.Helper()
	switch addr := addrInUse(err); {
	case addr == "":
		return false
	case addr == f.Listen && f.Listen == f.pickedListen:
		f.pickedListen = freeAddr(t)
		f.Listen = f.pickedListen
	case addr == f.HealthAddr && f.HealthAddr == f.pickedHealth:
		f.pickedHealth = freeAddr(t)
		f.HealthAddr = f.pickedHealth
	default:
		return false
	}
	return true
}

func (f *serverFixture) config() *tls.Config {
	return &tls.Config{ServerName: tunnelHost, RootCAs: roots(f.cluster), MinVersion: tls.VersionTLS13}
}

func TestAPanicInAServeSessionEndsOnlyThatSession(t *testing.T) {
	panicking := atomic.Bool{}
	panicking.Store(true)
	f := startServer(t, func(s *Server) {
		s.MaxSessions = 1
		dial := s.dial
		s.dial = func(ctx context.Context) (conn, error) {
			if panicking.Load() {
				panic("boom")
			}
			return dial(ctx)
		}
	})
	c, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	requireClosed(t, c)
	eventually(t, "the panic in the log", func() bool { return f.logs.count("connection panicked") == 1 })
	panicking.Store(false)
	eventually(t, "the session slot to free", func() bool { return f.sessions.Load() == 0 })
	next, err := dialTLS(t, f.Listen, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if err := roundTrip(next); err != nil {
		t.Fatalf("a session after the panic: %v", err)
	}
}
