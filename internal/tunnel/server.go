// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"go.lodia.io/lodia/internal/volumewatch"
)

const (
	// maxHandshake is more than an honest client sends until its handshake is done, its hello twice included.
	// crypto/tls keeps a hello parsed until then, in up to twenty times its bytes: each binder of one byte becomes a slice
	// (go1.27.5 src/crypto/tls/handshake_messages.go#L659-L666).
	maxHandshake = 8 << 10

	// maxWithoutData is more than one record of data takes of a connection.
	maxWithoutData = 32 << 10

	// The kernel counts a socket's buffers as memory of the container, and lets them grow to megabytes for a client that asks on and does not read.
	// A size that is set holds, and the kernel takes twice as much
	// (https://github.com/torvalds/linux/blob/v6.17/net/core/sock.c#L974-L993).
	requestBuffer = 32 << 10
	answerBuffer  = 64 << 10

	// sessionHeap is more than a session takes at most, in the heap and on its stacks.
	sessionHeap    = 192 << 10
	sessionSockets = 2 * 2 * (requestBuffer + answerBuffer)
	sessionMemory  = sessionHeap + sessionSockets

	lastAlertTimeout = 100 * time.Millisecond
	drainPoll        = 100 * time.Millisecond
)

type Server struct {
	Listen     string
	Hostname   string
	CertDir    string
	Upstream   string
	HealthAddr string
	Log        *slog.Logger

	HandshakeTimeout time.Duration
	MaxSessions      int64
	DialTimeout      time.Duration
	HealthTimeout    time.Duration
	DrainTimeout     time.Duration
	UnreadTimeout    time.Duration
	ReloadRetry      time.Duration

	pair     *source[tls.Certificate]
	sessions atomic.Int64
	conns    sync.WaitGroup
	dial     func(ctx context.Context) (conn, error)

	refuseLog, capLog, dialLog, spliceLog rate.Sometimes
}

func NewServer(listen, hostname, certDir, upstream, healthAddr string, log *slog.Logger) *Server {
	s := &Server{
		Listen: listen, Hostname: hostname, CertDir: certDir, Upstream: upstream, HealthAddr: healthAddr, Log: log,
		HandshakeTimeout: 10 * time.Second,
		// Without a limit to tell Go of, SetMemoryLimit answers with the largest int64.
		MaxSessions:   min(10_000, debug.SetMemoryLimit(-1)/sessionMemory),
		DialTimeout:   2 * time.Second,
		HealthTimeout: 5 * time.Second,
		DrainTimeout:  30 * time.Second,
		UnreadTimeout: time.Minute,
		ReloadRetry:   volumewatch.Retry,

		refuseLog: everyMinute(),
		capLog:    everyMinute(),
		dialLog:   everyMinute(),
		spliceLog: everyMinute(),
	}
	s.dial = s.dialUpstream
	return s
}

// LimitHeap takes off Go's memory limit what the sockets of MaxSessions may hold, which Go does not see and the container's limit counts.
func (s *Server) LimitHeap() {
	if limit := debug.SetMemoryLimit(-1); limit != math.MaxInt64 {
		debug.SetMemoryLimit(limit - s.MaxSessions*sessionSockets)
	}
}

// everyMinute is for a log line that a flood of clients could repeat.
func everyMinute() rate.Sometimes {
	return rate.Sometimes{Interval: time.Minute}
}

// Run closes at once when ctx is done: a native sidecar gets SIGTERM after the API server has exited.
func (s *Server) Run(ctx context.Context) error {
	s.pair = pairSource(s.CertDir, s.ReloadRetry, s.Log)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { s.pair.watch(ctx); return nil })
	g.Go(func() error {
		if !s.pair.wait(ctx) {
			return nil
		}
		return s.serve(ctx)
	})
	return g.Wait()
}

func (s *Server) serve(ctx context.Context) error {
	ln, err := listenTCP(ctx, s.Listen, nil)
	if err != nil {
		return err
	}
	s.Log.InfoContext(ctx, "serving", "listen", ln.Addr().String(), "hostname", s.Hostname, "upstream", s.Upstream)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	health := &http.Server{Addr: s.HealthAddr, Handler: mux, ReadTimeout: s.HealthTimeout, WriteTimeout: s.HealthTimeout}

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return accept(ctx, ln, s.Log, s.admit(ctx)) })
	g.Go(func() error {
		if err := health.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		return health.Close()
	})
	err = g.Wait()
	s.conns.Wait()
	return err
}

func (s *Server) admit(ctx context.Context) func(net.Conn) {
	cfg := s.tlsConfig()
	return func(accepted net.Conn) {
		raw := accepted.(*net.TCPConn)
		if s.sessions.Add(1) > s.MaxSessions {
			s.sessions.Add(-1)
			s.capLog.Do(func() { s.Log.WarnContext(ctx, "sessions at their cap, closing a new one", "cap", s.MaxSessions) })
			_ = raw.Close()
			return
		}
		s.conns.Go(func() {
			defer s.sessions.Add(-1)
			recovered(ctx, s.Log, func() { s.handle(ctx, raw, cfg) })
			s.drain(ctx, raw)
		})
	}
}

// drain keeps an ended session's place until the client's kernel has taken what serve wrote: the kernel here holds the rest as memory of the container.
// For a client that reads nothing it does so for minutes after a close, and a reset drops it
// (https://github.com/torvalds/linux/blob/v6.17/net/ipv4/tcp.c#L3141-L3152).
func (s *Server) drain(ctx context.Context, raw *net.TCPConn) {
	defer func() { _ = raw.Close() }()
	late := time.After(s.DrainTimeout)
	for !drained(raw) {
		select {
		case <-ctx.Done():
			return
		case <-late:
			_ = raw.SetLinger(0)
			return
		case <-time.After(drainPoll):
		}
	}
}

func (s *Server) tlsConfig() *tls.Config {
	return &tls.Config{
		// The name is checked here, since a resumed session skips the choice of a certificate.
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if hello.ServerName != s.Hostname {
				return nil, fmt.Errorf("server name %q is not %s", hello.ServerName, s.Hostname)
			}
			return &tls.Config{
				MinVersion:   tls.VersionTLS13,
				MaxVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{*s.pair.current.Load()},
			}, nil
		},
	}
}

// session ends at a client that sends more than maxHandshake before its handshake is done, or later more than maxWithoutData with no data in it.
// crypto/tls takes up to 256 KiB for one message of its own, also after the handshake and with no deadline (go1.27.5 src/crypto/tls/conn.go#L1093-L1120).
type session struct {
	*tls.Conn
	raw *counted
}

type counted struct {
	*net.TCPConn
	left   int
	unread time.Duration
	asks   atomic.Int64
}

var errWithoutData = errors.New("the client sends too much with no data in it")

func newSession(raw *net.TCPConn, cfg *tls.Config, unread time.Duration) *session {
	c := &counted{TCPConn: raw, left: maxHandshake, unread: unread}
	return &session{Conn: tls.Server(c, cfg), raw: c}
}

func (c *counted) Read(p []byte) (int, error) {
	if c.left == 0 {
		return 0, errWithoutData
	}
	n, err := c.TCPConn.Read(p[:min(len(p), c.left)])
	c.left -= n
	return n, err
}

// Write gives up once the client has not taken p for unread and its requests have waited for as long: then neither side can go on.
// So a Gateway leaves the connection of a client that has left with requests on the way, and nobody else ends it.
// A client that reads slowly keeps its session: what buffers for it on the way can take nothing for minutes.
func (c *counted) Write(p []byte) (int, error) {
	done, since := 0, time.Now()
	for {
		if err := c.SetWriteDeadline(since.Add(c.unread)); err != nil {
			return done, err
		}
		n, err := c.TCPConn.Write(p[done:])
		done += n
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			return done, err
		}
		since = time.Now()
		if asked := c.asks.Load(); asked != 0 {
			since = time.Unix(0, asked)
		}
		if time.Since(since) >= c.unread {
			return done, err
		}
	}
}

// Close ends what is in flight and leaves the socket to drain.
// A Write that goes on after the deadline has to find its side closed.
func (c *counted) Close() error {
	return errors.Join(c.CloseWrite(), c.SetDeadline(time.Unix(1, 0)))
}

type requests struct {
	conn
	since *atomic.Int64
}

func (r requests) Write(p []byte) (int, error) {
	r.since.Store(time.Now().UnixNano())
	defer r.since.Store(0)
	return r.conn.Write(p)
}

func (s *session) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	if n > 0 {
		s.raw.left = maxWithoutData
	}
	return n, err
}

// Close gives the last alert a moment, since splice closes the upstream after it: crypto/tls waits five seconds for room in a full buffer
// (go1.27.5 src/crypto/tls/conn.go#L1470-L1483).
func (s *session) Close() error {
	defer time.AfterFunc(lastAlertTimeout, func() { _ = s.raw.Close() }).Stop()
	return s.Conn.Close()
}

func (s *Server) handle(ctx context.Context, raw *net.TCPConn, cfg *tls.Config) {
	session := newSession(raw, cfg, s.UnreadTimeout)
	defer func() { _ = session.Close() }()

	if err := boundBuffers(raw, requestBuffer, answerBuffer); err != nil {
		s.refuseLog.Do(func() {
			s.Log.WarnContext(ctx, "socket not bounded", "client", session.RemoteAddr().String(), "error", err)
		})
		return
	}
	handshake, cancel := context.WithTimeout(ctx, s.HandshakeTimeout)
	defer cancel()
	if err := session.HandshakeContext(handshake); err != nil {
		s.refuseLog.Do(func() {
			s.Log.WarnContext(ctx, "handshake failed", "client", session.RemoteAddr().String(), "error", err)
		})
		return
	}
	session.raw.left = maxWithoutData

	upstream, err := s.dial(ctx)
	if err != nil {
		s.dialLog.Do(func() { s.Log.WarnContext(ctx, "upstream dial failed", "upstream", s.Upstream, "error", err) })
		return
	}
	if err := splice(ctx, s.Log, session, requests{upstream, &session.raw.asks}); err != nil {
		s.spliceLog.Do(func() {
			s.Log.WarnContext(ctx, "session failed", "client", session.RemoteAddr().String(), "error", err)
		})
	}
}

func (s *Server) dialUpstream(ctx context.Context) (conn, error) {
	ctx, cancel := context.WithTimeout(ctx, s.DialTimeout)
	defer cancel()
	dialed, err := tcpDialer().DialContext(ctx, "tcp", s.Upstream)
	if err != nil {
		return nil, err
	}
	upstream := dialed.(*net.TCPConn)
	if err := boundBuffers(upstream, answerBuffer, requestBuffer); err != nil {
		_ = upstream.Close()
		return nil, err
	}
	return upstream, nil
}

// boundBuffers is not for the proxy: that dials over a long way, where a bound makes a single connection slow.
func boundBuffers(c *net.TCPConn, read, write int) error {
	return errors.Join(c.SetReadBuffer(read), c.SetWriteBuffer(write))
}
