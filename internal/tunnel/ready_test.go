// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

const apiHost = "api.lodia.test"

var advertiseProfile = certs.Profile{CommonName: "kube-apiserver", IPAddresses: []net.IP{loopbackIP}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}

func noClientCert(c *tls.Config) {
	c.ClientAuth = tls.NoClientCert
}

func startAPIServer(t *testing.T, leaf *certs.Certificate) *tlsUpstream {
	t.Helper()
	return startTLSUpstream(t, leaf, noClientCert)
}

func byName(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort(apiHost, port)
}

func startCheckedProxy(t *testing.T, upstream string, ca map[string][]byte, tune func(*Proxy)) *proxyFixture {
	t.Helper()
	f := newProxyFixture(t, byName(t, upstream), func(p *Proxy) {
		p.CertDir = ""
		p.Resolver = always("127.0.0.1")
		if tune != nil {
			tune(p)
		}
	})
	writeVolume(t, f.caDir, ca)
	f.start(t)
	f.waitReady(t)
	eventually(t, "the CA's first load", func() bool { return f.logs.count("loaded") > 0 })
	eventually(t, "the first lookup", func() bool { return f.addrs.Load() != nil })
	return f
}

func requireNotReady(t *testing.T, socket, cause string) {
	t.Helper()
	err := Ready(context.Background(), socket)
	if err == nil || !strings.Contains(err.Error(), cause) {
		t.Fatalf("the ready question answered %v, want a cause with %q", err, cause)
	}
}

func TestAProxyIsReadyWhileAConnectionThroughItsSpliceCompletesATLSHandshake(t *testing.T) {
	ca := newCA(t, "cluster")
	f := startCheckedProxy(t, startAPIServer(t, issue(t, ca, advertiseProfile, time.Now())).addr, caFiles(t, ca), nil)
	if err := Ready(context.Background(), f.Socket); err != nil {
		t.Fatal(err)
	}
}

func TestAProxyIsReadyWhileAConnectionThroughItsTunnelCompletesATLSHandshake(t *testing.T) {
	apiServer := startAPIServer(t, issue(t, newCA(t, "placeholder"), advertiseProfile, time.Now()))
	f := startTunnelTo(t, apiServer.addr)
	pair := tlsPair(t, issue(t, f.server.cluster, advertiseProfile, time.Now()))
	apiServer.cert.Store(&pair)
	if err := Ready(context.Background(), f.proxy.Socket); err != nil {
		t.Fatal(err)
	}
}

func TestAProxyIsNotReadyAndSaysWhy(t *testing.T) {
	ca, other := newCA(t, "cluster"), newCA(t, "other")
	for _, c := range []struct {
		name     string
		upstream func(t *testing.T) string
		cause    string
	}{
		{"no address answers", func(*testing.T) string { return refusing }, "connection refused"},
		{"the API server's certificate is of another CA", func(t *testing.T) string {
			return startAPIServer(t, issue(t, other, advertiseProfile, time.Now())).addr
		}, "certificate signed by unknown authority"},
		{"the API server's certificate lacks the advertise address", func(t *testing.T) string {
			return startAPIServer(t, issue(t, ca, certs.Profile{
				CommonName: "kube-apiserver", DNSNames: []string{apiHost}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 2)}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}, time.Now())).addr
		}, "not 127.0.0.1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := startCheckedProxy(t, c.upstream(t), caFiles(t, ca), nil)
			requireNotReady(t, f.Socket, c.cause)
		})
	}
}

func TestAProxyWhoseCADoesNotLoadIsNotReady(t *testing.T) {
	ca := newCA(t, "cluster")
	f := startCheckedProxy(t, startAPIServer(t, issue(t, ca, advertiseProfile, time.Now())).addr, map[string][]byte{caCertFile: []byte("garbage")}, nil)
	requireNotReady(t, f.Socket, "no CA has loaded from "+f.caDir)
}

func TestTheCheckTakesASlotOfTheCapAndNoneOfAnAddresss(t *testing.T) {
	for _, c := range []struct {
		name  string
		tune  func(*Proxy)
		ready bool
	}{
		{"at the cap", func(p *Proxy) { p.MaxConns = 1 }, false},
		{"at the cap of the pods' address", func(p *Proxy) { p.MaxPerIP = 1 }, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ca := newCA(t, "cluster")
			f := startCheckedProxy(t, startAPIServer(t, issue(t, ca, advertiseProfile, time.Now())).addr, caFiles(t, ca), c.tune)
			dialTCP(t, f.Listen)
			eventually(t, "the pod's connection to take its slot", func() bool {
				f.limits.mu.Lock()
				defer f.limits.mu.Unlock()
				return f.limits.total == 1
			})
			if c.ready {
				if err := Ready(context.Background(), f.Socket); err != nil {
					t.Fatal(err)
				}
				return
			}
			requireNotReady(t, f.Socket, "cap of 1 connections")
		})
	}
}

func TestEachCheckGivesItsSlotOfTheCapBack(t *testing.T) {
	ca := newCA(t, "cluster")
	f := startCheckedProxy(t, startAPIServer(t, issue(t, ca, advertiseProfile, time.Now())).addr, caFiles(t, ca), func(p *Proxy) { p.MaxConns = 1 })
	for i := range 3 {
		if err := Ready(context.Background(), f.Socket); err != nil {
			t.Fatalf("ask %d: %v", i+1, err)
		}
	}
}

func TestTheLiveQuestionIsAnsweredAtOnceWhileTheUpstreamIsDown(t *testing.T) {
	f := startCheckedProxy(t, refusing, caFiles(t, newCA(t, "cluster")), nil)
	requireNotReady(t, f.Socket, "connection refused")
	start := time.Now()
	if err := Live(context.Background(), f.Socket); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took >= probeTimeout {
		t.Fatalf("the live question took %s", took)
	}
}

func TestTheLiveQuestionIsAnsweredAtOnceWhileACheckWaitsOnTheAPIServer(t *testing.T) {
	upstream := startPlainUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(io.Discard, c) })
	f := startCheckedProxy(t, upstream.addr, caFiles(t, newCA(t, "cluster")), nil)
	ready := make(chan error, 1)
	go func() { ready <- Ready(context.Background(), f.Socket) }()
	eventually(t, "the check to reach the API server", func() bool { return upstream.accepted.Load() == 1 })
	start := time.Now()
	if err := Live(context.Background(), f.Socket); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took >= probeTimeout {
		t.Fatalf("the live question took %s while a check waited", took)
	}
	if err := <-ready; err == nil {
		t.Fatal("the ready question answered yes for an API server that never answers")
	}
}

func TestASocketConnectionThatAsksNothingKnownIsClosedWithinTheSecond(t *testing.T) {
	ca := newCA(t, "cluster")
	f := startCheckedProxy(t, startAPIServer(t, issue(t, ca, advertiseProfile, time.Now())).addr, caFiles(t, ca), nil)
	for name, ask := range map[string][]byte{"nothing": nil, "an unknown byte": {'x'}} {
		t.Run(name, func(t *testing.T) {
			c, err := net.DialTimeout("unix", f.Socket, waitFor)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if _, err := c.Write(ask); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			if err := c.SetReadDeadline(start.Add(waitFor)); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(c)
			if took := time.Since(start); err != nil || len(got) != 0 || took > probeTimeout+500*time.Millisecond {
				t.Fatalf("after %s the socket answered %q, %v, want it closed within %s with no answer", took, got, err, probeTimeout)
			}
		})
	}
}

func TestACheckOfAnAPIServerThatAcceptsAndNeverAnswersEndsWithinItsBound(t *testing.T) {
	eachMode(t, func(t *testing.T, tunnel bool) {
		f := newDialFixture(t, tunnel, live1)
		defer f.net.closeAll()
		want := f.AttemptTimeout
		if tunnel {
			f.net.set(live1, f.answeringAfter(f.DialTimeout-time.Second))
			want += f.DialTimeout - time.Second
		} else {
			f.net.set(live1, f.stalling())
		}
		start := time.Now()
		err := f.check(context.Background())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the check returned %v, want the handshake's deadline", err)
		}
		requireTook(t, time.Since(start), want)
	})
}

func TestTheReadyAnswerOfACheckThatTakesItsWholeBoundIsItsCause(t *testing.T) {
	upstream := startPlainUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(io.Discard, c) })
	f := startCheckedProxy(t, upstream.addr, caFiles(t, newCA(t, "cluster")), func(p *Proxy) {
		p.connect = func(_ context.Context, addr netip.AddrPort) (conn, error) {
			time.Sleep(p.DialTimeout)
			return connectTCP(context.Background(), addr)
		}
	})
	requireNotReady(t, f.Socket, "the API server's TLS handshake for 127.0.0.1: "+context.DeadlineExceeded.Error())
}

func TestTheReadyAnswerOfALongCauseIsItsFirstMaxAnswerBytes(t *testing.T) {
	f := startCheckedProxy(t, refusing, caFiles(t, newCA(t, "cluster")), func(p *Proxy) {
		p.Resolver = always(slices.Repeat([]string{"127.0.0.1"}, 40)...)
	})
	cause := f.check(context.Background()).Error()
	err := Ready(context.Background(), f.Socket)
	if err == nil || len(cause) <= maxAnswer || err.Error() != cause[:maxAnswer] {
		t.Fatalf("for a cause of %d bytes the ready question answered %v, want its first %d", len(cause), err, maxAnswer)
	}
}

type closingSlowly struct{ conn }

func (c closingSlowly) Close() error {
	err := c.conn.Close()
	time.Sleep(time.Millisecond)
	return err
}

func TestACheckFailsAnAddressAsAPodsConnectionDoes(t *testing.T) {
	for name, c := range map[string]struct {
		upstream func(f *dialFixture) func(context.Context) (conn, error)
		fails    bool
	}{
		"given up on an API server that accepts and never answers, on a connection that closes slowly": {func(f *dialFixture) func(context.Context) (conn, error) {
			stalling := f.stalling()
			return func(ctx context.Context) (conn, error) {
				c, err := stalling(ctx)
				return closingSlowly{c}, err
			}
		}, false},
		"ended by the API server before its first byte": {func(f *dialFixture) func(context.Context) (conn, error) {
			return f.net.serving(func(c net.Conn) {
				go func() { _, _ = io.Copy(io.Discard, c) }()
				time.Sleep(time.Second)
				_ = c.Close()
			})
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newDialFixture(t, false, live1, live2)
				defer f.net.closeAll()
				f.net.set(live1, f.answering())
				f.mustDial(t)

				f.net.set(live1, c.upstream(f))
				if err := f.check(context.Background()); err == nil {
					t.Fatal("the check passed against an API server that completes no handshake")
				}
				failed := f.failed.Load() != nil && *f.failed.Load() == live1
				if failed != c.fails || (f.lastAnswered() != live1) != c.fails {
					t.Fatalf("after the check stepping past %v, remembered %v; want live1 failed %t", f.failed.Load(), f.answered.Load(), c.fails)
				}
			})
		})
	}
}
