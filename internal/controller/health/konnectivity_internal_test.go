// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

type far func(t *testing.T, server net.Conn)

func servingTLS(certificate tls.Certificate) far {
	return func(t *testing.T, server net.Conn) {
		conn := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})
		if conn.HandshakeContext(t.Context()) == nil {
			_, _ = io.Copy(io.Discard, conn)
		}
		_ = server.Close()
	}
}

func closingAfterTheClientHello(_ *testing.T, server net.Conn) {
	_, _ = server.Read(make([]byte, 512))
	_ = server.Close()
}

func silent(_ *testing.T, server net.Conn) {
	_, _ = io.Copy(io.Discard, server)
}

func answeringHTTP(_ *testing.T, server net.Conn) {
	go func() { _, _ = io.Copy(io.Discard, server) }()
	_, _ = server.Write([]byte("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n"))
}

type resetConn struct{ net.Conn }

func (resetConn) Read([]byte) (int, error) {
	return 0, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
}

type konnectivityPath struct {
	mu    sync.Mutex
	dials []time.Duration
	start time.Time
	ends  []string
	far   map[string]far
}

func (k *konnectivityPath) dial(t *testing.T) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		k.mu.Lock()
		k.dials = append(k.dials, time.Since(k.start))
		end := k.ends[min(len(k.dials), len(k.ends))-1]
		k.mu.Unlock()
		switch end {
		case "refused":
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		case "unanswered dial":
			<-ctx.Done()
			return nil, ctx.Err()
		}
		client, server := net.Pipe()
		if end == "reset" {
			go silent(t, server)
			return resetConn{client}, nil
		}
		go k.far[end](t, server)
		return client, nil
	}
}

func konnectivityPKI(t *testing.T) (good, foreign tls.Certificate, roots *x509.CertPool) {
	t.Helper()
	issue := func(name string) (tls.Certificate, *certs.Certificate) {
		ca, err := certs.NewCA(name, time.Now(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := ca.Issue(certs.Profile{CommonName: "konnectivity-server", DNSNames: []string{konnectivityHost}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, time.Now(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{leaf.Cert.Raw}, PrivateKey: leaf.Key}, ca
	}
	good, ca := issue("cluster")
	foreign, _ = issue("other")
	roots = x509.NewCertPool()
	roots.AddCert(ca.Cert)
	return good, foreign, roots
}

const konnectivityHost = "konnectivity.dev.example.com"

func TestTheKonnectivityProbeDialsAgainUntilTheServersFirstByteAndNotAfter(t *testing.T) {
	const timeout = 3 * time.Second
	for _, c := range []struct {
		name  string
		ends  []string
		dials int
		ok    bool
	}{
		{"a handshake at once", []string{"serves"}, 1, true},
		{"refused, then a handshake", []string{"refused", "serves"}, 2, true},
		{"closed after the ClientHello, then a handshake", []string{"closes", "serves"}, 2, true},
		{"reset, then a handshake", []string{"reset", "serves"}, 2, true},
		{"silent for a third of the timeout, then a handshake", []string{"silent", "serves"}, 2, true},
		{"a dial unanswered for a third of the timeout, then a handshake", []string{"unanswered dial", "serves"}, 2, true},
		{"refused twice, then a handshake", []string{"refused", "refused", "serves"}, 3, true},
		{"refused three times", []string{"refused"}, 3, false},
		{"silent three times", []string{"silent"}, 3, false},
		{"a certificate of another CA, after the server's first byte", []string{"foreign", "serves"}, 1, false},
		{"an answer that is no TLS, after the server's first byte", []string{"HTTP", "serves"}, 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				good, foreign, roots := konnectivityPKI(t)
				path := &konnectivityPath{start: time.Now(), ends: c.ends, far: map[string]far{
					"serves": servingTLS(good), "foreign": servingTLS(foreign), "closes": closingAfterTheClientHello, "silent": silent, "HTTP": answeringHTTP,
				}}
				r := &Reconciler{Timeout: timeout, DialContext: path.dial(t)}
				err := r.handshake(t.Context(), &prober{roots: roots}, lodiav1alpha1.HostPort{Host: konnectivityHost, Port: 8132})
				took := time.Since(path.start)
				if (err == nil) != c.ok || len(path.dials) != c.dials {
					t.Errorf("the probe dialed %d times and returned %v, want %d dials and success %t", len(path.dials), err, c.dials, c.ok)
				}
				for i, at := range path.dials {
					if at > time.Duration(i)*timeout/konnectivityDials {
						t.Errorf("dial %d came %s after the probe started, past the %s of the thirds before it", i+1, at, time.Duration(i)*timeout/konnectivityDials)
					}
				}
				if took > timeout {
					t.Errorf("the probe took %s, past its timeout of %s", took, timeout)
				}
				synctest.Wait()
			})
		})
	}
}

func TestTheServersFirstByteGivesTheHandshakeTheRestOfTheTimeout(t *testing.T) {
	const timeout = 3 * time.Second
	synctest.Test(t, func(t *testing.T) {
		good, _, roots := konnectivityPKI(t)
		dials := 0
		slow := func(context.Context, string, string) (net.Conn, error) {
			dials++
			client, server := net.Pipe()
			go servingTLS(good)(t, server)
			return &slowAfterTheFirstByte{Conn: client, wait: 2 * timeout / konnectivityDials}, nil
		}
		r := &Reconciler{Timeout: timeout, DialContext: slow}
		if err := r.handshake(t.Context(), &prober{roots: roots}, lodiav1alpha1.HostPort{Host: konnectivityHost, Port: 8132}); err != nil || dials != 1 {
			t.Errorf("a handshake that goes on past the third after the server's first byte: %v after %d dials, want one dial that succeeds", err, dials)
		}
		synctest.Wait()
	})
}

type slowAfterTheFirstByte struct {
	net.Conn
	wait time.Duration
	once sync.Once
}

func (c *slowAfterTheFirstByte) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.once.Do(func() { time.Sleep(c.wait) })
	}
	return n, err
}
