// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTheTenantClientsAskForNoCompression(t *testing.T) {
	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			var requests, asked atomic.Int64
			server := serveCounted(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				if req.Header.Get("Accept-Encoding") != "" {
					asked.Add(1)
				}
				answerHonestly(w, req)
			}))
			_, pass := c.start(t, server.kubeconfig, time.Minute)
			if err := pass(t.Context()); err != nil {
				t.Fatal(err)
			}
			if requests.Load() == 0 || asked.Load() != 0 {
				t.Errorf("%d of %d requests carried an Accept-Encoding, want none of them", asked.Load(), requests.Load())
			}
		})
	}
}

type readCounted struct {
	net.Conn
	read *atomic.Int64
}

func (c readCounted) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Add(int64(n))
	return n, err
}

func TestAProbeAnsweredWithABodyAndNoConnectionCloseReadsNothingMoreOfItAndClosesItsConnection(t *testing.T) {
	config, certificate := localTLS(t)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := tls.NewListener(raw, config)
	t.Cleanup(func() { _ = listener.Close() })
	returned, ended := make(chan struct{}), make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			ended <- err
			return
		}
		defer func() { _ = conn.Close() }()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			ended <- err
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nsent\r\n")
		<-returned
		_, _ = io.WriteString(conn, "5\r\nafter\r\n0\r\n\r\n")
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, err = conn.Read(make([]byte, 1))
		ended <- err
	}()
	var read atomic.Int64
	r := &Reconciler{Timeout: 5 * time.Second, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return readCounted{conn, &read}, nil
	}}
	p := r.prober(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}))
	code, err := r.probe(t.Context(), p.direct, "https://"+raw.Addr().String()+"/readyz")
	before := read.Load()
	close(returned)
	if code != http.StatusOK {
		t.Fatalf("the probe answered %d, %v, want 200", code, err)
	}
	if err := <-ended; errors.Is(err, os.ErrDeadlineExceeded) || read.Load() != before {
		t.Errorf("the server's read after the probe returned %v, and the probe read %d bytes of what the server sent after, want the connection closed and none of it read", err, read.Load()-before)
	}
}

func TestTheTenantClientsFollowNoRedirectAndNameNoByteOfItsLocation(t *testing.T) {
	const marker = "location-of-a-tenants-choosing"
	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			var others []tenantServer
			var reached atomic.Int64
			for range 5 {
				others = append(others, serveCounted(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					reached.Add(1)
					answerHonestly(w, req)
				})))
			}
			var requests atomic.Int64
			var holding atomic.Bool
			origin := serveCounted(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if holding.Load() {
					time.Sleep(50 * time.Millisecond)
				}
				other := others[int(requests.Add(1))%len(others)]
				http.Redirect(w, req, "http://"+other.listener.Addr().String()+"/"+marker+req.URL.RequestURI(), http.StatusFound)
			}))
			tenant, pass := c.start(t, origin.kubeconfig, time.Minute)
			var sockets socketsFromTheirFirstWrite
			sockets.watch(transportOf(t, tenant))
			_, err := tenant.getLease(t.Context(), "kube-controller-manager")
			if err == nil || strings.Contains(err.Error(), marker) {
				t.Errorf("a read redirected returned %v, want an error that names none of the Location", err)
			}
			if requests.Load() != 1 || reached.Load() != 0 {
				t.Errorf("a read redirected to 5 hosts sent %d requests to its host and %d to the others, want 1 and 0", requests.Load(), reached.Load())
			}
			for range 10 {
				_ = pass(t.Context())
			}
			holding.Store(true)
			readsAtOnce(t, tenant, 2*c.reads)
			if reached.Load() != 0 || sockets.peak.Load() > int64(c.reads) {
				t.Errorf("10 passes and %d reads at once redirected to 5 hosts reached the others %d times and had %d sockets open at most, want 0 and at most the cap, %d; a socket counts from its first write, since net/http (persistConn.closeLocked) lets the next be dialled before it closes one", 2*c.reads, reached.Load(), sockets.peak.Load(), c.reads)
			}
		})
	}
}

func TestTheTenantClientsBoundTheirHandshakeByTheTimeoutOfTheirReconciler(t *testing.T) {
	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			tenant, _ := c.start(t, kubeconfigFor(t, "http://127.0.0.1:1"), 7*time.Second)
			if got := transportOf(t, tenant).TLSHandshakeTimeout; got != 7*time.Second {
				t.Errorf("a handshake of %s ends within %v, want the Timeout of its reconciler, 7s", c.name, got)
			}
		})
	}
}
