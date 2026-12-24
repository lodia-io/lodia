// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
)

const (
	leasesPage = `{"metadata":{},"items":[{"metadata":{"name":"n","resourceVersion":"1"}}]}`
	nodesPage  = `{"metadata":{},"items":[{"metadata":{"name":"n"},"status":{"nodeInfo":{"kubeletVersion":"v1.38.0"},"conditions":[{"type":"Ready","status":"True"}]}}]}`
	leaseBody  = `{"metadata":{"resourceVersion":"1"},"spec":{"holderIdentity":"lodia"}}`
	emptyPage  = `{"metadata":{},"items":[]}`
)

func respondWith(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = io.WriteString(w, body)
}

func answerHonestly(w http.ResponseWriter, req *http.Request) {
	switch {
	case req.URL.Path == nodesPath:
		respondWith(w, nodesPage)
	case req.URL.Path == nodeLeasesPath:
		respondWith(w, leasesPage)
	case strings.Contains(req.URL.Path, "/leases/"):
		respondWith(w, leaseBody)
	default:
		respondWith(w, emptyPage)
	}
}

type countedListener struct {
	net.Listener
	open, peak atomic.Int64
}

type countedConn struct {
	net.Conn
	listener *countedListener
	once     sync.Once
}

func (l *countedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	open := l.open.Add(1)
	for {
		peak := l.peak.Load()
		if open <= peak || l.peak.CompareAndSwap(peak, open) {
			break
		}
	}
	return &countedConn{Conn: conn, listener: l}, nil
}

func (c *countedConn) Close() error {
	c.once.Do(func() { c.listener.open.Add(-1) })
	return c.Conn.Close()
}

type tenantServer struct {
	kubeconfig []byte
	listener   *countedListener
}

func serveCounted(t *testing.T, handler http.Handler) tenantServer {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	listener := &countedListener{Listener: server.Listener}
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return tenantServer{kubeconfigFor(t, server.URL), listener}
}

func arrivesIn(t *testing.T, together chan struct{}, what string) {
	select {
	case <-together:
	case <-time.After(10 * time.Second):
		t.Errorf("%s did not arrive", what)
	}
}

func inFlightTogether(reads int) func() chan struct{} {
	var mu sync.Mutex
	arrived, together := 0, make(chan struct{})
	return func() chan struct{} {
		mu.Lock()
		defer mu.Unlock()
		current := together
		if arrived++; arrived%reads == 0 {
			close(together)
			together = make(chan struct{})
		}
		return current
	}
}

var renewedAt = time.Unix(1700000000, 0)

type passes struct {
	name  string
	reads int
	start func(t *testing.T, kubeconfig []byte, timeout time.Duration) (*tenant, func(context.Context) error)
}

func nodesPasses(t *testing.T, kubeconfig []byte, timeout time.Duration) (*tenant, func(context.Context) error) {
	t.Helper()
	r := &NodesReconciler{Timeout: timeout, MaxNodes: 5000}
	key := types.NamespacedName{Namespace: "team-a", Name: "dev"}
	tenant, err := r.tenant(key, kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.forget(key) })
	return tenant, func(ctx context.Context) error {
		s := &sampling{}
		read, first := r.readLease(ctx, tenant, s)
		_, err := r.list(ctx, tenant, s, renewedAt)
		if first == nil {
			first = err
		}
		_, err = r.writeLease(ctx, tenant, s, read, renewLease, renewedAt)
		if first == nil {
			first = err
		}
		return first
	}
}

func restorePasses(t *testing.T, kubeconfig []byte, timeout time.Duration) (*tenant, func(context.Context) error) {
	t.Helper()
	r := &Reconciler{Timeout: timeout}
	key := types.NamespacedName{Namespace: "team-a", Name: "dev"}
	tenant, err := r.tenant(key, kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.forget(key) })
	return tenant, func(ctx context.Context) error {
		if message := r.actedOn(ctx, tenant); strings.Contains(message, "could not be listed") {
			return errors.New(message)
		}
		return nil
	}
}

var (
	healthNodes = passes{"health-nodes", nodesReads, nodesPasses}
	health      = passes{"health", restoreReads, restorePasses}
	clients     = []passes{healthNodes, health}
)

func TestTheTenantClientsSpeakHTTP1EvenWhenTheServerOffersHTTP2First(t *testing.T) {
	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			var seen atomic.Int64
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				seen.Add(1)
				negotiated := ""
				if req.TLS != nil {
					negotiated = req.TLS.NegotiatedProtocol
				}
				if req.ProtoMajor != 1 || negotiated == "h2" {
					t.Errorf("the request came over HTTP/%d, ALPN %q, want HTTP/1.1", req.ProtoMajor, negotiated)
				}
				answerHonestly(w, req)
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			t.Cleanup(server.Close)
			if !strings.Contains(strings.Join(server.TLS.NextProtos, ","), "h2") {
				t.Fatalf("the server offers %v, want h2 among them", server.TLS.NextProtos)
			}
			_, pass := c.start(t, kubeconfigForTLS(t, server), time.Minute)
			if err := pass(t.Context()); err != nil {
				t.Fatal(err)
			}
			if seen.Load() < int64(c.reads) {
				t.Errorf("the server saw %d requests, want at least %d", seen.Load(), c.reads)
			}
		})
	}
}

func TestTheReadPastTheCapWaitsForAConnectionToBeGivenBackAndFailsAtItsDeadlineWhenNoneIs(t *testing.T) {
	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			var arrived, extra atomic.Int64
			release := make(chan struct{}, c.reads)
			server := serveCounted(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if strings.HasSuffix(req.URL.Path, "/extra") {
					extra.Add(1)
				} else {
					arrived.Add(1)
					select {
					case <-release:
					case <-req.Context().Done():
					}
				}
				respondWith(w, leaseBody)
			}))
			tenant, _ := c.start(t, server.kubeconfig, time.Minute)
			var held sync.WaitGroup
			for range c.reads {
				held.Go(func() {
					if _, err := tenant.getLease(t.Context(), "held"); err != nil {
						t.Error(err)
					}
				})
			}
			until := func(what string, done func() bool) {
				t.Helper()
				for range 1000 {
					if done() {
						return
					}
					time.Sleep(5 * time.Millisecond)
				}
				t.Fatalf("%s did not happen", what)
			}
			until("every read the cap allows reaching the server", func() bool { return arrived.Load() == int64(c.reads) })

			deadline, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			begun := time.Now()
			_, err := tenant.getLease(deadline, "extra")
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(begun) > 3*time.Second {
				t.Errorf("the read past the cap returned %v after %v, want its deadline exceeded after 300 ms", err, time.Since(begun))
			}
			if extra.Load() != 0 || server.listener.open.Load() != int64(c.reads) {
				t.Errorf("the read past the cap reached the server %d times and the server has %d connections open, want 0 and %d", extra.Load(), server.listener.open.Load(), c.reads)
			}

			var reused atomic.Bool
			trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}
			waiting := make(chan error, 1)
			go func() {
				_, err := tenant.getLease(httptrace.WithClientTrace(t.Context(), trace), "extra")
				waiting <- err
			}()
			time.Sleep(300 * time.Millisecond)
			if extra.Load() != 0 {
				t.Errorf("a read past the cap reached the server while the %d connections were all in use", c.reads)
			}
			release <- struct{}{}
			if err := <-waiting; err != nil {
				t.Errorf("the read past the cap returned %v once a connection was given back", err)
			}
			if !reused.Load() || extra.Load() != 1 {
				t.Errorf("the read past the cap reached the server %d times, on a reused connection: %t, want once, on the connection given back", extra.Load(), reused.Load())
			}
			for range c.reads - 1 {
				release <- struct{}{}
			}
			held.Wait()
			if peak := server.listener.peak.Load(); peak > int64(c.reads) {
				t.Errorf("%d connections were open at once, want at most %d", peak, c.reads)
			}
		})
	}
}

type reusedOrNot struct {
	mu  sync.Mutex
	got []bool
}

func (r *reusedOrNot) trace(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.got = append(r.got, info.Reused)
	}})
}

func (r *reusedOrNot) counts() (reused, dialed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, got := range r.got {
		if got {
			reused++
		} else {
			dialed++
		}
	}
	return reused, dialed
}

func TestThePagesOfAListTakeTheConnectionsOfThePagesBeforeThem(t *testing.T) {
	pageOf := func(w http.ResponseWriter, req *http.Request, item string) {
		next := map[string]string{"": "t1", "t1": "t2"}[req.URL.Query().Get("continue")]
		respondWith(w, `{"metadata":{"continue":"`+next+`"},"items":[`+item+`]}`)
	}
	server := serveCounted(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case nodesPath:
			pageOf(w, req, `{"metadata":{"name":"n"},"status":{"nodeInfo":{"kubeletVersion":"v1.38.0"},"conditions":[{"type":"Ready","status":"True"}]}}`)
		case nodeLeasesPath:
			pageOf(w, req, `{"metadata":{"name":"n","resourceVersion":"1"}}`)
		default:
			answerHonestly(w, req)
		}
	}))
	r := &NodesReconciler{Timeout: time.Minute, MaxNodes: 5000}
	tenant, err := r.tenant(types.NamespacedName{Namespace: "team-a", Name: "dev"}, server.kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	var seen reusedOrNot
	s := &sampling{}
	leases, err := r.list(seen.trace(t.Context()), tenant, s, renewedAt)
	if err != nil || len(leases) != 3 || len(s.nodes) != 3 {
		t.Fatalf("the lists returned %d Leases and %d Nodes, error %v, want 3 of each", len(leases), len(s.nodes), err)
	}
	if reused, dialed := seen.counts(); reused != 5 || dialed != 1 {
		t.Errorf("the six pages of the two lists reused a connection %d times and dialed %d, want 5 and 1: the lists go one after the other, and each page takes the connection the page before gave back", reused, dialed)
	}

	together := inFlightTogether(restoreReads)
	restore := restoreTenantOf(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		arrivesIn(t, together(), "every list of a held restore")
		answerHonestly(w, req)
	}))
	var first, second reusedOrNot
	reader := &Reconciler{Timeout: time.Minute}
	_ = reader.actedOn(first.trace(t.Context()), restore)
	_ = reader.actedOn(second.trace(t.Context()), restore)
	if reused, dialed := first.counts(); reused != 0 || dialed != restoreReads {
		t.Errorf("the first pass over a held restore reused %d connections and dialed %d, want 0 and %d", reused, dialed, restoreReads)
	}
	if reused, dialed := second.counts(); reused != 1 || dialed != restoreReads-1 {
		t.Errorf("the second pass over a held restore reused %d connections and dialed %d, want 1 and %d: the client keeps one connection idle", reused, dialed, restoreReads-1)
	}
}

func transportOf(t *testing.T, tenant *tenant) *http.Transport {
	t.Helper()
	bottom := tenant.client.HTTP().Transport
	for {
		wrapped, ok := bottom.(utilnet.RoundTripperWrapper)
		if !ok {
			break
		}
		bottom = wrapped.WrappedRoundTripper()
	}
	transport, ok := bottom.(*http.Transport)
	if !ok {
		t.Fatalf("the transport below the tenant's client is a %T, want an *http.Transport", bottom)
	}
	return transport
}

// A socket counts from its first write to its Close, not from its dial: the
// transport hands the place of a connection it closes to a waiting dial before
// it closes the socket (persistConn.closeLocked,
// https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3173-L3194),
// so a count from the dial reads the cap plus one.
type socketCount struct {
	open, peak atomic.Int64
}

type countedSocket struct {
	net.Conn
	count *socketCount
	state atomic.Int32
}

func (c *countedSocket) Write(b []byte) (int, error) {
	if c.state.CompareAndSwap(0, 1) {
		open := c.count.open.Add(1)
		for {
			peak := c.count.peak.Load()
			if open <= peak || c.count.peak.CompareAndSwap(peak, open) {
				break
			}
		}
	}
	return c.Conn.Write(b)
}

func (c *countedSocket) Close() error {
	if c.state.Swap(2) == 1 {
		c.count.open.Add(-1)
	}
	return c.Conn.Close()
}

func (c *socketCount) watch(transport *http.Transport) {
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &countedSocket{Conn: conn, count: c}, nil
	}
}

func readsAtOnce(t *testing.T, tenant *tenant, reads int) {
	t.Helper()
	var wg sync.WaitGroup
	for range reads {
		wg.Go(func() { _, _ = tenant.getLease(t.Context(), "kube-controller-manager") })
	}
	wg.Wait()
}

func TestAPassNeedsNoMoreConnectionsThanItsCapWhenTheCapIsLifted(t *testing.T) {
	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			var inFlight, mostInFlight atomic.Int64
			server := serveCounted(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				now := inFlight.Add(1)
				for {
					most := mostInFlight.Load()
					if now <= most || mostInFlight.CompareAndSwap(most, now) {
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
				inFlight.Add(-1)
				answerHonestly(w, req)
			}))
			tenant, pass := c.start(t, server.kubeconfig, time.Minute)
			transport := transportOf(t, tenant)
			if transport.MaxConnsPerHost != c.reads {
				t.Errorf("the transport caps its connections at %d, want the %d reads of a pass of %s", transport.MaxConnsPerHost, c.reads, c.name)
			}
			transport.MaxConnsPerHost, transport.MaxIdleConnsPerHost = 0, c.reads
			var sockets socketCount
			sockets.watch(transport)
			for i := range 40 {
				if err := pass(t.Context()); err != nil {
					t.Fatalf("pass %d: %v", i+1, err)
				}
			}
			t.Logf("%s: %d reads in flight at most, %d sockets open at most, with no cap", c.name, mostInFlight.Load(), sockets.peak.Load())
			if mostInFlight.Load() != int64(c.reads) || sockets.peak.Load() != int64(c.reads) || server.listener.peak.Load() != int64(c.reads) {
				t.Errorf("a pass had %d reads in flight and %d sockets open at most, %d on the server, want the %d reads of the cap in each", mostInFlight.Load(), sockets.peak.Load(), server.listener.peak.Load(), c.reads)
			}
		})
	}
}

func TestTheNodesListedAfterTheLeasesShareTheirTimeoutAndOneCutKeepsTheLastList(t *testing.T) {
	for name, c := range map[string]struct {
		after time.Duration
		again bool
	}{
		"when they are due":   {after: nodesEvery},
		"again before a take": {after: time.Second, again: true},
	} {
		t.Run(name, func(t *testing.T) {
			var slow atomic.Bool
			r, tenant := tenantOf(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case slow.Load() && req.URL.Path == nodesPath:
					<-req.Context().Done()
					return
				case slow.Load() && req.URL.Path == nodeLeasesPath:
					time.Sleep(250 * time.Millisecond)
				}
				answerHonestly(w, req)
			}))
			r.Timeout = 300 * time.Millisecond
			s := &sampling{}
			if _, err := r.list(t.Context(), tenant, s, renewedAt); err != nil || len(s.nodes) != 1 {
				t.Fatalf("the first lists returned %d Nodes, error %v, want one", len(s.nodes), err)
			}
			slow.Store(true)
			begun := time.Now()
			leases, err := r.list(t.Context(), tenant, s, renewedAt.Add(c.after))
			if c.again && r.listNodesAgain(t.Context(), tenant, s, renewedAt.Add(c.after)) {
				t.Error("a list of Nodes that got no answer is taken for a new one")
			}
			took := time.Since(begun)
			if err != nil || len(leases) != 1 {
				t.Errorf("the Leases answered within the Timeout returned %d, error %v, want one", len(leases), err)
			}
			if took < r.Timeout || took > r.Timeout+150*time.Millisecond {
				t.Errorf("the two lists took %v, want their one Timeout of %v: the Leases took 250ms of it", took, r.Timeout)
			}
			if len(s.nodes) != 1 || !s.listedAt.Equal(renewedAt) {
				t.Errorf("the list of Nodes the Timeout cut left %d Nodes listed at %v, want the last good list, of %v", len(s.nodes), s.listedAt, renewedAt)
			}
		})
	}
}
