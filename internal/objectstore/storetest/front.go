// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package storetest

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

// front stands before every store of this package: it notes the calls and has faults befall them.
type front struct {
	*httptest.Server

	mu       sync.Mutex
	faults   map[string][]Fault
	requests []Request
	closed   chan struct{}
	// refuse answers with an error as the store does, in the store's own words where says is empty.
	refuse func(w http.ResponseWriter, operation string, status int, code, says string)
}

// Request is a call that reached the store, whatever became of it.
type Request struct {
	Operation, Method, Query, Key string
	Header                        http.Header
}

// Fault is what befalls one call, and the zero Fault is nothing.
type Fault struct {
	// Answer has the fault befall the answer, after the store did what was asked, and not the request, before it does.
	Answer bool
	// Bytes of the request's body pass first, or of the answer's.
	Bytes int
	// Hold keeps the call until it is closed, or the store is, also when the client has gone: then the store goes on with what it was asked.
	Hold <-chan struct{}
	// Held is closed as the hold begins.
	Held chan<- struct{}
	// Delay is how long the call waits.
	Delay time.Duration
	// Cut closes the connection, and Status, Code and what the store Says are an answer in place of the store's.
	Cut        bool
	Status     int
	Code, Says string
	// Rate is how many bytes of the two bodies pass in a second.
	Rate int
}

// pieces is how many in a second carry a body at a Rate, at the least.
const pieces = 20

func (f *front) open(t testing.TB, p *Pipes, store http.Handler, refuse func(w http.ResponseWriter, operation string, status int, code, says string)) {
	t.Helper()
	f.faults, f.closed, f.refuse = map[string][]Fault{}, make(chan struct{}), refuse
	f.Server = Unstarted(store, p)
	f.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		if secured, ok := c.(*tls.Conn); ok {
			c = secured.NetConn()
		}
		if tcp, ok := c.(*net.TCPConn); ok {
			// Else the system takes megabytes of a part in the store's place, and a slow store looks fast and then dead.
			_ = tcp.SetReadBuffer(256 << 10)
		}
		return ctx
	}
	f.Start()
	t.Cleanup(func() {
		close(f.closed)
		f.Close()
	})
}

// Next has the next calls of an operation meet a fault each, in turn.
func (f *front) Next(operation string, faults ...Fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults[operation] = append(f.faults[operation], faults...)
}

func (f *front) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

// Operations are the names of the calls that reached the store, in their order.
func (f *front) Operations() []string {
	var names []string
	for _, request := range f.Requests() {
		names = append(names, request.Operation)
	}
	return names
}

// Await returns once so many calls of an operation have reached the store.
func (f *front) Await(t testing.TB, operation string, calls int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		reached := 0
		for _, name := range f.Operations() {
			if name == operation {
				reached++
			}
		}
		if reached >= calls {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d calls of %s reached the store in 10 s, want %d", reached, operation, calls)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// serve has work answer a call, with what the call's fault does to it.
func (f *front) serve(w http.ResponseWriter, r *http.Request, operation, key string, work func(answer http.ResponseWriter, body []byte)) {
	if operation != "Token" && r.Header.Get("Authorization") == "" {
		// The port may have been another program's a moment ago, whose peers still ask it: no call, and no fault goes to it.
		w.WriteHeader(http.StatusForbidden)
		return
	}
	f.mu.Lock()
	f.requests = append(f.requests, Request{Operation: operation, Method: r.Method, Query: r.URL.RawQuery, Key: key, Header: r.Header.Clone()})
	var fault Fault
	if queued := f.faults[operation]; len(queued) > 0 {
		fault, f.faults[operation] = queued[0], queued[1:]
	}
	f.mu.Unlock()

	in := io.Reader(r.Body)
	if fault.Rate > 0 {
		in = &slow{Reader: in, rate: fault.Rate}
	}
	var body bytes.Buffer
	var cut error
	if !fault.Answer {
		// A body that broke off says so once, and to who reads on it ends like a whole one
		// (https://github.com/golang/go/blob/go1.27.5/src/net/http/transfer.go#L860-L887).
		if _, cut = io.CopyN(&body, in, int64(fault.Bytes)); errors.Is(cut, io.EOF) {
			cut = nil
		}
		if f.befall(w, operation, fault) {
			return
		}
	}
	if _, err := io.Copy(&body, in); err != nil || cut != nil {
		f.refuse(w, operation, http.StatusBadRequest, "IncompleteBody", "")
		return
	}

	answer := httptest.NewRecorder()
	work(answer, body.Bytes())

	out := answer.Body.Bytes()
	begin := func() {
		maps.Copy(w.Header(), answer.Header())
		w.WriteHeader(answer.Code)
	}
	if fault.Answer {
		if first := min(fault.Bytes, len(out)); first > 0 {
			begin()
			begin = func() {}
			send(w, out[:first], fault.Rate)
			_ = http.NewResponseController(w).Flush()
			out = out[first:]
		}
		if f.befall(w, operation, fault) {
			return
		}
	}
	begin()
	send(w, out, fault.Rate)
}

// befall says whether the fault took the place of what is left of the call.
func (f *front) befall(w http.ResponseWriter, operation string, fault Fault) bool {
	if fault.Hold != nil {
		if fault.Held != nil {
			close(fault.Held)
		}
		select {
		case <-fault.Hold:
		case <-f.closed:
			return true
		}
	}
	time.Sleep(fault.Delay)
	if fault.Cut {
		panic(http.ErrAbortHandler)
	}
	if fault.Status != 0 {
		f.refuse(w, operation, fault.Status, fault.Code, fault.Says)
	}
	return fault.Status != 0
}

type slow struct {
	io.Reader
	rate int
}

func (s *slow) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p[:min(len(p), max(1, s.rate/pieces))])
	time.Sleep(time.Duration(n) * time.Second / time.Duration(s.rate))
	return n, err
}

func send(w http.ResponseWriter, body []byte, rate int) {
	if rate <= 0 {
		_, _ = w.Write(body)
		return
	}
	for piece := range slices.Chunk(body, max(1, rate/pieces)) {
		time.Sleep(time.Second / pieces)
		_, _ = w.Write(piece)
		_ = http.NewResponseController(w).Flush()
	}
}
