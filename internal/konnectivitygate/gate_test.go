// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package konnectivitygate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/rest"

	"go.lodia.io/lodia/internal/tenantclient"
)

type memNet struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once

	mu     sync.Mutex
	fail   []error
	then   error
	delay  time.Duration
	dialed []time.Time
}

func newMemNet() *memNet {
	return &memNet{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (n *memNet) Accept() (net.Conn, error) {
	select {
	case c := <-n.conns:
		return c, nil
	case <-n.closed:
		return nil, net.ErrClosed
	}
}

func (n *memNet) Close() error {
	n.once.Do(func() { close(n.closed) })
	return nil
}

func (n *memNet) Addr() net.Addr { return &net.TCPAddr{} }

func (n *memNet) failing(then error, errs ...error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.fail, n.then = append(n.fail, errs...), then
}

func (n *memNet) slow(delay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delay = delay
}

func (n *memNet) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	n.mu.Lock()
	n.dialed = append(n.dialed, time.Now())
	err, delay := n.then, n.delay
	if len(n.fail) > 0 {
		err, n.fail = n.fail[0], n.fail[1:]
	}
	n.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: ctx.Err()}
		}
	}
	if errors.Is(err, syscall.ETIMEDOUT) {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-n.closed:
		}
	}
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: err}
	}
	client, server := net.Pipe()
	select {
	case n.conns <- server:
		return client, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.closed:
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}
}

type fakes struct {
	mu                                 sync.Mutex
	destHost, defaults                 int
	started                            float64
	metricsDown, metricsSilent, silent bool
	delay                              time.Duration
	daemonSet, deployment              string
}

func (f *fakes) set(change func(*fakes)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *fakes) metrics(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	silent := f.metricsSilent
	f.mu.Unlock()
	if silent {
		<-r.Context().Done()
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.metricsDown {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	_, _ = fmt.Fprintf(w, "# TYPE %s gauge\n%s{proxy_strategy=\"destHost\"} %d\n%s{proxy_strategy=\"default\"} %d\n", readyBackends, readyBackends, f.destHost, readyBackends, f.defaults)
	if f.started != 0 {
		_, _ = fmt.Fprintf(w, "# TYPE %s gauge\n%s %g\n", processStart, processStart, f.started)
	}
}

func answer(w http.ResponseWriter, a string, field string) {
	switch a {
	case "without status":
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"kind":"X","metadata":{"name":"konnectivity-agent"}}`)
	case "a body cut short":
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "100")
		_, _ = fmt.Fprint(w, `{"kind":"X"`)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	case "a body that does not decode":
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"kind":"X","status":{%q:"x"}}`, field)
	case "a body over the cap":
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bytes.Repeat([]byte(" "), tenantclient.MaxResponseBytes+1))
	case "404", "403", "429", "500":
		code := map[string]int{"404": http.StatusNotFound, "403": http.StatusForbidden, "429": http.StatusTooManyRequests, "500": http.StatusInternalServerError}[a]
		reason := map[string]string{"404": "NotFound", "403": "Forbidden", "429": "TooManyRequests", "500": "InternalError"}[a]
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d}`, reason, code)
	default:
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"kind":"X","metadata":{"name":"konnectivity-agent"},"status":{%q:%s}}`, field, a)
	}
}

func (f *fakes) tenant(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	silent, delay := f.silent, f.delay
	f.mu.Unlock()
	if silent {
		<-r.Context().Done()
		return
	}
	select {
	case <-time.After(delay):
	case <-r.Context().Done():
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.URL.Path {
	case agentsPath + "daemonsets/" + agentsName:
		answer(w, f.daemonSet, "numberReady")
	case agentsPath + "deployments/" + agentsName:
		answer(w, f.deployment, "readyReplicas")
	default:
		http.NotFound(w, r)
	}
}

func inBubble(t *testing.T, f *fakes, change func(*fakes, *memNet), use func(*testing.T, *Gate, *strings.Builder)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		admin, api := newMemNet(), newMemNet()
		adminServer := &http.Server{Handler: http.HandlerFunc(f.metrics), ReadHeaderTimeout: time.Second}
		apiServer := &http.Server{Handler: http.HandlerFunc(f.tenant), ReadHeaderTimeout: time.Second}
		apiServer.SetKeepAlivesEnabled(false)
		go func() { _ = adminServer.Serve(admin) }()
		go func() { _ = apiServer.Serve(api) }()
		opts := TenantOptions()
		opts.Dial = api.dial
		tenant, err := tenantclient.New(&rest.Config{Host: "http://dev-kube-apiserver.team-a.svc:443"}, opts)
		if err != nil {
			t.Fatal(err)
		}
		metrics := &http.Client{Transport: &http.Transport{DialContext: admin.dial}}
		if change != nil {
			change(f, api)
		}
		var log strings.Builder
		use(t, &Gate{Metrics: "http://127.0.0.1:8133/metrics", HTTP: metrics, Tenant: tenant, Log: slog.New(slog.NewJSONHandler(&log, nil))}, &log)
		tenant.Close()
		metrics.CloseIdleConnections()
		_ = adminServer.Close()
		_ = apiServer.Close()
		_ = admin.Close()
		_ = api.Close()
		synctest.Wait()
	})
}

func gated(t *testing.T, f *fakes, change func(*fakes, *memNet), within time.Duration) Outcome {
	t.Helper()
	var out Outcome
	inBubble(t, f, change, func(t *testing.T, g *Gate, log *strings.Builder) {
		start := time.Now()
		out = g.Run(t.Context())
		if took := time.Since(start); took != out.Held || took > within {
			t.Errorf("the gate held %s and said %s; want at most %s", took, out.Held, within)
		}
		if !strings.Contains(log.String(), `"msg":"exit","reason":"`+string(out.Reason)+`"`) {
			t.Errorf("the gate logged %q, want its exit with the reason %q", log.String(), out.Reason)
		}
	})
	return out
}

func TestTheGateExitsOnceItsServerHoldsTheTenantsReadyAgentsEachKindByItsOwnMeasure(t *testing.T) {
	for _, c := range []struct {
		name                  string
		daemonSet, deployment string
		destHost, defaults    int
		want                  Reason
	}{
		{"a DaemonSet's agents by destHost's count", "2", "404", 2, 2, Agents},
		{"a surging node counted once while another node's agent is missing", "2", "404", 1, 2, Deadline},
		{"a Deployment's agents by default's count", "404", "2", 0, 2, Agents},
		{"a Deployment's agents short of default's count", "404", "2", 0, 1, Deadline},
		{"both during a mode change, the Deployment's by default's less destHost's", "1", "2", 1, 3, Agents},
		{"both during a mode change, default's count the Deployment's alone", "1", "2", 1, 2, Deadline},
		{"no ready agent, 404 and 404", "404", "404", 0, 0, NoAgent},
		{"no ready agent, 0 and 404", "0", "404", 0, 0, NoAgent},
		{"no ready agent, 404 and 0", "404", "0", 0, 0, NoAgent},
		{"a DaemonSet without a status", "without status", "404", 0, 0, NoAgent},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &fakes{daemonSet: c.daemonSet, deployment: c.deployment, destHost: c.destHost, defaults: c.defaults}
			within := time.Second
			if c.want == Deadline {
				within = Bound + time.Second
			}
			if got := gated(t, f, nil, within); got.Reason != c.want {
				t.Errorf("the gate exited %s with %+v, want %s", got.Reason, got.Counts, c.want)
			}
		})
	}
}

func TestTheGateExitsAtOnceOnWhatTheFirstTenantReadDecidesNotAtTheNextTick(t *testing.T) {
	for _, c := range []struct {
		name string
		f    *fakes
		want Reason
	}{
		{"no ready agent, 404 and 404", &fakes{daemonSet: "404", deployment: "404"}, NoAgent},
		{"the only agent held from the start", &fakes{daemonSet: "1", deployment: "404", destHost: 1, defaults: 1}, Agents},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := gated(t, c.f, nil, time.Second); got.Reason != c.want || got.Held != 0 {
				t.Errorf("the gate exited %s after %s, want %s at once", got.Reason, got.Held, c.want)
			}
		})
	}
}

func TestAnAnswerOfAnyStatusKeepsTheGateWaitingUntilTheDeadline(t *testing.T) {
	for _, answer := range []string{"403", "429", "500", "a body cut short", "a body that does not decode", "a body over the cap"} {
		t.Run(answer, func(t *testing.T) {
			got := gated(t, &fakes{daemonSet: answer, deployment: "404", destHost: 0, defaults: 0}, nil, Bound+time.Second)
			if got.Reason != Deadline || got.Held < Bound {
				t.Errorf("the gate exited %s after %s, want the deadline", got.Reason, got.Held)
			}
		})
	}
	t.Run("a count short of the server's", func(t *testing.T) {
		got := gated(t, &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1}, nil, Bound+time.Second)
		if got.Reason != Deadline || got.Held < Bound {
			t.Errorf("the gate exited %s after %s, want the deadline", got.Reason, got.Held)
		}
	})
}

func TestNothingAnswersWhenTheTenantsAPIGivesNoAnswerForSilenceFromTheGatesStart(t *testing.T) {
	refused, timedOut := syscall.ECONNREFUSED, syscall.ETIMEDOUT
	for _, c := range []struct {
		name   string
		then   error
		dials  []error
		silent bool
		held   time.Duration
	}{
		{"refusals alone", refused, nil, false, Silence},
		{"timed-out dials alone", timedOut, nil, false, Silence},
		{"timed-out reads alone", nil, nil, true, Silence},
		{"refusals and timed-out dials, the one sent at 250ms in flight as the window closes", refused, []error{refused, timedOut, refused, timedOut, refused, timedOut}, false, Silence + 250*time.Millisecond},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &fakes{daemonSet: "1", deployment: "404", destHost: 1, defaults: 1, silent: c.silent}
			got := gated(t, f, func(_ *fakes, api *memNet) { api.failing(c.then, c.dials...) }, c.held)
			if got.Reason != NothingAnswers || got.Held != c.held {
				t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, NothingAnswers, c.held)
			}
		})
	}
}

func TestAnswersThatStopExitTheGateOnceSilenceHasPassedSinceTheLastAndNoRequestIsInFlight(t *testing.T) {
	refused, timedOut := syscall.ECONNREFUSED, syscall.ETIMEDOUT
	aSecondOfRefusals := []error{refused, refused, refused, refused}
	for _, c := range []struct {
		name        string
		answer      string
		dials       []error
		then        error
		silentAfter time.Duration
		held        time.Duration
	}{
		{"a 403 after a second of refusals, then refusals", "403", append(aSecondOfRefusals, nil), refused, 0, time.Second + Silence},
		{"a 500 every second for five seconds, then refusals", "500", []error{nil, nil, nil, nil, nil}, refused, 0, 4*time.Second + Silence},
		{"a 429 after a second of refusals, then a timed-out dial sent a second later", "429", append(aSecondOfRefusals, nil), timedOut, 0, 2*time.Second + Silence},
		{"a body cut short after a second of refusals, then refusals", "a body cut short", append(aSecondOfRefusals, nil), refused, 0, time.Second + Silence},
		{"a count short of the server's every second, then a timed-out read sent a second later", "2", nil, nil, 1500 * time.Millisecond, 2*time.Second + Silence},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &fakes{daemonSet: c.answer, deployment: "404", destHost: 1, defaults: 1}
			got := gated(t, f, func(f *fakes, api *memNet) {
				api.failing(c.then, c.dials...)
				if c.silentAfter > 0 {
					go func() {
						time.Sleep(c.silentAfter)
						f.set(func(f *fakes) { f.silent = true })
					}()
				}
			}, c.held)
			if got.Reason != NothingAnswers || got.Held != c.held {
				t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, NothingAnswers, c.held)
			}
		})
	}
}

func TestSilenceRunsFromTheGatesOwnStartNotItsServers(t *testing.T) {
	for _, before := range []time.Duration{2 * time.Second, 50 * time.Second} {
		t.Run("a konnectivity-server started "+before.String()+" before the gate", func(t *testing.T) {
			got := gated(t, &fakes{daemonSet: "1", deployment: "404"}, func(f *fakes, api *memNet) {
				api.failing(syscall.ECONNREFUSED)
				f.set(func(f *fakes) { f.started = float64(time.Now().Add(-before).UnixNano()) / float64(time.Second) })
			}, Silence)
			if got.Reason != NothingAnswers || got.Held != Silence {
				t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, NothingAnswers, Silence)
			}
		})
	}
}

func TestAReadWhoseContextEndsBeforeItIsSentIsNoAnswer(t *testing.T) {
	inBubble(t, &fakes{daemonSet: "1", deployment: "404"}, nil, func(t *testing.T, g *Gate, _ *strings.Builder) {
		ended, cancel := context.WithDeadline(t.Context(), time.Now())
		defer cancel()
		var c Counts
		if answered, err := g.agents(ended, &c, time.Now().Add(Bound)); !answered.IsZero() || err == nil || c.Tenant {
			t.Errorf("a read on a context that ended answered at %s with %v and read %+v, want no answer", answered, err, c)
		}
		if answered, err := g.agents(t.Context(), &c, time.Now().Add(Bound)); answered.IsZero() || err != nil || !c.Tenant {
			t.Errorf("a read on a live context answered at %s with %v and read %+v, want an answer", answered, err, c)
		}
	})
}

func TestAReadSlowerThanTenantEveryButWithinSilenceIsAnAnswer(t *testing.T) {
	slow := 1200 * time.Millisecond
	t.Run("a slow answer", func(t *testing.T) {
		got := gated(t, &fakes{daemonSet: "1", deployment: "404", destHost: 1, defaults: 1, delay: slow}, nil, Silence)
		if got.Reason != Agents || got.Held != 2*slow {
			t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, Agents, 2*slow)
		}
	})
	t.Run("a slow dial", func(t *testing.T) {
		got := gated(t, &fakes{daemonSet: "1", deployment: "404", destHost: 1, defaults: 1}, func(_ *fakes, api *memNet) { api.slow(slow) }, Silence)
		if got.Reason != Agents || got.Held != 2*slow {
			t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, Agents, 2*slow)
		}
	})
	t.Run("two slow answers, each within Silence of its own request, together past it", func(t *testing.T) {
		slower := 2500 * time.Millisecond
		got := gated(t, &fakes{daemonSet: "1", deployment: "404", destHost: 1, defaults: 1, delay: slower}, nil, 2*slower)
		if got.Reason != Agents || got.Held != 2*slower {
			t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, Agents, 2*slower)
		}
	})
}

func TestAgentsThatConnectWhileASlowTenantReadIsInFlightEndTheGateWithinThatRead(t *testing.T) {
	for _, delay := range []time.Duration{600 * time.Millisecond, 1500 * time.Millisecond, 2900 * time.Millisecond} {
		t.Run("each request answered after "+delay.String(), func(t *testing.T) {
			connected, readEnds := 2*delay+100*time.Millisecond, 4*delay
			f := &fakes{daemonSet: "1", deployment: "404", destHost: 0, defaults: 0, delay: delay}
			got := gated(t, f, func(f *fakes, _ *memNet) {
				time.AfterFunc(connected, func() { f.set(func(f *fakes) { f.destHost, f.defaults = 1, 1 }) })
			}, readEnds)
			if got.Reason != Agents || got.Held != readEnds {
				t.Errorf("with the agents held from %s, during the read that ends at %s, the gate exited %s after %s, want %s after %s", connected, readEnds, got.Reason, got.Held, Agents, readEnds)
			}
		})
	}
}

func TestTheWindowRunsFromTheFirstByteOfAReadsLastAnswer(t *testing.T) {
	f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1, delay: 1250 * time.Millisecond}
	got := gated(t, f, func(_ *fakes, api *memNet) {
		go func() {
			time.Sleep(2400 * time.Millisecond)
			api.failing(syscall.ECONNREFUSED)
		}()
	}, 2500*time.Millisecond+Silence)
	if want := 2500*time.Millisecond + Silence; got.Reason != NothingAnswers || got.Held != want {
		t.Errorf("after answers whose first bytes came at 1.25s and 2.5s, then refusals, the gate exited %s after %s, want %s after %s", got.Reason, got.Held, NothingAnswers, want)
	}
}

func TestRequestsThatEachAnswerWithinSilenceHoldTheGateToItsBoundAndNotPastIt(t *testing.T) {
	for _, c := range []struct {
		delay, after time.Duration
	}{
		{1500 * time.Millisecond, 0},
		{1700 * time.Millisecond, 0},
		{2200 * time.Millisecond, 0},
		{2500 * time.Millisecond, 0},
		{2900 * time.Millisecond, 0},
		{2 * time.Second, 500 * time.Millisecond},
		{2500 * time.Millisecond, 500 * time.Millisecond},
		{2900 * time.Millisecond, 500 * time.Millisecond},
	} {
		t.Run(fmt.Sprintf("each answered after %s from %s", c.delay, c.after), func(t *testing.T) {
			f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1, delay: c.delay}
			got := gated(t, f, func(f *fakes, _ *memNet) {
				if c.after > 0 {
					f.set(func(f *fakes) { f.delay = 0 })
					go func() {
						time.Sleep(c.after)
						f.set(func(f *fakes) { f.delay = c.delay })
					}()
				}
			}, Bound)
			if got.Reason != Deadline || got.Held != Bound {
				t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, Deadline, Bound)
			}
		})
	}
}

func TestARequestSentLateInTheWindowThatAnswersAfterItClosesKeepsTheGateWaiting(t *testing.T) {
	f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1}
	got := gated(t, f, func(f *fakes, api *memNet) {
		go func() {
			time.Sleep(500 * time.Millisecond)
			f.set(func(f *fakes) { f.delay = 2500 * time.Millisecond })
			time.Sleep(time.Second)
			api.failing(syscall.ECONNREFUSED)
		}()
	}, 3500*time.Millisecond+Silence)
	if want := 3500*time.Millisecond + Silence; got.Reason != NothingAnswers || got.Held != want {
		t.Errorf("after an answer at once and one sent at 1s that came at 3.5s, then refusals, the gate exited %s after %s, want %s after %s", got.Reason, got.Held, NothingAnswers, want)
	}
}

func TestNoRequestIsSentOnceTheWindowHasClosed(t *testing.T) {
	var api *memNet
	f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1, delay: 100 * time.Millisecond}
	got := gated(t, f, func(_ *fakes, n *memNet) {
		api = n
		go func() {
			time.Sleep(500 * time.Millisecond)
			n.failing(syscall.ECONNREFUSED)
		}()
	}, 3250*time.Millisecond)
	closed := 200*time.Millisecond + Silence
	if got.Reason != NothingAnswers || got.Held != 3250*time.Millisecond {
		t.Errorf("the gate exited %s after %s, want %s after 3.25s, the first tick after its window closed at %s", got.Reason, got.Held, NothingAnswers, closed)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	start := api.dialed[0]
	for _, at := range api.dialed {
		if at.Sub(start) >= closed {
			t.Errorf("the gate dialed at %s, after its window closed at %s", at.Sub(start), closed)
		}
	}
}

func TestNoRequestIsSentOnceTheWindowHasClosedWhileTheAdminPageIsBeingRead(t *testing.T) {
	var api *memNet
	var start time.Time
	delay := 100 * time.Millisecond
	f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1, delay: delay, metricsSilent: true}
	closed := MetricsEvery + 2*delay + Silence
	got := gated(t, f, func(_ *fakes, n *memNet) {
		api, start = n, time.Now()
		time.AfterFunc(500*time.Millisecond, func() { n.failing(syscall.ECONNREFUSED) })
	}, closed)
	if got.Reason != NothingAnswers || got.Held != closed {
		t.Errorf("the gate exited %s after %s, want %s after %s, when its window closed", got.Reason, got.Held, NothingAnswers, closed)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.dialed) < 3 {
		t.Fatalf("the gate dialed %d times, want the requests of its first read and later ones", len(api.dialed))
	}
	for _, at := range api.dialed {
		if at.Sub(start) >= closed {
			t.Errorf("the gate dialed at %s, after its window closed at %s", at.Sub(start), closed)
		}
	}
}

func TestNothingAnswersAtTheEndOfARequestInFlightAsTheWindowClosesNotAtTheNextTick(t *testing.T) {
	f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1, delay: 50 * time.Millisecond}
	want := 100*time.Millisecond + Silence
	got := gated(t, f, func(_ *fakes, n *memNet) {
		time.AfterFunc(500*time.Millisecond, func() {
			n.slow(100 * time.Millisecond)
			n.failing(syscall.ECONNREFUSED)
		})
	}, time.Minute)
	if got.Reason != NothingAnswers || got.Held != want {
		t.Errorf("the gate exited %s after %s, want %s after %s, when the request sent at 3s ended", got.Reason, got.Held, NothingAnswers, want)
	}
}

func TestASilentAPILetsTheGateGoSilenceToTwiceSilenceAfterItsLastAnswerOrItsStart(t *testing.T) {
	refused, timedOut := syscall.ECONNREFUSED, syscall.ETIMEDOUT
	for _, c := range []struct {
		name        string
		silentAfter time.Duration
		then        error
		dials       []error
		held        time.Duration
	}{
		{"silent from the start", 0, timedOut, nil, Silence},
		{"an answer at once, then requests that hang, the next sent a second later", 500 * time.Millisecond, nil, nil, time.Second + Silence},
		{"refusals, then a dial that hangs, sent at the last tick before the window closes", 0, timedOut, []error{refused, refused, refused, refused, refused, refused, refused, refused, refused, refused, refused}, 2750*time.Millisecond + Silence},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &fakes{daemonSet: "2", deployment: "404", destHost: 1, defaults: 1}
			got := gated(t, f, func(f *fakes, api *memNet) {
				api.failing(c.then, c.dials...)
				if c.silentAfter > 0 {
					go func() {
						time.Sleep(c.silentAfter)
						f.set(func(f *fakes) { f.silent = true })
					}()
				}
			}, c.held)
			if got.Reason != NothingAnswers || got.Held != c.held || got.Held < Silence || got.Held > 2*Silence {
				t.Errorf("the gate exited %s after %s, want %s after %s", got.Reason, got.Held, NothingAnswers, c.held)
			}
		})
	}
}

func TestTheDeadlineRunsFromTheEarlierStartAndNeverMovesLater(t *testing.T) {
	waiting := func() *fakes { return &fakes{daemonSet: "1", deployment: "404", destHost: 0, defaults: 0} }
	t.Run("the gate's own start, the admin page down", func(t *testing.T) {
		f := waiting()
		f.metricsDown = true
		if got := gated(t, f, nil, Bound+time.Second); got.Reason != Deadline || got.Held < Bound {
			t.Errorf("the gate exited %s after %s, want the deadline %s after its own start", got.Reason, got.Held, Bound)
		}
	})
	t.Run("the gate's own start, no start on the page", func(t *testing.T) {
		if got := gated(t, waiting(), nil, Bound+time.Second); got.Reason != Deadline || got.Held < Bound {
			t.Errorf("the gate exited %s after %s, want the deadline %s after its own start", got.Reason, got.Held, Bound)
		}
	})
	t.Run("an earlier konnectivity-server start, a gate restarted", func(t *testing.T) {
		got := gated(t, waiting(), func(f *fakes, _ *memNet) {
			f.set(func(f *fakes) { f.started = float64(time.Now().Add(-50*time.Second).UnixNano()) / float64(time.Second) })
		}, 11*time.Second)
		if got.Reason != Deadline || got.Held > 11*time.Second {
			t.Errorf("the gate exited %s after %s, want the deadline 10s after it started, 60s after its server", got.Reason, got.Held)
		}
	})
	for _, c := range []struct {
		name          string
		metricsSilent bool
	}{
		{"an earlier konnectivity-server start between two of the gate's reads", false},
		{"an earlier konnectivity-server start between two of the gate's reads, then an admin page that does not answer", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			want := 9875 * time.Millisecond
			got := gated(t, waiting(), func(f *fakes, _ *memNet) {
				f.set(func(f *fakes) { f.started = float64(time.Now().Add(want-Bound).UnixNano()) / float64(time.Second) })
				if c.metricsSilent {
					go func() {
						time.Sleep(time.Second)
						f.set(func(f *fakes) { f.metricsSilent = true })
					}()
				}
			}, want+time.Microsecond)
			if got.Reason != Deadline || got.Held < want-time.Microsecond {
				t.Errorf("the gate exited %s after %s, want the deadline %s after it started, 60s after its server", got.Reason, got.Held, want)
			}
		})
	}
	t.Run("a later konnectivity-server start", func(t *testing.T) {
		got := gated(t, waiting(), func(f *fakes, _ *memNet) {
			f.set(func(f *fakes) { f.started = float64(time.Now().Add(-50*time.Second).UnixNano()) / float64(time.Second) })
			go func() {
				time.Sleep(2 * time.Second)
				f.set(func(f *fakes) { f.started = float64(time.Now().UnixNano()) / float64(time.Second) })
			}()
		}, 11*time.Second)
		if got.Reason != Deadline || got.Held > 11*time.Second {
			t.Errorf("after a later start of its server the gate exited %s after %s, want the deadline it had", got.Reason, got.Held)
		}
	})
}

func TestTheGateLogsItsExitWithTheCounts(t *testing.T) {
	var log strings.Builder
	synctest.Test(t, func(t *testing.T) {
		f := &fakes{daemonSet: "404", deployment: "404"}
		api := newMemNet()
		server := &http.Server{Handler: http.HandlerFunc(f.tenant), ReadHeaderTimeout: time.Second}
		go func() { _ = server.Serve(api) }()
		tenant, err := tenantclient.New(&rest.Config{Host: "http://api"}, tenantclient.Options{Connections: 1, Timeout: time.Second, Dial: api.dial})
		if err != nil {
			t.Fatal(err)
		}
		metrics := &http.Client{Transport: &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}}}
		(&Gate{Metrics: "http://127.0.0.1:8133/metrics", HTTP: metrics, Tenant: tenant, Log: slog.New(slog.NewJSONHandler(&log, nil))}).Run(t.Context())
		tenant.Close()
		_ = server.Close()
		_ = api.Close()
		synctest.Wait()
	})
	for _, want := range []string{`"reason":"no ready agent"`, `"destHost":0`, `"default":0`, `"daemonSetReady":0`, `"deploymentReady":0`, `"seconds":0}`} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("the gate logged %q, want %s in it", log.String(), want)
		}
	}
}
