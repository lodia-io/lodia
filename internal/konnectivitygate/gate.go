// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package konnectivitygate holds kube-apiserver's start until the
// konnectivity-server beside it holds the tenant's ready agents, or a bound
// has passed: lodia-tunnel gate, a regular init container after the native
// sidecars (docs/README.md, Workloads). The agents reach a new pod's
// konnectivity-server through a Service that publishes it before it is ready,
// so without the gate a new kube-apiserver serves before any agent has
// reached it, and its requests through the tunnel fail meanwhile.
package konnectivitygate

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	// Bound is how long after the earlier of the gate's start and the
	// earliest start of its konnectivity-server it has read the gate exits at
	// the latest; no read runs past it.
	Bound = 60 * time.Second
	// MetricsEvery is how often, between its reads of the tenant, the gate
	// reads the agents its konnectivity-server holds, and the agents the tenant
	// runs after a read the tenant's API did not answer; under a slow API a
	// read of the tenant in flight, at most two requests of Silence each,
	// delays the exit on the agents by at most that read, never past Bound.
	MetricsEvery = 250 * time.Millisecond
	// TenantEvery is how often the gate reads the agents the tenant runs while
	// the tenant's API answers.
	TenantEvery = time.Second
	// Silence is how long the tenant's API, the gate's only source of whom to
	// wait for, may give it no answer, from the later of the gate's start and
	// its last answer, before the gate sends it no more requests and exits once
	// the one in flight has ended; each request may take Silence from its
	// sending, and never runs past Bound.
	Silence = 3 * time.Second

	readyBackends = "konnectivity_network_proxy_server_ready_backends"
	processStart  = "process_start_time_seconds"
	// maxMetrics bounds the admin page, which konnectivity-server serves from
	// its default registry: its process, Go runtime and proxy metrics.
	maxMetrics = 4 << 20
	// maxReady bounds a ready count's token: an int32 in decimal.
	maxReady   = 11
	agentsPath = "/apis/apps/v1/namespaces/kube-system/"
	agentsName = "konnectivity-agent"
)

// Reason is why the gate exited.
type Reason string

const (
	// Agents: konnectivity-server holds the tenant's ready agents, each kind
	// by its own measure.
	Agents Reason = "agents"
	// NoAgent: the tenant runs no ready agent, a tenant without nodes.
	NoAgent Reason = "no ready agent"
	// NothingAnswers: the tenant's API has given no answer for Silence, and no
	// request to it is in flight: a new tenant, a lone replica brought back, or
	// one replaced once its old pod, which answers while it drains, stops.
	NothingAnswers Reason = "nothing answers"
	// Deadline: Bound passed.
	Deadline Reason = "deadline"
	// Stopped: the gate was told to stop.
	Stopped Reason = "stopped"
)

// TenantOptions are the options of the client Tenant reads through: one
// connection, whose dial and TLS handshake are each bounded by Silence, the
// time one request may take.
func TenantOptions() tenantclient.Options {
	return tenantclient.Options{Connections: 1, Timeout: Silence}
}

// Gate reads konnectivity-server's admin page and the tenant's agents.
type Gate struct {
	// Metrics is the URL of konnectivity-server's admin metrics.
	Metrics string
	// HTTP reads Metrics.
	HTTP *http.Client
	// Tenant reads the agents' DaemonSet and Deployment through
	// konnectivity-kubeconfig, with TenantOptions.
	Tenant *tenantclient.Client
	Log    *slog.Logger
}

// Counts are what the gate last read: the agents konnectivity-server holds,
// by strategy, and the agents the tenant runs, ready, by kind, once a read gave
// both a count or a 404 (Tenant).
type Counts struct {
	DestHost, Default      int
	DaemonSet, Deployment  int32
	DaemonSetFound, Tenant bool
}

// Outcome is why the gate exited, with what it last read and how long it
// held kube-apiserver.
type Outcome struct {
	Reason Reason
	Counts Counts
	Held   time.Duration
}

// Run reads until one of the exits holds, checked after each read of either
// source, and returns why. A read of the admin page that fails is retried
// until Bound, and a read of the tenant that fails only while Silence has not
// passed since the later of the gate's start and the latest answer, which an
// answer of any status moves.
func (g *Gate) Run(ctx context.Context) Outcome {
	start := time.Now()
	earliest, lastAnswer := start, start
	var c Counts
	var nextTenant time.Time
	tick := time.NewTicker(MetricsEvery)
	defer tick.Stop()
	deadline := time.NewTimer(Bound)
	defer deadline.Stop()
	outcome := func(reason Reason) Outcome {
		o := Outcome{Reason: reason, Counts: c, Held: time.Since(start)}
		g.Log.InfoContext(ctx, "exit", "reason", string(o.Reason), "destHost", c.DestHost, "default", c.Default,
			"daemonSetReady", c.DaemonSet, "deploymentReady", c.Deployment, "seconds", math.Round(o.Held.Seconds()*1000)/1000)
		return o
	}
	exit := func(now time.Time) Reason {
		switch {
		case !now.Before(lastAnswer.Add(Silence)):
			return NothingAnswers
		case c.Tenant && c.DaemonSet+c.Deployment == 0:
			return NoAgent
		case c.Tenant && holds(c):
			return Agents
		case !now.Before(earliest.Add(Bound)):
			return Deadline
		}
		return ""
	}
	for {
		read, cancel := context.WithDeadline(ctx, earlier(time.Now().Add(MetricsEvery), earliest.Add(Bound)))
		destHost, defaults, started, err := g.backends(read)
		cancel()
		if err != nil {
			g.Log.DebugContext(ctx, "konnectivity-server's metrics", "error", err)
		} else {
			c.DestHost, c.Default = destHost, defaults
			if !started.IsZero() && started.Before(earliest) {
				earliest = started
				deadline.Reset(time.Until(earliest.Add(Bound)))
			}
		}
		now := time.Now()
		if reason := exit(now); reason != "" {
			return outcome(reason)
		}
		if !now.Before(nextTenant) {
			answered, err := g.agents(ctx, &c, earliest.Add(Bound))
			if !answered.IsZero() {
				lastAnswer, nextTenant = answered, now.Add(TenantEvery)
			}
			if err != nil {
				g.Log.DebugContext(ctx, "the tenant's agents", "error", err)
			}
			if reason := exit(time.Now()); reason != "" {
				return outcome(reason)
			}
		}
		select {
		case <-ctx.Done():
			return outcome(Stopped)
		case <-tick.C:
		case <-deadline.C:
		}
	}
}

// holds says whether konnectivity-server holds the tenant's ready agents:
// destHost's count, which counts distinct identifiers, a DaemonSet's agents'
// nodes, at least the DaemonSet's, and default's, which counts every agent,
// less destHost's while a DaemonSet exists, at least the Deployment's, which
// only a change of the agents' mode makes both.
func holds(c Counts) bool {
	deployment := c.Default
	if c.DaemonSetFound {
		deployment -= c.DestHost
	}
	return c.DestHost >= int(c.DaemonSet) && deployment >= int(c.Deployment)
}

// backends reads the admin page: the ready backends of each strategy, every
// manager receiving every agent, and konnectivity-server's start.
func (g *Gate) backends(ctx context.Context) (destHost, defaults int, started time.Time, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.Metrics, nil)
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	resp, err := g.HTTP.Do(req)
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, time.Time{}, fmt.Errorf("the admin page answered %s", resp.Status)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(io.LimitReader(resp.Body, maxMetrics))
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	for _, m := range families[readyBackends].GetMetric() {
		for _, l := range m.GetLabel() {
			if l.GetName() != "proxy_strategy" {
				continue
			}
			switch l.GetValue() {
			case "destHost":
				destHost = int(m.GetGauge().GetValue())
			case "default":
				defaults = int(m.GetGauge().GetValue())
			}
		}
	}
	if m := families[processStart].GetMetric(); len(m) == 1 {
		seconds := m[0].GetGauge().GetValue()
		started = time.Unix(0, int64(seconds*float64(time.Second)))
	}
	return destHost, defaults, started, nil
}

// agents reads the ready agents of each kind into c, a 404 counting as none;
// c changes only when both reads gave a count or a 404. The Deployment's
// request follows only a DaemonSet read that gave a count or a 404, and each
// may take Silence from its sending, never past bound. It returns when the
// tenant's API last answered either request, a response of any status being an
// answer, or the zero time: an answer is recorded as the first byte of its
// response arrives, so a request that fails after it, its body cut, over the
// cap or not decoding, was answered, and one that fails before it, on a context
// that ended before it was sent among them, was not.
func (g *Gate) agents(ctx context.Context, c *Counts, bound time.Time) (time.Time, error) {
	var answered atomic.Pointer[time.Time]
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotFirstResponseByte: func() {
		now := time.Now()
		answered.Store(&now)
	}})
	daemonSet, daemonSetFound, err := g.ready(ctx, bound, "daemonsets", "numberReady")
	if err == nil {
		var deployment int32
		if deployment, _, err = g.ready(ctx, bound, "deployments", "readyReplicas"); err == nil {
			c.DaemonSet, c.DaemonSetFound, c.Deployment, c.Tenant = daemonSet, daemonSetFound, deployment, true
		}
	}
	if at := answered.Load(); at != nil {
		return *at, err
	}
	return time.Time{}, err
}

// ready reads status.<field> of the agents' object of resource, and whether
// it exists, within Silence and before bound.
func (g *Gate) ready(ctx context.Context, bound time.Time, resource, field string) (int32, bool, error) {
	ctx, cancel := context.WithDeadline(ctx, earlier(time.Now().Add(Silence), bound))
	defer cancel()
	body, err := g.Tenant.Do(ctx, g.Tenant.Get().AbsPath(agentsPath+resource, agentsName))
	if apierrors.IsNotFound(err) {
		return 0, false, nil
	}
	n, err := tenantclient.Decode(body, err, func(body []byte) (*int32, error) { return statusField(body, field) })
	if err != nil {
		return 0, false, fmt.Errorf("%s/%s: %w", resource, agentsName, err)
	}
	return *n, true, nil
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// statusField is the projection of an object to status.<field>, absent as 0.
func statusField(body []byte, field string) (*int32, error) {
	n := new(int32)
	err := jsonscan.Walk("the object", body, func(key, value []byte) error {
		if string(key) != "status" {
			return nil
		}
		return jsonscan.Walk("status", value, func(key, value []byte) error {
			if string(key) != field {
				return nil
			}
			read, err := jsonscan.Integer("status."+field, value, maxReady)
			if err != nil || read == nil {
				return err
			}
			if *read < 0 {
				return jsonscan.NotA("status."+field, "a count")
			}
			*n = *read
			return nil
		})
	})
	return n, err
}
