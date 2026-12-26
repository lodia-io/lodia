// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package konnectivitygate is the init container that holds the start of kube-apiserver until the konnectivity-server beside it has the tenant's ready agents, or Bound has passed
// (docs/decisions/konnectivity.md).
package konnectivitygate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	// Bound counts from the start of konnectivity-server when that is earlier than the gate's own, so that a gate that restarts gets no second minute.
	Bound = 60 * time.Second
	// MetricsEvery is how often the gate asks konnectivity-server, and also the tenant while that does not answer.
	MetricsEvery = 250 * time.Millisecond
	TenantEvery  = time.Second
	// Silence is how long the tenant's API may give no answer before the gate opens, since nothing else says which agents to wait for.
	// One request may take as long, so a slow API delays the exit on the agents, too.
	Silence = 3 * time.Second
	// Refusals is how long the gate waits while every try was refused with ECONNREFUSED, as a Service without an endpoint refuses.
	// Nothing says then which agents to wait for, whether the tenant is new or lost its only replica.
	// A try that ends in anything else, or any answer, puts Silence back for good.
	Refusals = time.Second

	readyBackends = "konnectivity_network_proxy_server_ready_backends"
	processStart  = "process_start_time_seconds"
	// maxMetrics is for a page of process, Go runtime and proxy metrics.
	maxMetrics = 4 << 20
	agentsPath = "/apis/apps/v1/namespaces/kube-system/"
	agentsName = "konnectivity-agent"
)

type Reason string

const (
	Agents  Reason = "agents"
	NoAgent Reason = "no ready agent"
	// NothingAnswers is how it ends for a new tenant, and for one whose only replica is gone.
	NothingAnswers Reason = "nothing answers"
	Deadline       Reason = "deadline"
	Stopped        Reason = "stopped"
)

func TenantOptions() tenantclient.Options {
	return tenantclient.Options{Connections: 1, Timeout: Silence}
}

type Gate struct {
	// Metrics is the URL of konnectivity-server's admin page.
	Metrics string
	HTTP    *http.Client
	// Tenant is built with TenantOptions.
	Tenant *tenantclient.Client
	Log    *slog.Logger
}

type Counts struct {
	// DestHost and Default are the agents that konnectivity-server holds, by its strategies.
	DestHost, Default int
	// DaemonSet and Deployment are the ready agents that the tenant runs.
	DaemonSet, Deployment int32
	// Tenant says that the tenant gave a count or a 404 for both.
	DaemonSetFound, Tenant bool
}

type Outcome struct {
	Reason Reason
	Counts Counts
	Held   time.Duration
}

func (g *Gate) Run(ctx context.Context) Outcome {
	start := time.Now()
	earliest, lastAnswer := start, start
	onlyRefused, tried := true, false
	var c Counts
	var nextTenant time.Time
	tick := time.NewTicker(MetricsEvery)
	defer tick.Stop()
	deadline := time.NewTimer(Bound)
	defer deadline.Stop()
	outcome := func(reason Reason) Outcome {
		o := Outcome{Reason: reason, Counts: c, Held: time.Since(start)}
		g.Log.InfoContext(ctx, "done waiting for the agents", "reason", string(o.Reason), "destHost", c.DestHost, "default", c.Default,
			"daemonSetReady", c.DaemonSet, "deploymentReady", c.Deployment, "seconds", math.Round(o.Held.Seconds()*1000)/1000)
		return o
	}
	exit := func(now time.Time) Reason {
		silence := Silence
		if onlyRefused {
			silence = Refusals
		}
		switch {
		case tried && !now.Before(lastAnswer.Add(silence)):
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
			tried = true
			onlyRefused = onlyRefused && answered.IsZero() && errors.Is(err, syscall.ECONNREFUSED)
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

// holds compares each kind by a measure of its own.
// destHost counts distinct identifiers, the nodes of a DaemonSet's agents, and default counts every agent.
func holds(c Counts) bool {
	deployment := c.Default
	// Both kinds exist only while the agents' mode changes.
	if c.DaemonSetFound {
		deployment -= c.DestHost
	}
	return c.DestHost >= int(c.DaemonSet) && deployment >= int(c.Deployment)
}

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

// agents returns when the tenant's API last answered, the zero time for never.
func (g *Gate) agents(ctx context.Context, c *Counts, bound time.Time) (time.Time, error) {
	var answered atomic.Pointer[time.Time]
	// The first byte is an answer, also when the body is then cut, too long or not decoded.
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

func statusField(body []byte, field string) (*int32, error) {
	// A Deployment leaves readyReplicas out while it is 0.
	n := new(int32)
	err := jsonscan.Walk("the object", body, func(key, value []byte) error {
		if string(key) != "status" {
			return nil
		}
		return jsonscan.Walk("status", value, func(key, value []byte) error {
			if string(key) != field {
				return nil
			}
			read, err := jsonscan.Integer("status."+field, value, tenantclient.MaxNumberRaw)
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
