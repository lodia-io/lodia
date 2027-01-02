// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	livePath    = "/livez"
	readyPath   = "/readyz"
	metricsPath = "/metrics"
)

func (h *Helper) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	page, runs := h.page, h.runs != nil
	var etcd running
	if runs {
		etcd = *h.runs
	}
	h.mu.Unlock()
	switch path := r.URL.Path; {
	case path == etcdpage.StartPath:
		raw, err := json.Marshal(page)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	case !runs && path == livePath:
		_, _ = fmt.Fprintln(w, "etcd does not run, and the helper waits")
	case !runs:
		http.Error(w, "etcd does not run", http.StatusServiceUnavailable)
	case path == readyPath && etcd.leaves:
		http.Error(w, "the member ends", http.StatusServiceUnavailable)
	case path == readyPath && !etcd.noted:
		http.Error(w, noteFile+" is not written yet", http.StatusServiceUnavailable)
	case path == livePath || path == readyPath || path == metricsPath:
		h.proxy.ServeHTTP(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *Helper) answered(*http.Response) error {
	h.probes(func(r *running) { r.answered = true })
	return nil
}

func (h *Helper) unanswered(w http.ResponseWriter, r *http.Request, err error) {
	h.mu.Lock()
	mute := h.runs == nil || !h.runs.answered && time.Since(h.runs.since) < h.times.mute
	h.mu.Unlock()
	if r.URL.Path == livePath && mute {
		_, _ = fmt.Fprintln(w, "etcd has not answered yet")
		return
	}
	http.Error(w, err.Error(), http.StatusServiceUnavailable)
}

// ready says whether etcd serves its clients, by its own word.
func (h *Helper) ready() bool {
	ctx, cancel := context.WithTimeout(context.Background(), h.times.ask)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.metrics.JoinPath(readyPath).String(), nil)
	if err != nil {
		return false
	}
	response, err := h.transport.RoundTrip(request)
	if err != nil {
		return false
	}
	_ = response.Body.Close()
	return response.StatusCode == http.StatusOK
}
