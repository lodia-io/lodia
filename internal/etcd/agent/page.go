// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
)

const askedKept = time.Hour

type request struct {
	id        string
	scheduled bool
	taken     time.Time
	saving    bool
	done      string
	ended     time.Time
}

func (r *request) open() bool { return r.done == "" }

func (r *request) page(fails *etcdpage.Failure) etcdpage.Asked {
	asked := etcdpage.Asked{Taken: r.taken.Truncate(time.Second), Saving: r.saving}
	if r.scheduled {
		asked.As = etcdpage.AsScheduled
	}
	if r.open() {
		asked.Failed = fails
	} else {
		asked.Done = &etcdpage.Done{Object: r.done}
	}
	return asked
}

func onlyOpen(all []*request) []*request {
	return slices.DeleteFunc(all, func(r *request) bool { return !r.saving })
}

func (a *Agent) waiting() []*request {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state.requests = slices.DeleteFunc(a.state.requests, func(r *request) bool { return r.done != "" && a.now().Sub(r.ended) >= askedKept })
	return slices.DeleteFunc(slices.Clone(a.state.requests), func(r *request) bool { return !r.open() })
}

// serve listens anew after each failure, with the certificates that are there then.
func (a *Agent) serve(ctx context.Context) {
	said := ""
	for ctx.Err() == nil {
		err := a.listen(ctx)
		if ctx.Err() == nil && err.Error() != said {
			said = err.Error()
			a.log.WarnContext(ctx, "the page is not served", "error", said)
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (a *Agent) listen(ctx context.Context) error {
	pair, ca, err := a.cfg.Files.read()
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", a.cfg.Page)
	if err != nil {
		return err
	}
	web := &http.Server{
		Handler:           a.handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ErrorLog:          slog.NewLogLogger(a.log.Handler(), slog.LevelInfo),
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13,
			// Who may talk to etcd may ask for a save, and nobody else.
			ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca,
		},
	}
	stop := context.AfterFunc(ctx, func() { _ = web.Close() })
	defer stop()
	defer func() { _ = web.Close() }()
	return web.ServeTLS(listener, "", "")
}

func (a *Agent) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+etcdpage.SavesPath, func(w http.ResponseWriter, _ *http.Request) {
		raw, err := json.Marshal(a.page())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
	mux.HandleFunc("PUT "+etcdpage.SavesPath+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !etcdpage.ValidID(id) {
			http.Error(w, "the ID of a request is 1 to 63 lower-case letters, digits and hyphens with a letter or a digit at both ends", http.StatusBadRequest)
			return
		}
		scheduled, err := asScheduled(r.URL.RawQuery)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		code, words := a.take(id, scheduled)
		w.WriteHeader(code)
		_, _ = fmt.Fprintln(w, words)
	})
	return mux
}

// asScheduled refuses each parameter that it does not know, so that nobody takes a save for more than it is.
func asScheduled(query string) (bool, error) {
	parameters, err := url.ParseQuery(query)
	if err != nil {
		return false, fmt.Errorf("the parameters: %w", err)
	}
	for name, values := range parameters {
		if name != "as" {
			return false, fmt.Errorf("the parameter %q is not known", name)
		}
		if len(values) != 1 || values[0] != etcdpage.AsScheduled {
			return false, fmt.Errorf("the parameter \"as\" is %s, once, or is left out", etcdpage.AsScheduled)
		}
	}
	return len(parameters) > 0, nil
}

// take answers a request, and one that was asked before is the same one.
func (a *Agent) take(id string, scheduled bool) (code int, words string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	i := slices.IndexFunc(a.state.requests, func(r *request) bool { return r.id == id })
	switch {
	case i >= 0 && a.state.requests[i].scheduled != scheduled:
		return http.StatusBadRequest, "a request with this ID and another \"as\" was asked before"
	case !a.state.view.leads:
		return http.StatusConflict, "the member does not lead"
	case i < 0:
		a.state.requests = append(a.state.requests, &request{id: id, scheduled: scheduled, taken: a.wall()})
	case a.state.requests[i].done != "":
		return http.StatusOK, "done"
	}
	return http.StatusAccepted, "taken"
}

func (a *Agent) page() etcdpage.Saves {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := &a.state
	own := a.cfg.Store.own()
	page := etcdpage.Saves{
		Pod: a.cfg.Pod, Understands: etcdpage.UnderstandsRequests,
		Leads: s.view.leads, Silent: s.silent.Truncate(time.Second),
		Store: etcdpage.SavesIn{Endpoint: own.Endpoint, Bucket: own.Bucket, Prefix: own.Prefix},
		Read:  s.known != nil,
		Failed: etcdpage.Failures{
			Store: s.failed.store.page(), Save: s.failed.save.page(), Retention: s.failed.retention.page(), Uploads: s.failed.uploads.page(),
		},
		Waits: s.waits,
	}
	if s.answered {
		page.Member, page.Cluster = new(s.view.member), new(s.view.cluster)
	}
	if s.saving != nil {
		page.Saving = new(*s.saving)
	}
	if d := s.known; d != nil {
		page.Current = d.current
		_, page.Due = a.plan.next(d, s.took, a.wall())
		page.Due = page.Due.Truncate(time.Second)
		if newest, ok := d.newest(); ok {
			page.Newest = &etcdpage.Saved{Object: newest.Key(), Revision: newest.Revision, Time: newest.Time, Cause: string(newest.Cause)}
			if page.Newest.Object == s.last.Object {
				page.Newest = new(s.last)
			}
		}
	}
	for _, r := range s.requests {
		if page.Asked == nil {
			page.Asked = map[string]etcdpage.Asked{}
		}
		page.Asked[r.id] = r.page(cmp.Or(page.Failed.Store, page.Failed.Save))
	}
	return page
}
