// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package helper is the first process of an etcd container.
// It decides whether etcd starts, runs it as its child, answers for it, and ends it.
package helper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.etcd.io/etcd/client/pkg/v3/transport"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	ExitUsage = 64
	ExitFault = 70
	exitTold  = 128 + int(syscall.SIGTERM)
)

type Config struct {
	// ControlPlane and Pod are UIDs.
	ControlPlane, Pod string
	// Word is the file of the word, and Own the directory of what the pod itself remembers.
	Word, Own string
	// Page is the address that the helper listens on.
	Page string
	// Members are the client addresses of all pods that the StatefulSet can have, with commas between them.
	Members string
	// Etcd is etcd's binary and its flags.
	Etcd []string
}

type times struct {
	// look is for the word while etcd runs, table for a start that waits, and hurry for a word or a member that is under way.
	look, table, hurry time.Duration
	// dial and list bound a question to another member.
	dial, list time.Duration
	// ask, serve and cut are an etcd's from SIGTERM on, and with them a pod's grace of 45 s has 10 s left.
	ask, serve, cut time.Duration
	// mute is how long an etcd that has not answered yet counts as alive.
	mute time.Duration
	// trial bounds a trial, and keys its question for the number of keys.
	trial, keys time.Duration
}

var figures = times{
	look: time.Second, table: 500 * time.Millisecond, hurry: 100 * time.Millisecond,
	dial: 500 * time.Millisecond, list: 1500 * time.Millisecond,
	// Clients come to a pod that ends until kube-proxy writes its rules anew, once in a minSyncPeriod, and serve outlasts one of 10 s
	// (https://kubernetes.io/docs/reference/networking/virtual-ips/#minsyncperiod).
	ask: time.Second, serve: 13500 * time.Millisecond, cut: 20 * time.Second,
	mute:  time.Hour,
	trial: time.Hour, keys: 10 * time.Second,
}

type Helper struct {
	cfg              Config
	name, data, peer string
	// quota is etcd's --quota-backend-bytes, and empty where etcd has none.
	quota   string
	metrics *url.URL
	others  []*url.URL
	// clients and peers are the addresses of a trial's etcd.
	clients, peers *url.URL
	free           func(dir string) (uint64, error)
	tls            transport.TLSInfo
	log            *slog.Logger
	times          times
	stdout, stderr *os.File
	transport      http.RoundTripper
	proxy          *httputil.ReverseProxy
	seen           seen
	// last is the ID of the last word, also once it is taken off.
	last string
	// silent counts the looks since the last answer, and said is what that answer makes of the volume, whatever word lies there.
	// It is empty before the first answer, beside the listed member's own data, beside a broken log, and once etcd has run or a swap has brought other data.
	silent int
	said   etcdpage.Page
	failed failure

	mu   sync.Mutex
	page etcdpage.Page
	runs *running
}

// running is what the probes ask about the etcd that runs.
type running struct {
	since                   time.Time
	noted, answered, leaves bool
}

// New refuses a command line that the helper does not understand.
func New(cfg Config, log *slog.Logger) (*Helper, error) {
	if _, _, err := net.SplitHostPort(cfg.Page); err != nil {
		return nil, fmt.Errorf("--page: %w", err)
	}
	flags, err := etcdFlags(cfg.Etcd)
	if err != nil {
		return nil, err
	}
	peer, err := address("etcd's --initial-advertise-peer-urls", flags["initial-advertise-peer-urls"], "https", "http")
	if err != nil {
		return nil, err
	}
	metrics, err := address("etcd's --listen-metrics-urls", flags["listen-metrics-urls"], "http")
	if err != nil {
		return nil, err
	}
	others, err := others(cfg.Members, flags["advertise-client-urls"])
	if err != nil {
		return nil, err
	}
	h := &Helper{
		cfg: cfg, name: flags["name"], data: filepath.Clean(flags["data-dir"]), peer: peer.String(), quota: flags[quotaFlag], metrics: metrics,
		clients: loopback(etcdpage.PortTrialClients), peers: loopback(etcdpage.PortTrialPeers), free: free,
		others: others, tls: transport.TLSInfo{CertFile: flags["cert-file"], KeyFile: flags["key-file"], TrustedCAFile: flags["trusted-ca-file"]},
		log: log, times: figures, stdout: os.Stdout, stderr: os.Stderr,
		page: etcdpage.Page{Pod: cfg.Pod, Understands: etcdpage.Understands},
		// The kubelet gives a probe 15 s.
		transport: &http.Transport{ResponseHeaderTimeout: 10 * time.Second},
	}
	h.proxy = &httputil.ReverseProxy{
		Rewrite:        func(r *httputil.ProxyRequest) { r.SetURL(metrics) },
		Transport:      h.transport,
		ModifyResponse: h.answered,
		ErrorHandler:   h.unanswered,
		ErrorLog:       slog.NewLogLogger(log.Handler(), slog.LevelInfo),
	}
	return h, nil
}

const quotaFlag = "quota-backend-bytes"

// etcdFlags are those of etcd's flags that the helper goes by, and only quotaFlag can be missing.
func etcdFlags(etcd []string) (map[string]string, error) {
	if len(etcd) == 0 {
		return nil, errors.New("etcd's binary and its flags follow --")
	}
	asked, read := []string{
		"name", "data-dir", "initial-advertise-peer-urls", "listen-metrics-urls", "advertise-client-urls", "cert-file", "key-file", "trusted-ca-file",
	}, map[string]string{}
	for i := 1; i < len(etcd); i++ {
		name, value, whole := strings.Cut(strings.TrimLeft(etcd[i], "-"), "=")
		if !strings.HasPrefix(etcd[i], "-") {
			continue
		}
		switch name {
		case "initial-cluster", "initial-cluster-state", "initial-cluster-token":
			return nil, fmt.Errorf("etcd's --%s is the helper's to give", name)
		case "wal-dir", "config-file", "force-new-cluster":
			// The first two put the log or the flags where the helper does not look, and the third begins a new cluster on old data
			// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdmain/config.go#L111,
			// https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/config.go#L768).
			return nil, fmt.Errorf("the helper starts no etcd with --%s", name)
		}
		if name != quotaFlag && !slices.Contains(asked, name) {
			continue
		}
		if read[name] != "" {
			return nil, fmt.Errorf("etcd's --%s stands there twice", name)
		}
		if !whole && i+1 < len(etcd) {
			i++
			value = etcd[i]
		}
		read[name] = value
	}
	for _, name := range asked {
		if read[name] == "" {
			return nil, fmt.Errorf("etcd's --%s is missing", name)
		}
	}
	return read, nil
}

func address(of, value string, schemes ...string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil || !slices.Contains(schemes, u.Scheme) || u.Port() == "" || strings.Contains(value, ",") {
		return nil, fmt.Errorf("%s is to be one %s://<host>:<port>, and is %q", of, schemes[0], value)
	}
	return u, nil
}

// Run returns what the termination message says and the exit code, once told is done or etcd has ended.
func (h *Helper) Run(told context.Context) (etcdpage.Page, int) {
	listener, err := (&net.ListenConfig{}).Listen(context.WithoutCancel(told), "tcp", h.cfg.Page)
	if err != nil {
		return h.fault(err)
	}
	web := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	broken := make(chan error, 1)
	go func() { broken <- web.Serve(listener) }()
	defer func() { _ = web.Close() }()
	for told.Err() == nil {
		l := h.look(told)
		switch {
		case told.Err() != nil:
			continue
		case l != nil && l.trial != nil:
			if err := h.try(told, broken, l.trial); err != nil {
				return h.fault(err)
			}
			continue
		case l != nil:
			if page, code := h.run(told, broken, l); page.Ended != nil {
				return page, code
			}
			continue
		}
		wait := h.times.table
		if underWay(h.current().State) {
			wait = h.times.hurry
		}
		select {
		case <-told.Done():
		case err := <-broken:
			return h.fault(err)
		case <-time.After(wait):
		}
	}
	return h.end(etcdpage.Ended{Who: etcdpage.EndedHelper, Reason: "the helper was told to end"}, exitTold)
}

// run ends with the member's etcd, and the helper with it, but for an etcd that it ends for a word: that page has no Ended.
func (h *Helper) run(told context.Context, broken <-chan error, l *launch) (etcdpage.Page, int) {
	h.silent, h.said = 0, etcdpage.Page{}
	// @todo: every listener of etcd is a Multipath TCP one until etcd-io/etcd#22683 is settled (todo.md).
	// @todo: etcd stands still when nobody takes its output, until etcd-io/etcd#22326 is mended (todo.md).
	etcd := exec.CommandContext(context.WithoutCancel(told), h.cfg.Etcd[0], slices.Concat(h.cfg.Etcd[1:], l.flags)...) //nolint:gosec // G204: etcd's command line is the helper's own
	etcd.Stdout, etcd.Stderr = h.stdout, h.stderr
	h.log.InfoContext(told, "etcd starts", "flags", l.flags)
	if err := etcd.Start(); err != nil {
		return h.fault(err)
	}
	ended := make(chan struct{})
	go func() {
		_ = etcd.Wait()
		close(ended)
	}()
	h.probed(&running{since: time.Now()})
	for {
		leaves, fault := h.follow(l)
		wait := h.times.look
		if l.data == nil {
			wait = h.times.hurry
		}
		if fault == nil && !leaves {
			select {
			case <-ended:
				if told.Err() == nil {
					return h.died(etcd.ProcessState)
				}
			case <-told.Done():
			case fault = <-broken:
			case <-time.After(wait):
				continue
			}
		}
		h.probes(func(r *running) { r.leaves = true })
		if leaves {
			h.log.InfoContext(told, "etcd is ended for a word", "word", h.seen.id)
			h.say(etcdpage.Page{State: etcdpage.StateTrying, Word: h.last, Waits: "etcd's end", Cluster: &l.data.cluster})
			h.stop(etcd, ended, true)
			h.probed(nil)
			return h.current(), 0
		}
		reason := h.stop(etcd, ended, fault == nil)
		if fault != nil && told.Err() == nil {
			return h.fault(fault)
		}
		return h.end(etcdpage.Ended{Who: etcdpage.EndedHelper, Reason: "the helper was told to end, and " + reason}, exitTold)
	}
}

// follow keeps the notes and the page while etcd runs, and says whether etcd ends for a word that holds.
// Its error ends etcd and the helper.
func (h *Helper) follow(l *launch) (leaves bool, err error) {
	// A file that cannot be read now says something at the next look.
	_ = h.readWord()
	if l.data == nil {
		// An error is the end of a log that etcd writes at this moment, and the next look goes further.
		l.data, _ = ownerOf(filepath.Join(h.member(), "wal"))
	}
	page := etcdpage.Page{State: etcdpage.StateRuns, Word: h.last}
	if l.data == nil {
		page.Waits = "etcd's first data"
		h.say(page)
		return false, nil
	}
	// etcd takes the ID that its peers give for its address, and one that lags, or a learner added meanwhile, gives another
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/bootstrap.go#L331-L347).
	if l.joins != 0 && l.data.member != l.joins {
		return false, fmt.Errorf("etcd has joined as the member %s, and the word is for the learner %s", l.data.member, l.joins)
	}
	page.Cluster = &l.data.cluster
	if h.made(l.data) && !slices.Contains(l.words, h.seen.id) {
		l.words, l.noted = append(l.words, h.seen.id), false
	}
	holds, failed := h.judge(l.words, l.data)
	joins := holds && h.seen.word.From == etcdpage.FromCluster
	if joins {
		failed = fmt.Errorf("etcd runs as the member %s, and the word is for the learner %s", l.data.member, h.seen.word.Source)
	}
	if failed != nil {
		page.Failed = failed.Error()
	}
	if !l.noted {
		h.probes(func(r *running) { r.noted = false })
		// A word that is noted before its data is on the disk would after a power loss be obeyed without any.
		waits, err := "etcd's log to be on the disk", flushLog(filepath.Join(h.member(), "wal"))
		if err == nil {
			waits, err = noteFile+" to be written", h.note(l.words)
		}
		if err != nil {
			// Without both notes the word would be obeyed again on an emptied volume, so the cluster is none to rely on yet.
			page.Cluster = nil
			page.Failed, page.Waits = err.Error(), waits
		}
		l.noted = err == nil
		h.probes(func(r *running) { r.noted = l.noted })
	}
	// An etcd whose own word is in no note yet runs on, since nothing would name that word later.
	if holds && !joins && l.noted {
		return true, nil
	}
	h.say(page)
	return false, nil
}

// note writes the claim's first: the pod's own goes with the pod, and the claim stays.
func (h *Helper) note(words []string) error {
	n := note{ControlPlane: h.cfg.ControlPlane, Member: h.name, Words: words}
	if err := n.keep(h.claim()); err != nil {
		return err
	}
	return n.keep(h.cfg.Own)
}

// begun marks the claim's note, where there is one.
func (h *Helper) begun() error {
	n, err := readNote(h.claim())
	if n == nil {
		return err
	}
	n.Begun = true
	return n.keep(h.claim())
}

// stop ends etcd, after a time of serving on where gently is asked and etcd is ready, and says how it went.
func (h *Helper) stop(etcd *exec.Cmd, ended <-chan struct{}, gently bool) string {
	if gently && h.ready() {
		select {
		case <-ended:
		case <-time.After(h.times.serve):
		}
	}
	// @todo: etcd waits here up to 7 s for its clients' watches, which end only with it, until it ends them itself (todo.md)
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/etcd.go#L437-L448).
	_ = etcd.Process.Signal(syscall.SIGTERM)
	select {
	case <-ended:
		return "etcd has ended"
	case <-time.After(h.times.cut):
	}
	_ = etcd.Process.Kill()
	<-ended
	return fmt.Sprintf("etcd was cut after %s", h.times.cut)
}

func (h *Helper) died(etcd *os.ProcessState) (etcdpage.Page, int) {
	if status, ok := etcd.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return h.end(etcdpage.Ended{Who: etcdpage.EndedEtcd, Signal: int(status.Signal())}, 128+int(status.Signal()))
	}
	return h.end(etcdpage.Ended{Who: etcdpage.EndedEtcd, Code: new(etcd.ExitCode())}, etcd.ExitCode())
}

func (h *Helper) fault(err error) (etcdpage.Page, int) {
	return h.end(etcdpage.Ended{Who: etcdpage.EndedHelper, Reason: err.Error()}, ExitFault)
}

func (h *Helper) end(ended etcdpage.Ended, code int) (etcdpage.Page, int) {
	page := h.current()
	page.Ended = &ended
	h.log.Info("the helper ends", "code", code, "ended", ended)
	return page, code
}

func (h *Helper) current() etcdpage.Page {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.page
}

func (h *Helper) say(page etcdpage.Page) {
	page.Pod, page.Understands = h.cfg.Pod, etcdpage.Understands
	page.Failed = strings.Join(strings.Fields(page.Failed), " ")
	h.mu.Lock()
	defer h.mu.Unlock()
	if !reflect.DeepEqual(h.page, page) {
		h.log.Info("the page changes", "page", page)
	}
	h.page = page
}

func (h *Helper) probed(etcd *running) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs = etcd
}

func (h *Helper) probes(change func(*running)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runs != nil {
		change(h.runs)
	}
}

// The kubelet shares 12 KiB among the containers of a pod, and half of a JSON object is none: 2,048 bytes are the share of each of six
// (https://kubernetes.io/docs/tasks/debug/debug-application/determine-reason-pod-failure/#customizing-the-termination-message).
const longest = 2047

// Message is the page as a termination message, with Failed cut where the whole would be too long.
func Message(page etcdpage.Page) ([]byte, error) {
	raw, err := json.Marshal(page)
	if err != nil || len(raw) <= longest {
		return raw, err
	}
	letters := []rune(page.Failed)
	cut := func(kept int) ([]byte, error) {
		page.Failed = string(letters[:kept]) + "…"
		return json.Marshal(page)
	}
	return cut(sort.Search(len(letters), func(kept int) bool {
		raw, err := cut(kept + 1)
		return err != nil || len(raw) > longest
	}))
}
