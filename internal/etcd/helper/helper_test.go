// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	controlPlane = "5b0a7c1e-6a56-4c0e-9d0f-2f1f6ad0a7f4"
	wordA        = "0b8a5f0e-6d0e-4c53-9f6e-1f2d3c4b5a69"
	wordB        = "1c9b6a1f-7e1f-4d64-8a7f-2a3e4d5c6b7a"
	within       = time.Minute
)

const spawnEnv = "LODIA_ETCD_HELPER_TEST_SPAWN"

func TestMain(m *testing.M) {
	wal.SegmentSizeBytes = 64 << 10
	if raw := os.Getenv(spawnEnv); raw != "" && len(os.Args) == 1 {
		os.Exit(spawned(raw))
	}
	if len(os.Args) == 3 && os.Args[1] == "revision" {
		os.Exit(asked(os.Args[2]))
	}
	os.Exit(m.Run())
}

type member struct {
	t      *testing.T
	name   string
	cfg    Config
	times  times
	claim  string
	starts string
	client string
	etcd   string
	output string
	tls    *testetcd.TLS
	trial  ports
	free   func(string) (uint64, error)
	run    *run
}

type ports struct {
	Clients, Peers int
}

func (p ports) of(h *Helper) {
	h.clients, h.peers = loopback(p.Clients), loopback(p.Peers)
}

var quick = times{
	look: 50 * time.Millisecond, table: 50 * time.Millisecond, hurry: 10 * time.Millisecond, dial: figures.dial, list: figures.list,
	ask: time.Second, cut: 10 * time.Second, mute: figures.mute, trial: figures.trial, keys: figures.keys,
}

type run struct {
	helper *Helper
	tell   context.CancelFunc
	done   chan struct{}
	page   etcdpage.Page
	code   int
}

const (
	runs     = `exec "$ETCD" "$@"`
	restores = `exec "$ETCDUTL" "$@"`
)

func newMember(t *testing.T) *member {
	t.Helper()
	return memberOn(t, "127.0.0.1", runs, testetcd.EngineBinary(t))
}

func memberOn(t *testing.T, host, script, binary string) *member {
	t.Helper()
	return newTenant(t, host).member(t, 0, script, binary)
}

type tenant struct {
	host           string
	tls            *testetcd.TLS
	clients, peers []string
}

func newTenant(t *testing.T, host string) *tenant {
	t.Helper()
	all := &tenant{host: host, tls: testetcd.NewTLS(t)}
	for range 3 {
		all.clients = append(all.clients, "https://"+net.JoinHostPort(host, testetcd.Port(t, host)))
		all.peers = append(all.peers, "https://"+net.JoinHostPort(host, testetcd.Port(t, host)))
	}
	return all
}

func (all *tenant) member(t *testing.T, ordinal int, script, binary string) *member {
	t.Helper()
	dir := t.TempDir()
	m := &member{
		t: t, name: "cp-etcd-" + strconv.Itoa(ordinal), claim: filepath.Join(dir, "claim"), starts: filepath.Join(dir, "starts"), output: filepath.Join(dir, "output"),
		client: all.clients[ordinal], etcd: "http://" + net.JoinHostPort(all.host, testetcd.Port(t, all.host)), tls: all.tls,
		times: quick, trial: ports{port(t), port(t)}, free: free,
	}
	m.cfg = Config{
		ControlPlane: controlPlane, Pod: "pod-1", Word: filepath.Join(dir, "word"), Own: filepath.Join(dir, "own"),
		Page: net.JoinHostPort(all.host, testetcd.Port(t, all.host)), Members: strings.Join(all.clients, ","),
		Etcd: []string{
			filepath.Join(dir, "etcd"), "--name=" + m.name, "--data-dir=" + filepath.Join(m.claim, "etcd"),
			"--listen-client-urls=" + m.client, "--advertise-client-urls", m.client,
			"--listen-peer-urls=" + all.peers[ordinal], "--initial-advertise-peer-urls=" + all.peers[ordinal],
			"--listen-metrics-urls", m.etcd, "--unsafe-no-fsync", "--strict-reconfig-check=false",
			"--cert-file=" + all.tls.Cert, "--key-file=" + all.tls.Key, "--trusted-ca-file=" + all.tls.CACert, "--client-cert-auth=true",
			"--peer-cert-file=" + all.tls.Cert, "--peer-key-file=" + all.tls.Key, "--peer-trusted-ca-file=" + all.tls.CACert, "--peer-client-cert-auth=true",
		},
	}
	for _, d := range []string{m.claim, m.cfg.Own} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	m.stands("etcd", script, binary)
	m.stands("etcdutl", restores, binary)
	t.Cleanup(func() {
		if m.run != nil {
			m.run.tell()
			if m.run.helper.current().State == etcdpage.StateRuns {
				m.signal(syscall.SIGKILL)
			}
			m.ended()
		}
		if t.Failed() {
			out, _ := os.ReadFile(m.output)
			t.Logf("the end of the output:\n%s", out[max(0, len(out)-16<<10):])
		}
	})
	return m
}

func port(t *testing.T) int {
	t.Helper()
	n, err := strconv.Atoi(testetcd.Port(t, "127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func (m *member) stands(name, script, etcd string) {
	m.t.Helper()
	dir := filepath.Dir(m.claim)
	record := map[string]string{"etcd": m.starts, "etcdutl": filepath.Join(dir, "restores")}[name]
	lines := fmt.Sprintf("#!/bin/sh\nETCD='%s'\nETCDUTL='%s'\nDIR='%s'\n{ echo; echo \"$$ $*\"; } >> '%s'\n%s\n", etcd, filepath.Join(filepath.Dir(etcd), "etcdutl"), dir, record, script)
	if err := os.WriteFile(filepath.Join(dir, name), []byte(lines), 0o700); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) prepare() (*Helper, context.Context) {
	m.t.Helper()
	out, err := os.OpenFile(m.output, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		m.t.Fatal(err)
	}
	m.t.Cleanup(func() { _ = out.Close() })
	h, err := New(m.cfg, slog.New(slog.NewJSONHandler(out, nil)))
	if err != nil {
		m.t.Fatal(err)
	}
	h.times, h.stdout, h.stderr, h.free = m.times, out, out, m.free
	m.trial.of(h)
	told, tell := context.WithCancel(context.Background())
	m.run = &run{helper: h, tell: tell, done: make(chan struct{})}
	return h, told
}

func (m *member) start() {
	m.t.Helper()
	m.launch()
	eventually(m.t, "the page answers", func() bool {
		select {
		case <-m.run.done:
			if heldByAFork := strings.Contains(m.run.page.Ended.Reason, "address already in use"); heldByAFork {
				m.launch()
			}
			return false
		default:
		}
		_, err := m.ask(etcdpage.StartPath)
		return err == nil
	})
}

func (m *member) launch() {
	m.t.Helper()
	h, told := m.prepare()
	r := m.run
	go func() {
		defer close(r.done)
		r.page, r.code = h.Run(told)
	}()
}

func (m *member) ended() (etcdpage.Page, int) {
	m.t.Helper()
	r := m.run
	m.run = nil
	select {
	case <-r.done:
	case <-time.After(within):
		r.tell()
		m.signal(syscall.SIGKILL)
		closes(m.t, "the helper ends once its etcd is killed", r.done)
		m.t.Errorf("the helper had not ended after %s", within)
	}
	return r.page, r.code
}

func (m *member) stop() (etcdpage.Page, int) {
	m.t.Helper()
	m.run.tell()
	return m.ended()
}

type answer struct {
	code int
	body string
}

func (m *member) ask(path string) (answer, error) {
	return get("http://" + m.cfg.Page + path)
}

func get(url string) (answer, error) {
	client := http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	res, err := client.Get(url)
	if err != nil {
		return answer{}, err
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	return answer{res.StatusCode, string(body)}, err
}

func (m *member) says(path string, code int) {
	m.t.Helper()
	got, err := m.ask(path)
	if err != nil || got.code != code {
		m.t.Errorf("%s answers %d %q, %v, want %d", path, got.code, got.body, err, code)
	}
}

func (m *member) page() etcdpage.Page {
	m.t.Helper()
	got, err := m.ask(etcdpage.StartPath)
	if err != nil {
		m.t.Fatal(err)
	}
	var page etcdpage.Page
	if err := json.Unmarshal([]byte(got.body), &page); err != nil {
		m.t.Fatalf("%q: %v", got.body, err)
	}
	return page
}

func (m *member) await(state etcdpage.State) etcdpage.Page {
	m.t.Helper()
	var page etcdpage.Page
	eventually(m.t, "the page says "+string(state), func() bool {
		page = m.page()
		return page.State == state
	})
	return page
}

func (m *member) awaitReady() {
	m.t.Helper()
	eventually(m.t, "the member is ready", func() bool {
		got, err := m.ask(readyPath)
		return err == nil && got.code == http.StatusOK
	})
}

func (m *member) say(word string) {
	m.t.Helper()
	if err := os.WriteFile(m.cfg.Word+".new", []byte(word), 0o600); err != nil {
		m.t.Fatal(err)
	}
	if err := os.Rename(m.cfg.Word+".new", m.cfg.Word); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) hides() {
	m.t.Helper()
	if err := os.Symlink(m.cfg.Own, m.cfg.Word+".new"); err != nil {
		m.t.Fatal(err)
	}
	if err := os.Rename(m.cfg.Word+".new", m.cfg.Word); err != nil {
		m.t.Fatal(err)
	}
}

func empty(id string, goes bool) string {
	if goes {
		return `{"id":"` + id + `","from":"empty","go":true}`
	}
	return `{"id":"` + id + `","from":"empty"}`
}

func (m *member) cluster(id string) etcdpage.ID {
	h, err := New(m.cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		m.t.Fatal(err)
	}
	return etcdpage.Word{ID: id}.Cluster(m.cfg.ControlPlane, h.peer)
}

func (m *member) launches() []string {
	m.t.Helper()
	return m.recorded("starts")
}

func (m *member) recorded(name string) []string {
	m.t.Helper()
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(m.claim), name))
	if err != nil && !os.IsNotExist(err) {
		m.t.Fatal(err)
	}
	lines := slices.Collect(strings.Lines(string(raw)))
	return slices.DeleteFunc(lines, func(line string) bool { return line == "\n" })
}

func (m *member) pid() int {
	m.t.Helper()
	launches := m.launches()
	if len(launches) == 0 {
		return 0
	}
	pid, err := strconv.Atoi(strings.Fields(launches[len(launches)-1])[0])
	if err != nil {
		m.t.Fatal(err)
	}
	return pid
}

func (m *member) signal(s syscall.Signal) {
	m.t.Helper()
	if pid := m.pid(); pid > 0 {
		_ = syscall.Kill(pid, s)
	}
}

func (m *member) dial() *clientv3.Client {
	m.t.Helper()
	credentials, err := m.tls.Client()
	if err != nil {
		m.t.Fatal(err)
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{m.client}, TLS: credentials, Logger: zap.NewNop()})
	if err != nil {
		m.t.Fatal(err)
	}
	m.t.Cleanup(func() { _ = c.Close() })
	return c
}

func (m *member) born() {
	m.t.Helper()
	m.say(empty(wordA, true))
	m.start()
	m.awaitReady()
}

func (m *member) put() {
	m.t.Helper()
	if _, err := m.dial().Put(soon(m.t), "/held", "1"); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) brokeOff(head bool) {
	m.t.Helper()
	m.born()
	m.put()
	m.stop()
	log := filepath.Join(m.claim, "etcd", "member", "wal")
	m.remove(log)
	if head {
		if err := makeLog(m.t, log).Close(); err != nil {
			m.t.Fatal(err)
		}
	}
}

func (m *member) noted(dir string, want ...string) {
	m.t.Helper()
	n, err := readNote(dir)
	if err != nil || n == nil || n.ControlPlane != m.cfg.ControlPlane || n.Member != m.name || n.Begun || !slices.Equal(n.Words, want) {
		m.t.Errorf("%s in %s says %+v, %v, want the words %v and no start that is under way", noteFile, dir, n, err, want)
	}
}

func (m *member) notes(dir string, words ...string) {
	m.t.Helper()
	if err := (note{ControlPlane: m.cfg.ControlPlane, Member: "cp-etcd-0", Words: words}).keep(dir); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) remove(names ...string) {
	m.t.Helper()
	for _, name := range names {
		if err := os.RemoveAll(name); err != nil {
			m.t.Fatal(err)
		}
	}
}

func sums(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return err
		}
		files[path] = "a directory"
		if d.IsDir() {
			return nil
		}
		raw, err := os.ReadFile(path)
		files[path] = fmt.Sprintf("%x", sha256.Sum256(raw))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func (m *member) unchanged(before map[string]string) {
	m.t.Helper()
	if after := sums(m.t, m.claim); !maps.Equal(before, after) {
		m.t.Errorf("the claim held\n%v\nand holds\n%v", before, after)
	}
}

func closes(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(within):
		t.Fatalf("not within %s: %s", within, what)
	}
}

func eventually(t *testing.T, what string, holds func() bool) {
	t.Helper()
	for end := time.Now().Add(within); !holds(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not within %s: %s", within, what)
		}
	}
}
