// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestMain(m *testing.M) {
	os.Exit(storetest.Run(m))
}

const (
	namespaceUID    = "0191a1b2-c3d4-7000-8000-000000000001"
	controlPlaneUID = "0191a1b2-c3d4-7000-8000-000000000002"
	ownPrefix       = "class/" + namespaceUID + "/controlplanes/" + controlPlaneUID
	accessKey       = "AKIAEXAMPLEOFATEST"
	secretKey       = "a-secret-access-key-of-a-test"
	hourly          = "@every 1h"
	never           = "0 0 30 2 *"
)

type clock struct {
	gone, skew atomic.Int64
	stands     atomic.Pointer[time.Time]
}

func (c *clock) now() time.Time { return time.Now().Add(time.Duration(c.gone.Load())) }

func (c *clock) wall() time.Time {
	if at := c.stands.Load(); at != nil {
		return *at
	}
	return time.Now().UTC().Round(0).Add(time.Duration(c.gone.Load() + c.skew.Load()))
}

func (c *clock) pass(d time.Duration) { c.gone.Add(int64(d)) }

func (c *clock) put(ahead time.Duration) { c.skew.Store(int64(ahead)) }

func (c *clock) standAt(at time.Time) { c.stands.Store(&at) }

type logged struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (l *logged) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logged) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func s3Files() map[string]string {
	return map[string]string{"accessKeyID": accessKey, "secretAccessKey": secretKey, "region": "us-east-1", "s3ForcePathStyle": "true"}
}

var generations atomic.Int64

func mount(t *testing.T, volume string, files map[string]string) {
	t.Helper()
	state := "..state_" + strconv.FormatInt(generations.Add(1), 10)
	if err := os.Mkdir(filepath.Join(volume, state), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, value := range files {
		if err := os.WriteFile(filepath.Join(volume, state, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := os.Readlink(filepath.Join(volume, "..data"))
	link := filepath.Join(volume, "..data_tmp")
	if err := os.Symlink(state, link); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(link, filepath.Join(volume, "..data")); err != nil {
		t.Fatal(err)
	}
	if before != "" {
		_ = os.RemoveAll(filepath.Join(volume, before))
	}
}

type world struct {
	*Agent
	t      *testing.T
	store  *storetest.S3
	clock  *clock
	log    *logged
	files  *testetcd.TLS
	client *http.Client
	told   context.CancelFunc
	ended  chan int
}

func configFor(t *testing.T, store *storetest.S3, member string, files *testetcd.TLS) Config {
	t.Helper()
	volume := t.TempDir()
	mount(t, volume, s3Files())
	return Config{
		Member: member, Files: Files{CA: files.CACert, Cert: files.Cert, Key: files.Key}, Page: "127.0.0.1:" + freePort(t), Pod: "pod-1",
		Store: Store{
			Class:     objectstore.Location{Provider: "S3", Endpoint: store.URL, Bucket: "saves", Prefix: "class"},
			Namespace: namespaceUID, ControlPlane: controlPlaneUID, Credentials: volume,
		},
		Schedule: never, Keep: 2,
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func prepare(t *testing.T, cfg Config, store *storetest.S3, files *testetcd.TLS) *world {
	t.Helper()
	w := &world{t: t, store: store, clock: &clock{}, log: &logged{}, files: files, ended: make(chan int, 1)}
	a, err := New(cfg, slog.New(slog.NewJSONHandler(w.log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	a.now, a.wall, a.every = w.clock.now, w.clock.wall, 20*time.Millisecond
	w.Agent = a
	conf, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	conf.MinVersion = tls.VersionTLS13
	w.client = &http.Client{Transport: &http.Transport{TLSClientConfig: conf}, Timeout: 10 * time.Second}
	t.Cleanup(func() {
		w.client.CloseIdleConnections()
		if t.Failed() {
			t.Logf("the agent's log:\n%s", w.log)
		}
		for _, secret := range []string{accessKey, secretKey} {
			if strings.Contains(w.log.String(), secret) {
				t.Errorf("the log holds %q", secret)
			}
		}
	})
	return w
}

func (w *world) start() *world {
	w.t.Helper()
	ctx, told := context.WithCancel(context.Background())
	w.told = told
	go func() { w.ended <- w.Run(ctx) }()
	w.t.Cleanup(func() { w.stop() })
	return w
}

func (w *world) stop() {
	w.t.Helper()
	w.told()
	select {
	case code := <-w.ended:
		if code != 0 {
			w.t.Errorf("the agent ended with %d, want 0", code)
		}
		w.ended <- code
	case <-time.After(45 * time.Second):
		w.t.Error("the agent did not end in 45 s")
	}
}

func (w *world) get() (etcdpage.Saves, error) {
	response, err := w.client.Get("https://" + w.cfg.Page + etcdpage.SavesPath)
	if err != nil {
		return etcdpage.Saves{}, err
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return etcdpage.Saves{}, err
	}
	for _, secret := range []string{accessKey, secretKey} {
		if bytes.Contains(raw, []byte(secret)) {
			w.t.Errorf("the page holds %q: %s", secret, raw)
		}
	}
	var page etcdpage.Saves
	if err := json.Unmarshal(raw, &page); err != nil {
		return page, fmt.Errorf("%w: %s", err, raw)
	}
	return page, nil
}

func (w *world) await(what string, holds func(etcdpage.Saves) bool) etcdpage.Saves {
	w.t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		page, err := w.get()
		if err == nil && holds(page) {
			return page
		}
		if time.Now().After(deadline) {
			w.t.Fatalf("no page in a minute says that %s; the last, %v:\n%s", what, err, text(page))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (w *world) skipPause(after *failure) {
	w.mu.Lock()
	defer w.mu.Unlock()
	after.until = time.Time{}
}

func text(page etcdpage.Saves) string {
	raw, err := json.MarshalIndent(page, "", "  ")
	if err != nil {
		return err.Error()
	}
	return string(raw)
}

func (w *world) ask(id string) int {
	w.t.Helper()
	request, err := http.NewRequest(http.MethodPut, "https://"+w.cfg.Page+etcdpage.SavesPath+"/"+id, nil)
	if err != nil {
		w.t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		response, err := w.client.Do(request)
		if err == nil {
			_ = response.Body.Close()
			return response.StatusCode
		}
		if time.Now().After(deadline) {
			w.t.Fatal(err)
		}
	}
}

func (w *world) asked(id string) etcdpage.Saves {
	w.t.Helper()
	w.await("the member leads", func(p etcdpage.Saves) bool { return p.Leads })
	if code := w.ask(id); code != http.StatusAccepted {
		w.t.Fatalf("PUT %s is answered %d, want 202", id, code)
	}
	id, _, _ = strings.Cut(id, "?")
	return w.await("the request "+id+" is done", func(p etcdpage.Saves) bool { return p.Asked[id].Done != nil })
}

func (w *world) objects() []string {
	entries, _ := w.store.Under("")
	var keys []string
	for _, e := range entries {
		keys = append(keys, strings.TrimPrefix(e.Key, ownPrefix+"/"))
	}
	slices.Sort(keys)
	return keys
}

func (w *world) uploads() []string {
	_, uploads := w.store.Under("")
	var keys []string
	for _, u := range uploads {
		keys = append(keys, u.Key)
	}
	return keys
}

func (w *world) mustHaveNothing() {
	w.t.Helper()
	if objects, uploads := w.objects(), w.uploads(); len(objects) > 0 || len(uploads) > 0 {
		w.t.Errorf("the store has the objects %q and the uploads %q, want nothing", objects, uploads)
	}
}

func (w *world) fetch(object string) []byte {
	w.t.Helper()
	dir := w.t.TempDir()
	words, code := Fetch{Store: w.cfg.Store, Directory: dir, Object: object}.Run(w.t.Context())
	if code != 0 {
		w.t.Fatalf("the save %s is fetched with %d: %s", object, code, words)
	}
	raw, err := os.ReadFile(filepath.Join(dir, Fetched))
	if err != nil {
		w.t.Fatal(err)
	}
	return raw
}

func count(operations []string, name string) int {
	n := 0
	for _, operation := range operations {
		if operation == name {
			n++
		}
	}
	return n
}

func causes(t *testing.T, objects []string) map[objectstore.Cause]int {
	t.Helper()
	all := map[objectstore.Cause]int{}
	for _, object := range objects {
		save, err := objectstore.ParseSave(object)
		if err != nil {
			t.Fatal(err)
		}
		all[save.Cause]++
	}
	return all
}

func sameCauses(a, b map[objectstore.Cause]int) bool { return maps.Equal(a, b) }
