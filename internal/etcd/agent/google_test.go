// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func onGoogle(t *testing.T) (*world, *fakeEtcd, *storetest.GCS) {
	t.Helper()
	store := storetest.NewGCS(t, "saves")
	w, etcd := before(t, store, store)
	return w, etcd, store
}

func before(t *testing.T, store *storetest.GCS, way http.Handler) (*world, *fakeEtcd) {
	t.Helper()
	server := httptest.NewServer(way)
	t.Cleanup(server.Close)
	var account map[string]string
	if err := json.Unmarshal(store.Account()["serviceaccount.json"], &account); err != nil {
		t.Fatal(err)
	}
	w, etcd := beside(t, func(cfg *Config) {
		cfg.Store.Class.Provider, cfg.Store.Class.Endpoint = "GCS", server.URL+"/storage/v1/"
		files := map[string]string{}
		for name, value := range store.Account() {
			files[name] = string(value)
		}
		mount(t, cfg.Store.Credentials, files)
	})
	t.Cleanup(func() {
		page, err := w.get()
		for _, name := range []string{"private_key", "private_key_id", "client_email", "client_id"} {
			for line := range strings.Lines(account[name]) {
				if line = strings.TrimSpace(line); strings.Contains(w.log.String(), line) || err == nil && strings.Contains(text(page), line) {
					t.Errorf("the log or the page holds of the %s %q", name, line)
				}
			}
		}
	})
	return w, etcd
}

func TestSavesAreMadeFetchedAndDeletedOnGoogle(t *testing.T) {
	w, etcd, store := onGoogle(t)
	now := time.Now()
	var old []string
	for i := range int64(6) {
		old = append(old, ownPrefix+"/"+key(fakeCluster, i+1, now.Add(time.Duration(i-10)*time.Minute), objectstore.CausePeriod))
	}
	store.Put(old...)
	w.start()
	object := w.asked("one").Asked["one"].Done.Object
	w.await("the retention went through", func(etcdpage.Saves) bool { return len(store.Left()) == 3 })
	for _, kept := range append(old[4:], ownPrefix+"/"+object) {
		if _, there := store.Object(kept); !there {
			t.Errorf("the store has %q, and not %s", store.Left(), kept)
		}
	}
	if got := w.fetch(object); !bytes.HasPrefix(got, etcd.database) {
		t.Errorf("the save unpacks to %d other bytes than etcd sent", len(got))
	}
}

func TestARefusalOfGooglesIsOnThePageWithoutTheAccount(t *testing.T) {
	w, _, store := onGoogle(t)
	store.Next("List", slices.Repeat([]storetest.Fault{{Status: http.StatusForbidden, Code: "forbidden"}}, 50)...)
	w.start()
	page := w.await("the store failed", func(p etcdpage.Saves) bool { return p.Failed.Store != nil })
	if got, want := page.Failed.Store.Words, "forbidden: … does not have access to the bucket saves."; got != want {
		t.Errorf("the page says %q, want %q", got, want)
	}
}
