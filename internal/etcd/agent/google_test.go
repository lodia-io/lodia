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
	"sync/atomic"
	"testing"
	"time"

	"github.com/robfig/cron/v3"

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

func TestASaveOfWhichGoogleTookAPartForTheWholeIsNotCounted(t *testing.T) {
	const stays = "objects.insert: the store answered a part with an object; the object that it left was not deleted: forbidden: no right to delete"
	refuse := []storetest.Fault{{Status: http.StatusForbidden, Code: "forbidden", Says: "no right to delete"}}
	for name, c := range map[string]struct {
		database int
		faults   []storetest.Fault
		left     int
		words    string
	}{
		"and the part is taken back":                         {20 << 20, nil, 0, "objects.insert: the store answered a part with an object"},
		"and the part stays":                                 {20 << 20, refuse, 1, stays},
		"and the part stays, with all that etcd was to send": {16<<20 - 200, refuse, 1, stays},
	} {
		t.Run(name, func(t *testing.T) {
			store := storetest.NewGCS(t, "saves")
			w, etcd := before(t, store, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Header.Del("Content-Range")
				store.ServeHTTP(w, r)
			}))
			etcd.set(func(f *fakeEtcd) { f.database = random(c.database) })
			store.Next("Delete", c.faults...)
			w.start()
			w.await("the member leads", func(p etcdpage.Saves) bool { return p.Leads })
			if code := w.ask("one"); code != http.StatusAccepted {
				t.Fatalf("the request is answered %d, want 202", code)
			}
			page := w.await("the request failed", func(p etcdpage.Saves) bool { return p.Asked["one"].Failed != nil || p.Asked["one"].Done != nil })
			if failed := page.Asked["one"].Failed; failed == nil || failed.Words != c.words {
				t.Errorf("the page is %s, want the request failed with the words %q", text(page), c.words)
			}
			if left := store.Left(); len(left) != c.left {
				t.Errorf("the store keeps %v, want %d", left, c.left)
			}
		})
	}
}

func TestAWholeSaveWhoseDeletionGotNoAnswerIsNotCounted(t *testing.T) {
	w, _, store := onGoogle(t)
	answers := 0
	store.Replace["Last"] = func(body string) string {
		if answers++; answers > 1 {
			return body
		}
		return strings.Replace(body, `"size":"`, `"size":"9`, 1)
	}
	store.Next("Delete", slices.Repeat([]storetest.Fault{{Cut: true}}, 3)...)
	w.start()
	w.await("the save ended", func(p etcdpage.Saves) bool { return p.Failed.Save != nil || p.Newest != nil })
	store.Await(t, "List", 2)
	time.Sleep(200 * time.Millisecond)
	page, err := w.get()
	left := store.Left()
	if err != nil || page.Failed.Save == nil || page.Newest != nil || !page.Current.IsZero() || len(left) != 1 {
		t.Fatalf("the store keeps %v, and the page is %s, %v; want the whole save, whose deletion may still come, and no word of it but the failure", left, text(page), err)
	}
	store.DropCurrent(strings.Fields(left[0])[1])
	w.clock.pass(time.Minute)
	page = w.await("the next save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	if left := store.Left(); len(left) != 1 || !strings.Contains(left[0], page.Newest.Object) {
		t.Errorf("the store keeps %v, want %s", left, page.Newest.Object)
	}
}

func TestASaveDoesNotTakeThePlaceOfAnotherOfItsSecond(t *testing.T) {
	w, _, store := onGoogle(t)
	var wrong atomic.Bool
	store.Replace["Last"] = func(body string) string {
		if !wrong.CompareAndSwap(true, false) {
			return body
		}
		return strings.Replace(body, `"size":"`, `"size":"9`, 1)
	}
	second := time.Now().UTC().Truncate(time.Second)
	w.clock.standAt(second)
	w.start()
	done := w.asked("one").Asked["one"].Done.Object
	wrong.Store(true)
	w.ask("two")
	time.Sleep(200 * time.Millisecond)
	w.clock.standAt(second.Add(time.Second))
	w.await("the second request failed", func(p etcdpage.Saves) bool { return p.Asked["two"].Failed != nil })
	if _, there := store.Object(ownPrefix + "/" + done); !there {
		t.Errorf("the store keeps %v, and not %s, which is told as done", store.Left(), done)
	}
}

func beforeAProxy(t *testing.T) (w *world, etcd *fakeEtcd, store *storetest.GCS, drops *atomic.Bool) {
	t.Helper()
	store, drops = storetest.NewGCS(t, "saves"), new(atomic.Bool)
	drops.Store(true)
	w, etcd = before(t, store, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if drops.Load() {
			r.Header.Del("Content-Range")
		}
		store.ServeHTTP(w, r)
	}))
	etcd.set(func(f *fakeEtcd) { f.database = random(20 << 20) })
	return w, etcd, store, drops
}

func TestAScheduledSaveWaitsWhereItsNameIsThatOfAHalf(t *testing.T) {
	w, _, store, drops := beforeAProxy(t)
	second := time.Now().UTC().Truncate(time.Second)
	old := key(fakeCluster, 1, second.Add(-3*time.Hour), objectstore.CauseScheduled)
	store.Put(ownPrefix + "/" + old)
	store.Next("Delete", storetest.Fault{Status: http.StatusForbidden, Code: "forbidden"})
	w.plan.schedule = cron.Every(time.Hour)
	w.clock.standAt(second)
	w.start()
	w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	drops.Store(false)
	w.clock.pass(time.Minute)
	time.Sleep(300 * time.Millisecond)
	page, err := w.get()
	if err != nil || page.Failed.Save == nil || page.Failed.Save.Count != 1 || page.Newest.Object != old || page.Due.After(second) || len(store.Left()) != 2 {
		t.Errorf("the store keeps %v, and the page is %s, %v; want the half, %s as the newest, one failure, and a save that is due", store.Left(), text(page), err, old)
	}
	w.clock.standAt(second.Add(time.Second))
	page = w.await("the save is done", func(p etcdpage.Saves) bool { return p.Newest.Revision == 7 })
	if want := key(fakeCluster, 7, second.Add(time.Second), objectstore.CauseScheduled); page.Newest.Object != want || page.Failed.Save != nil {
		t.Errorf("the page is %s, want %s as the newest save and no failure", text(page), want)
	}
}

func TestAHalfThatAFailedSaveLeftIsNoneToTheAgentThatMadeIt(t *testing.T) {
	for name, c := range map[string]struct {
		operation string
		faults    []storetest.Fault
	}{
		"its deletion was refused":          {"Delete", []storetest.Fault{{Status: http.StatusForbidden, Code: "forbidden"}}},
		"the answers to the part were lost": {"Last", slices.Repeat([]storetest.Fault{{Answer: true, Cut: true}}, 3)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w, etcd, store, drops := beforeAProxy(t)
			w.plan.period = time.Second
			now := time.Now()
			var old []string
			for i := range int64(4) {
				old = append(old, key(fakeCluster, i+1, now.Add(time.Duration(i-10)*time.Minute), objectstore.CausePeriod))
				store.Put(ownPrefix + "/" + old[i])
			}
			store.Next(c.operation, c.faults...)
			w.start()
			w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
			half := slices.DeleteFunc(store.Left(), func(entry string) bool { return !strings.Contains(entry, "/0000000000000000007-") })
			if len(half) != 1 {
				t.Fatalf("the store keeps %v of the save that failed, want one half", half)
			}
			isNone := func(page etcdpage.Saves) {
				if page.Newest.Object != old[3] || !page.Current.Equal(page.Newest.Time) || page.Failed.Save == nil {
					t.Errorf("the page is %s, want %s as the newest save, nothing known since, and the failure", text(page), old[3])
				}
			}
			isNone(w.await("the save failed again", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count > 1 }))
			etcd.leads(false)
			w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
			etcd.leads(true)
			isNone(w.await("the directory is read again", func(p etcdpage.Saves) bool { return p.Read }))
			drops.Store(false)
			page := w.await("the next save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Newest.Revision == 7 })
			want := []string{strings.Fields(half[0])[1], ownPrefix + "/" + old[2], ownPrefix + "/" + old[3], ownPrefix + "/" + page.Newest.Object}
			w.await("the retention went through", func(etcdpage.Saves) bool { _, there := store.Object(ownPrefix + "/" + old[1]); return !there })
			w.stop()
			var left []string
			for _, entry := range store.Left() {
				left = append(left, strings.Fields(entry)[1])
			}
			if slices.Sort(left); !slices.Equal(left, slices.Sorted(slices.Values(want))) {
				t.Errorf("the store keeps %q, want %q: the three newest saves, and the half as it is", left, want)
			}
		})
	}
}
