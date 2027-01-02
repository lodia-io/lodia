// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func TestALearnerAndAFollowerSaveNothing(t *testing.T) {
	w, etcd := beside(t, nil)
	etcd.stands.IsLearner = true
	w.start()
	page := w.await("the member answers", func(p etcdpage.Saves) bool { return p.Member != nil })
	etcd.set(func(f *fakeEtcd) { f.stands.IsLearner, f.stands.Leader = false, fakeMember+1 })
	time.Sleep(300 * time.Millisecond)
	if page, err := w.get(); err != nil || page.Leads || page.Read {
		t.Errorf("a follower's page is %s, %v", text(page), err)
	}
	if page.Leads || len(w.store.Operations()) > 0 {
		t.Errorf("the agent of a learner asked the store for %q: %s", w.store.Operations(), text(page))
	}
}

func TestAPauseOutlivesALeadershipThatMovesAwayAndTheDirectoryIsReadAgain(t *testing.T) {
	w, etcd := beside(t, func(cfg *Config) { cfg.Period = 5 * time.Minute })
	w.store.Failing["CreateMultipartUpload"] = storetest.Failure{Status: http.StatusForbidden, Code: "AccessDenied"}
	w.start()
	w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	for range 4 {
		before := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil }).Failed.Save.Count
		w.clock.pass(time.Minute)
		w.await("the save failed again", func(p etcdpage.Saves) bool { return p.Failed.Save.Count > before })
	}
	w.mu.Lock()
	until, lost, tries := w.state.failed.save.until, w.state.failed.save.lost, w.state.failed.save.count
	w.mu.Unlock()
	if lost < 5*time.Second {
		t.Fatalf("five failures have the next try wait %s", lost)
	}
	etcd.leads(false)
	away := w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
	if away.Read || away.Newest != nil || !away.Due.IsZero() {
		t.Errorf("the page of a member that does not lead is %s", text(away))
	}
	listed := count(w.store.Operations(), "ListObjectsV2")
	another := key(fakeCluster, 5, time.Now().Add(-time.Hour), objectstore.CauseScheduled)
	w.put(another)
	etcd.leads(true)
	back := w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Read })
	if back.Newest == nil || back.Newest.Object != another || count(w.store.Operations(), "ListObjectsV2") == listed {
		t.Errorf("the page is %s, want what another agent has saved meanwhile", text(back))
	}
	w.mu.Lock()
	same := w.state.failed.save.until.Equal(until) && w.state.failed.save.count == tries
	w.mu.Unlock()
	if !same {
		t.Error("the pause after failed saves changed with the leadership")
	}
}

func TestAMemberThatDoesNotAnswerChangesNothingButSilent(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	silent := make(chan struct{})
	etcd.set(func(f *fakeEtcd) { f.silent = silent })
	asked := time.Now()
	page := w.await("the member is silent", func(p etcdpage.Saves) bool { return !p.Silent.IsZero() })
	if !page.Leads || !page.Read || page.Newest == nil || *page.Cluster != fakeCluster {
		t.Errorf("the page of a silent member is %s", text(page))
	}
	if off := page.Silent.Sub(asked); off < -2*time.Second || off > 2*time.Second {
		t.Errorf("the member is silent since %s, and it was asked in vain from %s on", page.Silent, asked.UTC())
	}
	time.Sleep(2500 * time.Millisecond)
	if later, err := w.get(); err != nil || !later.Silent.Equal(page.Silent) {
		t.Errorf("the member is silent since %s, and a moment ago since %s: %v", later.Silent, page.Silent, err)
	}
	close(silent)
	w.await("the member answers again", func(p etcdpage.Saves) bool { return p.Silent.IsZero() && p.Leads && p.Read })
}

func TestAMemberThatComesBackAfterLongIsSeenWithinTwoSeconds(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	etcd.stop()
	w.await("the member is silent", func(p etcdpage.Saves) bool { return !p.Silent.IsZero() })
	time.Sleep(11500 * time.Millisecond)
	back := time.Now()
	etcd.serve(t, strings.TrimPrefix(etcd.url, "https://"))
	w.await("the member answers again", func(p etcdpage.Saves) bool { return p.Silent.IsZero() })
	if took := time.Since(back); took > 4*time.Second {
		t.Errorf("the member was seen %s after it was back", took)
	}
}

func TestARequestThatIsNotDoneIsForgottenWithTheLeadership(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{}, storetest.Fault{}, storetest.Fault{Hold: hold, Status: http.StatusForbidden, Code: "AccessDenied"})
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	w.asked("done")
	w.ask("open")
	w.store.Await(t, "UploadPart", 3)
	w.ask("waiting")
	etcd.leads(false)
	page := w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
	if _, waiting := page.Asked["waiting"]; waiting || !page.Asked["open"].Saving || page.Asked["done"].Done == nil {
		t.Errorf("the page is %s, want the request that is done and the one that is under way", text(page))
	}
	close(hold)
	page = w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Saving == nil })
	if _, open := page.Asked["open"]; open || page.Asked["done"].Done == nil {
		t.Errorf("the page is %s, want the request that is done alone", text(page))
	}
	etcd.leads(true)
	w.clock.pass(time.Minute)
	page = w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Read && p.Failed.Save == nil })
	time.Sleep(200 * time.Millisecond)
	if len(page.Asked) != 1 || etcd.opened() != 3 || len(w.objects()) != 2 {
		t.Errorf("once it leads again the page is %s with %d saves, want none for what was asked before", text(page), len(w.objects()))
	}
}

func TestAnotherClusterUnderTheMemberBeginsAnew(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	w.start()
	w.asked("done")
	w.store.Next("CreateMultipartUpload", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.ask("old")
	w.await("the request failed", func(p etcdpage.Saves) bool { return p.Asked["old"].Failed != nil })
	before := w.objects()
	etcd.set(func(f *fakeEtcd) { f.stands.Header.ClusterId, f.revision = 0xc2, 2 })
	page := w.await("the new cluster is saved", func(p etcdpage.Saves) bool { return *p.Cluster == 0xc2 && p.Newest != nil && p.Saving == nil })
	if n := page.Newest; n.Revision != 2 || n.Cause != "first" || !strings.HasPrefix(n.Object, "snapshots/00000000000000c2/") || len(page.Asked) > 0 {
		t.Errorf("the page is %s, want a first save and nothing of the cluster before", text(page))
	}
	for _, object := range before {
		if !slices.Contains(w.objects(), object) {
			t.Errorf("%s of the cluster before is deleted", object)
		}
	}
}

func TestARequestUnderWayAsAnotherClusterComesIsDoneWithASaveOfThatOne(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Hold: hold})
	w.ask("roll")
	w.await("the request is under way", func(p etcdpage.Saves) bool { return p.Asked["roll"].Saving })
	etcd.set(func(f *fakeEtcd) { f.stands.Header.ClusterId = 0xc2 })
	w.await("the other cluster is there", func(p etcdpage.Saves) bool { return *p.Cluster == 0xc2 })
	close(hold)
	page := w.await("the request is done", func(p etcdpage.Saves) bool { return p.Asked["roll"].Done != nil })
	if object := page.Asked["roll"].Done.Object; !strings.HasPrefix(object, "snapshots/00000000000000c2/") {
		t.Errorf("the request is done with %s, want a save of the cluster that the member has now", object)
	}
}

func TestEachRefusalOfTheStoreIsOnThePageAndNoNewestSave(t *testing.T) {
	for _, c := range []struct {
		name   string
		words  string
		change func(w *world)
	}{
		{"a wrong key", "SignatureDoesNotMatch: the fake store answers SignatureDoesNotMatch", func(w *world) {
			w.store.RefuseStatus, w.store.RefuseCode = http.StatusForbidden, "SignatureDoesNotMatch"
		}},
		{"an unknown key", "InvalidAccessKeyId: the key … is not known", func(w *world) {
			w.store.Canned["ListObjectsV2"] = storetest.Canned{Status: http.StatusForbidden, Body: "<Error><Code>InvalidAccessKeyId</Code><Message>the key " + accessKey + " is not known</Message></Error>"}
		}},
		{"no permission", "AccessDenied: the fake store answers AccessDenied", func(w *world) {
			w.store.RefuseStatus, w.store.RefuseCode = http.StatusForbidden, "AccessDenied"
		}},
		{"no bucket", "NoSuchBucket: the fake store answers NoSuchBucket", func(w *world) { w.store.Gone = true }},
		{"no answer", "dial tcp: connect: connection refused", func(w *world) { w.store.Close() }},
		{"no credentials", "the Secret with the store's credentials is not in the pod", func(w *world) { mount(w.t, w.cfg.Store.Credentials, nil) }},
		{"credentials without a key", "", func(w *world) { mount(w.t, w.cfg.Store.Credentials, map[string]string{"accessKeyID": accessKey}) }},
		{"another provider", `ProviderUnsupported: Lodia saves on S3, on stores that speak its API and on Google Cloud Storage, not on "Tape"`, func(w *world) { w.cfg.Store.Class.Provider = "Tape" }},
		{"a prefix in another spelling", "", func(w *world) { w.cfg.Store.Class.Prefix = "class/" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w, _ := beside(t, nil)
			c.change(w)
			w.start()
			w.await("the store failed", func(p etcdpage.Saves) bool { return p.Failed.Store != nil })
			if code := w.ask("roll"); code != http.StatusAccepted {
				t.Errorf("a request is answered %d, want 202", code)
			}
			page := w.await("the request fails with the store", func(p etcdpage.Saves) bool { return p.Asked["roll"].Failed != nil })
			if page.Read || page.Newest != nil || !page.Due.IsZero() || page.Failed.Save != nil {
				t.Errorf("the page is %s, want no word of any save", text(page))
			}
			if c.words != "" && page.Failed.Store.Words != c.words || page.Asked["roll"].Failed.Words != page.Failed.Store.Words {
				t.Errorf("the store fails with %q and the request with %q, want %q", page.Failed.Store.Words, page.Asked["roll"].Failed.Words, c.words)
			}
			w.clock.pass(time.Hour)
			later := w.await("the store failed again", func(p etcdpage.Saves) bool { return p.Failed.Store.Count > page.Failed.Store.Count })
			if later.Failed.Store.Words != page.Failed.Store.Words || later.Failed.Store.Since != page.Failed.Store.Since {
				t.Errorf("the store failed as %+v and then as %+v, want the same words since the same moment", page.Failed.Store, later.Failed.Store)
			}
		})
	}
}

func TestTheNextTryWaitsAsLongAsTheFailedOnesTookTogether(t *testing.T) {
	w, _ := beside(t, nil)
	w.state.view = view{leads: true, era: 1}
	f := &failure{}
	fail := func(took time.Duration) error {
		w.clock.pass(took)
		return says("no")
	}
	for i, c := range []struct{ took, pause time.Duration }{
		{10 * time.Millisecond, time.Second}, {10 * time.Second, 11 * time.Second}, {time.Minute, 71 * time.Second}, {2 * time.Hour, time.Hour}, {time.Minute, time.Hour},
	} {
		if w.try(t.Context(), f, "save", func() error { return fail(c.took) }) || f.count != i+1 {
			t.Fatalf("the try %d did not run: %+v", i+1, f)
		}
		if left := f.until.Sub(w.now()); left > c.pause+100*time.Millisecond || left < c.pause-time.Second {
			t.Errorf("after %d failures the next try waits %s, want %s", i+1, left, c.pause)
		}
		if w.try(t.Context(), f, "save", func() error { return nil }) {
			t.Fatalf("a try ran within the pause after %d failures", i+1)
		}
		w.clock.pass(c.pause + time.Second)
	}
	if !w.try(t.Context(), f, "save", func() error { return nil }) || f.count != 0 {
		t.Errorf("after a success the failure is %+v", f)
	}
}

func TestAfterAFailedSaveNoneIsTriedBeforeThePauseEndsWhoeverWantsIt(t *testing.T) {
	for name, asked := range map[string]bool{"a save that was due failed": false, "a request failed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w, etcd := beside(t, nil)
			hold := make(chan struct{})
			refuse := storetest.Fault{Hold: hold, Status: http.StatusForbidden, Code: "AccessDenied"}
			if asked {
				w.store.Next("UploadPart", storetest.Fault{}, refuse)
				w.start()
				w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
				w.ask("one")
				w.store.Await(t, "UploadPart", 2)
			} else {
				w.store.Next("UploadPart", refuse)
				w.start()
				w.store.Await(t, "UploadPart", 1)
			}
			w.clock.pass(10 * time.Minute)
			close(hold)
			w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
			tried := etcd.opened()
			rests := func(when string) {
				if code := w.ask("one"); code != http.StatusAccepted {
					t.Errorf("%s the request is answered %d, want 202", when, code)
				}
				time.Sleep(200 * time.Millisecond)
				page, err := w.get()
				if err != nil || etcd.opened() != tried {
					t.Errorf("%s etcd was asked for %d more snapshots, %v", when, etcd.opened()-tried, err)
				}
				if failed := page.Asked["one"].Failed; page.Failed.Save == nil || failed == nil || *failed != *page.Failed.Save {
					t.Errorf("%s the request says %+v and the saves %+v, want the same failure", when, failed, page.Failed.Save)
				}
			}
			rests("at the pause's beginning")
			w.clock.pass(9 * time.Minute)
			rests("a minute before its end")
			etcd.leads(false)
			w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
			etcd.leads(true)
			w.await("the directory is read again", func(p etcdpage.Saves) bool { return p.Read })
			rests("behind a change of the leader")
			w.clock.pass(2 * time.Minute)
			page := w.await("the request is done", func(p etcdpage.Saves) bool { return p.Asked["one"].Done != nil })
			if page.Failed.Save != nil || page.Asked["one"].Failed != nil {
				t.Errorf("the page is %s, want no failure after a save", text(page))
			}
		})
	}
}

func TestTheOldestRequestIsTriedFirst(t *testing.T) {
	w, etcd := beside(t, nil)
	etcd.quorum = status.Error(codes.Unavailable, "etcdserver: no leader")
	w.start()
	w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Read })
	w.ask("z")
	w.ask("a")
	page := w.await("both failed", func(p etcdpage.Saves) bool { return p.Asked["z"].Failed != nil && p.Asked["a"].Failed != nil })
	if words := page.Asked["a"].Failed.Words; !strings.Contains(words, "no leader") {
		t.Errorf("the request failed with %q", words)
	}
	etcd.set(func(f *fakeEtcd) { f.quorum = nil })
	w.clock.pass(time.Hour - time.Minute)
	w.await("both are done", func(p etcdpage.Saves) bool {
		return p.Asked["z"].Done != nil && p.Asked["a"].Done != nil && p.Asked["z"].Failed == nil
	})
	w.mu.Lock()
	first, second := w.state.requests[0], w.state.requests[1]
	w.mu.Unlock()
	if first.id != "z" || second.ended.Before(first.ended) {
		t.Errorf("the request %s ended after %s", first.id, second.id)
	}
}

func TestATenantAtRestIsNotSavedAgainAndItsNewestSaveStaysCurrent(t *testing.T) {
	w, etcd := beside(t, func(cfg *Config) { cfg.Period = 5 * time.Minute })
	w.start()
	first := w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	w.clock.pass(6 * time.Minute)
	page := w.await("the newest save is current", func(p etcdpage.Saves) bool { return p.Current.Sub(first.Current) > 5*time.Minute })
	if page.Newest.Object != first.Newest.Object || len(w.objects()) != 1 || etcd.opened() != 1 {
		t.Errorf("the page is %s with %q, want one save", text(page), w.objects())
	}
	if wait := page.Due.Sub(page.Current); wait != 5*time.Minute {
		t.Errorf("the next save is due %s after that moment, want 5m", wait)
	}
	etcd.set(func(f *fakeEtcd) { f.revision++ })
	w.clock.pass(6 * time.Minute)
	page = w.await("another save is done", func(p etcdpage.Saves) bool { return p.Newest.Object != first.Newest.Object })
	if page.Newest.Cause != "period" || page.Newest.Revision != 8 {
		t.Errorf("the newest save is %+v", page.Newest)
	}
}

func TestAClusterAtRestIsSavedOnceAfterItsClockWasPutElsewhere(t *testing.T) {
	const day, year = 24 * time.Hour, 365 * 24 * time.Hour
	for _, c := range []struct {
		name          string
		before, after time.Duration
		keep          int
	}{
		{"two days ahead and put right", 2 * day, 0, 1},
		{"a year ahead and put right", year, 0, 7},
		{"right and put two days behind", 0, -2 * day, 1},
		{"right and put a year behind", 0, -year, 7},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w, _ := beside(t, func(cfg *Config) { cfg.Schedule, cfg.Keep = hourly, c.keep })
			made := func() int { return count(w.store.Operations(), "CompleteMultipartUpload") }
			w.clock.put(c.before)
			w.start()
			w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
			for i := range c.keep + 3 {
				w.clock.pass(61 * time.Minute)
				w.await("a scheduled save is done", func(p etcdpage.Saves) bool { return made() == i+2 && p.Saving == nil })
			}
			before := made()
			w.clock.put(c.after)
			w.await("one more is done", func(p etcdpage.Saves) bool { return made() > before && p.Saving == nil })
			time.Sleep(500 * time.Millisecond)
			if n := made() - before; n != 1 {
				t.Errorf("%d saves of one revision were made in 25 passes, want one, and the store has %q", n, w.objects())
			}
			object := w.asked("roll?as=scheduled").Asked["roll"].Done.Object
			time.Sleep(200 * time.Millisecond)
			page, err := w.get()
			if err != nil || page.Newest == nil || page.Newest.Object != object || !slices.Contains(w.objects(), object) {
				t.Errorf("the newest save is %+v, %v, and the store has %q, want %s that was asked for", page.Newest, err, w.objects(), object)
			}
		})
	}
}

func TestAMemberThatLeadsNoLongerWaitsForNoStorageVersion(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	opened, hold := make(chan struct{}, 100), make(chan struct{})
	etcd.version, etcd.send = "", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
		opened <- struct{}{}
		<-hold
		return sendWhole(stream, database)
	}
	w.start()
	<-opened
	etcd.leads(false)
	w.await("the member does not lead", func(p etcdpage.Saves) bool { return p.Member != nil && !p.Leads })
	close(hold)
	if page := w.await("the save is over", func(p etcdpage.Saves) bool { return p.Saving == nil }); page.Waits != "" {
		t.Errorf("the page is %s, want nothing that the agent waits for", text(page))
	}
}

func TestBeforeEtcdsSnapshotNamesAStorageVersionNothingIsSaved(t *testing.T) {
	w, etcd := beside(t, nil)
	etcd.version = ""
	w.put(key(fakeCluster, 5, time.Now().Add(-time.Hour), objectstore.CauseScheduled))
	w.start()
	w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Read })
	w.ask("one")
	tried := etcd.opened()
	page := w.await("the agent waits, and tries again and again", func(p etcdpage.Saves) bool {
		return p.Waits != "" && !p.Asked["one"].Taken.IsZero() && etcd.opened() >= tried+4
	})
	if !strings.Contains(page.Waits, "storage version") || page.Failed != (etcdpage.Failures{}) || page.Asked["one"].Failed != nil {
		t.Errorf("the page is %s, want a wait and no failure", text(page))
	}
	if begun := count(w.store.Operations(), "CreateMultipartUpload"); begun > 0 {
		t.Errorf("%d uploads were begun for a snapshot without a version", begun)
	}
	etcd.set(func(f *fakeEtcd) { f.version = "3.7.0" })
	page = w.await("the save is done", func(p etcdpage.Saves) bool { return p.Asked["one"].Done != nil && p.Waits == "" })
	if page.Newest.Version != "3.7.0" || page.Newest.Object != page.Asked["one"].Done.Object {
		t.Errorf("the newest save is %+v, want the one that was asked for, with its version", page.Newest)
	}
}
