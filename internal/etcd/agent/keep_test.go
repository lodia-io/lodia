// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func key(cluster etcdpage.ID, revision int64, at time.Time, cause objectstore.Cause) string {
	return objectstore.Save{Cluster: cluster, Revision: revision, Time: at, Member: fakeMember, Cause: cause}.Key()
}

func (w *world) put(keys ...string) {
	for _, k := range keys {
		w.store.Put(ownPrefix + "/" + k)
	}
}

func TestTheRetentionDeletesOnlySavesOfItsOwnCluster(t *testing.T) {
	w, _ := beside(t, nil)
	now := time.Now()
	var old []string
	for i := range int64(6) {
		old = append(old, key(fakeCluster, i+1, now.Add(time.Duration(i-10)*time.Minute), objectstore.CausePeriod))
	}
	w.put(old...)
	foreign := []string{
		key(0xc2, 1, now, objectstore.CausePeriod), key(0xc2, 2, now, objectstore.CausePeriod), key(0xc2, 3, now, objectstore.CausePeriod), key(0xc2, 4, now, objectstore.CausePeriod),
		"snapshots/00000000000000c1/a-note.txt", "snapshots/00000000000000c1/older/" + strings.TrimPrefix(old[0], "snapshots/00000000000000c1/"),
		"snapshots/00000000000000c1/" + strings.TrimPrefix(old[0], "snapshots/00000000000000c1/") + ".bak", "snapshots/00000000000000c10/x", "other",
	}
	w.put(foreign...)
	w.start()
	w.asked("one")
	w.await("the retention went through", func(p etcdpage.Saves) bool { return len(w.objects()) == 3+len(foreign) })
	w.stop()
	objects := w.objects()
	for _, k := range slices.Concat(foreign, old[4:]) {
		if !slices.Contains(objects, k) {
			t.Errorf("%s is deleted", k)
		}
	}
}

func TestTheRetentionGoesPastASaveThatTheStoreKeepsAndNamesIt(t *testing.T) {
	w, _ := beside(t, nil)
	now := time.Now()
	var old []string
	for i := range int64(6) {
		old = append(old, key(fakeCluster, i+1, now.Add(time.Duration(i-10)*time.Minute), objectstore.CausePeriod))
	}
	w.put(old...)
	w.store.KeyErrors[ownPrefix+"/"+old[1]] = "AccessDenied"
	w.store.Now = func() time.Time { return now.Add(-3 * time.Hour) }
	w.store.StartUpload(ownPrefix + "/" + old[0])
	w.start()
	page := w.await("the retention failed", func(p etcdpage.Saves) bool { return p.Failed.Retention != nil })
	if words := page.Failed.Retention.Words; !strings.HasPrefix(words, "the save "+old[1]+" was not deleted: AccessDenied: ") {
		t.Errorf("the page says %q, want the name of %s", words, old[1])
	}
	if got, want := w.objects(), []string{old[1], old[3], old[4], old[5]}; !slices.Equal(got, want) {
		t.Errorf("the store has %q, want %q", got, want)
	}
	w.await("the upload of an earlier agent is ended", func(etcdpage.Saves) bool { return len(w.uploads()) == 0 })
}

func TestNothingIsDeletedByAListingThatFails(t *testing.T) {
	t.Parallel()
	w, _ := beside(t, nil)
	w.store.Page = 2
	var old []string
	for i := range int64(6) {
		old = append(old, key(fakeCluster, i+1, time.Now(), objectstore.CausePeriod))
	}
	w.put(old...)
	refuse := storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}
	w.store.Next("ListObjectsV2", storetest.Fault{}, storetest.Fault{}, storetest.Fault{}, storetest.Fault{}, refuse)
	w.start()
	w.await("the retention failed", func(p etcdpage.Saves) bool { return p.Failed.Retention != nil })
	if got := w.objects(); !slices.Equal(got, old) {
		t.Errorf("the store has %q, want all of %q", got, old)
	}
	w.await("the next retention went through", func(p etcdpage.Saves) bool { return p.Failed.Retention == nil && len(w.objects()) == 3 })
}

func TestARoundOverTheStoreIsGivenUpAfterFiveMinutesAndTheNextGoesOn(t *testing.T) {
	refuse := storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}
	for _, c := range []struct {
		name      string
		operation string
		call      int
		breaks    bool
		failed    func(etcdpage.Failures) *etcdpage.Failure
	}{
		{"the read of the directory", "ListObjectsV2", 1, false, func(f etcdpage.Failures) *etcdpage.Failure { return f.Store }},
		{"the listing of the retention", "ListObjectsV2", 2, false, func(f etcdpage.Failures) *etcdpage.Failure { return f.Retention }},
		{"its second deletion", "DeleteObjects", 2, false, func(f etcdpage.Failures) *etcdpage.Failure { return f.Retention }},
		{"the uploads of an earlier agent", "ListMultipartUploads", 1, false, func(f etcdpage.Failures) *etcdpage.Failure { return f.Uploads }},
		{"the uploads that broke off", "ListMultipartUploads", 2, true, func(f etcdpage.Failures) *etcdpage.Failure { return f.Uploads }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w, _ := beside(t, nil)
			for i := range int64(6) {
				w.put(key(fakeCluster, i+1, time.Now(), objectstore.CausePeriod))
			}
			hold := make(chan struct{})
			defer close(hold)
			w.store.Next(c.operation, make([]storetest.Fault, c.call-1)...)
			w.store.Next(c.operation, storetest.Fault{Answer: true, Bytes: 100, Hold: hold})
			w.start()
			if c.breaks {
				w.store.Await(t, c.operation, 1)
				w.store.Next("UploadPart", refuse)
				w.ask("one")
			}
			w.store.Await(t, c.operation, c.call)
			w.clock.pass(4 * time.Minute)
			time.Sleep(300 * time.Millisecond)
			if page, err := w.get(); err != nil || c.failed(page.Failed) != nil {
				t.Errorf("the round was given up within its five minutes, %v: %s", err, text(page))
			}
			w.clock.pass(time.Minute)
			page := w.await("the round failed", func(p etcdpage.Saves) bool { return c.failed(p.Failed) != nil })
			if words := c.failed(page.Failed).Words; words != errSlow.Error() {
				t.Errorf("the page says %q, want %q", words, errSlow)
			}
			w.clock.pass(6 * time.Minute)
			w.await("the next round went through", func(p etcdpage.Saves) bool { return p.Read && c.failed(p.Failed) == nil && len(w.objects()) == 3 })
		})
	}
}

func TestTheRetentionEndsTheUploadsThatAreOlderThanTwoHours(t *testing.T) {
	w, _ := beside(t, nil)
	now := time.Now()
	w.put(key(fakeCluster, 7, now, objectstore.CauseFirst))
	old, young, foreign := ownPrefix+"/"+key(fakeCluster, 1, now, objectstore.CauseAsked), ownPrefix+"/"+key(fakeCluster, 2, now, objectstore.CauseAsked), ownPrefix+"/"+key(0xc2, 1, now, objectstore.CauseAsked)
	w.store.Now = func() time.Time { return now.Add(-2*time.Hour - time.Minute) }
	w.store.StartUpload(old, foreign)
	w.store.Now = func() time.Time { return now.Add(-2*time.Hour + 10*time.Minute) }
	w.store.StartUpload(young)
	w.start()
	awaitLog(t, w, "ended an upload that broke off")
	if got := w.uploads(); !slices.Equal(got, []string{young, foreign}) && !slices.Equal(got, []string{foreign, young}) {
		t.Errorf("the uploads %q are left, want %q and %q", got, young, foreign)
	}
	w.clock.pass(61 * time.Minute)
	w.await("the other one is ended an hour later", func(etcdpage.Saves) bool { return !slices.Contains(w.uploads(), young) })
}

func TestAnUploadThatALatePartBringsBackIsEndedAgain(t *testing.T) {
	t.Parallel()
	w, _ := beside(t, nil)
	part, came := make(chan struct{}), make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Hold: part, Held: came, Bytes: 64 << 20})
	w.store.Next("AbortMultipartUpload", storetest.Fault{}, storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.start()
	<-came
	w.clock.pass(61 * time.Minute)
	w.store.Await(t, "ListMultipartUploads", 3)
	if got := w.uploads(); len(got) > 0 {
		t.Fatalf("the uploads %q are left of the save that was given up", got)
	}
	close(part)
	w.await("the late part brought the upload back, and it is not ended", func(p etcdpage.Saves) bool { return p.Failed.Uploads != nil && len(w.uploads()) == 1 })
	w.clock.pass(time.Minute)
	w.await("nothing is left of it", func(p etcdpage.Saves) bool { return len(w.uploads()) == 0 && p.Failed.Uploads == nil })
	w.clock.pass(50 * time.Second)
	listed := count(w.store.Operations(), "ListMultipartUploads")
	w.await("it is still looked for", func(etcdpage.Saves) bool { return count(w.store.Operations(), "ListMultipartUploads") > listed+1 })
	w.clock.pass(15 * time.Second)
	w.await("it is looked for no longer", func(etcdpage.Saves) bool {
		before := count(w.store.Operations(), "ListMultipartUploads")
		time.Sleep(200 * time.Millisecond)
		return count(w.store.Operations(), "ListMultipartUploads") == before
	})
}

func TestAListingOfTheUploadsThatFailsStopsNeitherASaveNorTheRetention(t *testing.T) {
	t.Parallel()
	w, _ := beside(t, nil)
	started := regexp.MustCompile("<Initiated>[^<]*</Initiated>")
	w.store.Replace["ListMultipartUploads"] = func(body string) string { return started.ReplaceAllString(body, "") }
	for i := range int64(6) {
		w.put(key(fakeCluster, i+1, time.Now(), objectstore.CausePeriod))
	}
	foreign := ownPrefix + "/" + key(fakeCluster, 1, time.Now(), objectstore.CauseAsked)
	w.store.StartUpload(foreign)
	w.store.Next("UploadPart", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.start()
	w.await("the member leads", func(p etcdpage.Saves) bool { return p.Leads })
	w.ask("one")
	w.await("the retention went through", func(p etcdpage.Saves) bool { return p.Failed.Retention == nil && len(w.objects()) == 3 })
	w.await("the uploads were listed in vain", func(p etcdpage.Saves) bool { return p.Failed.Uploads != nil })
	page := w.await("the next try is done", func(p etcdpage.Saves) bool { return p.Asked["one"].Done != nil })
	if count(w.store.Operations(), "CreateMultipartUpload") != 2 {
		t.Error("the save did not fail first")
	}
	if page.Failed.Uploads == nil || !slices.Equal(w.uploads(), []string{foreign}) {
		t.Errorf("the uploads %q are left, and the page is %s, want one that stands and the failure to list it", w.uploads(), text(page))
	}
	if said := strings.Count(w.log.String(), `"what":"uploads"`); said != 1 {
		t.Errorf("one failure to list the uploads is logged %d times", said)
	}
}

func TestTheUploadsOfAnAgentThatDoesNotLeadAnyMoreAreEnded(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	refused := storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}
	w.store.Next("AbortMultipartUpload", refused, refused)
	w.store.Next("UploadPart", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.start()
	w.await("the upload is not ended", func(p etcdpage.Saves) bool { return p.Failed.Uploads != nil })
	etcd.leads(false)
	w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
	if len(w.uploads()) == 0 {
		t.Fatal("the upload was ended while the member led")
	}
	w.clock.pass(time.Minute)
	w.await("nothing is left", func(etcdpage.Saves) bool { return len(w.uploads()) == 0 })
}

func TestTheRetentionGoesThroughOnceAnHour(t *testing.T) {
	w, _ := beside(t, nil)
	w.put(key(fakeCluster, 7, time.Now(), objectstore.CauseFirst))
	w.start()
	w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Read })
	var late []string
	for i := range int64(4) {
		late = append(late, key(fakeCluster, i+1, time.Now(), objectstore.CausePeriod))
	}
	w.store.Await(t, "ListMultipartUploads", 1)
	w.put(late...)
	w.clock.pass(55 * time.Minute)
	time.Sleep(300 * time.Millisecond)
	if n := len(w.objects()); n != 5 {
		t.Fatalf("within the hour %d saves are left, want 5", n)
	}
	w.clock.pass(6 * time.Minute)
	w.await("two are deleted", func(etcdpage.Saves) bool { return len(w.objects()) == 3 })
}

func TestASaveThatIsDatedInTheFutureSaysNothingOfWhatIsCurrent(t *testing.T) {
	w, etcd := beside(t, func(cfg *Config) { cfg.Period = 5 * time.Minute })
	ahead := key(fakeCluster, 7, time.Now().Add(time.Hour), objectstore.CausePeriod)
	w.put(ahead)
	etcd.revision = 8
	w.store.Failing["CreateMultipartUpload"] = storetest.Failure{Status: http.StatusForbidden, Code: "AccessDenied"}
	w.start()
	page := w.await("the next save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	if page.Newest.Object != ahead || !page.Current.IsZero() {
		t.Errorf("the page is %s, want no moment for a save that is dated in the future", text(page))
	}
}

func TestAnObjectThatArrivedLateIsASaveByTheListing(t *testing.T) {
	w, etcd := beside(t, nil)
	late := key(fakeCluster, 9, time.Now(), objectstore.CausePeriod)
	w.put(key(fakeCluster, 8, time.Now(), objectstore.CauseFirst), late)
	etcd.revision = 9
	w.start()
	page := w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Newest != nil })
	if page.Newest.Object != late || page.Newest.SHA256 != "" || page.Newest.Bytes != 0 {
		t.Errorf("the newest save is %+v, want %s and nothing that the listing does not say", page.Newest, late)
	}
	if got := fmt.Sprint(w.objects()); strings.Contains(got, "asked") {
		t.Errorf("the store has %s", got)
	}
}

func TestASaveWhosePutFailedCountsOnlyWhereTheStoreHasAllThatWasSent(t *testing.T) {
	const bytesThere = 1
	now := time.Now()
	good, failed := key(fakeCluster, 7, now, objectstore.CauseFirst), key(fakeCluster, 8, now, objectstore.CausePeriod)
	for _, c := range []struct {
		name   string
		whole  int64
		there  bool
		want   []string
		forget bool
	}{
		{"all that was sent", bytesThere, true, []string{good, failed}, true},
		{"another size than was sent", bytesThere + 1, true, []string{good}, false},
		{"an object after a failure without a doubt", nowhere, true, []string{good}, false},
		{"nothing", bytesThere, false, []string{good}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w, _ := beside(t, nil)
			w.put(good)
			if c.there {
				w.put(failed)
			}
			w.unmade[failed] = c.whole
			b, err := w.cfg.Store.open()
			if err != nil {
				t.Fatal(err)
			}
			saves, _, err := w.saves(t.Context(), b, fakeCluster)
			var got []string
			for _, save := range saves {
				got = append(got, save.Key())
			}
			if err != nil || !slices.Equal(got, c.want) {
				t.Errorf("the saves are %q, %v; want %q", got, err, c.want)
			}
			if _, kept := w.unmade[failed]; kept == c.forget {
				t.Errorf("the name of the failed one is kept: %t, want %t", kept, !c.forget)
			}
		})
	}
}

func TestTheRetentionDeletesASaveThoughTheNextOneOfItsSecondFailed(t *testing.T) {
	w, _ := beside(t, nil)
	second := time.Now().UTC().Truncate(time.Second)
	w.clock.standAt(second)
	w.start()
	w.asked("save-0")
	w.store.Next("UploadPart", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.ask("save-1")
	time.Sleep(200 * time.Millisecond)
	w.clock.standAt(second.Add(time.Second))
	w.await("the next save failed", func(p etcdpage.Saves) bool { return p.Asked["save-1"].Failed != nil })
	w.clock.pass(time.Minute)
	next := w.await("the next save is done", func(p etcdpage.Saves) bool { return p.Asked["save-1"].Done != nil }).Asked["save-1"].Done.Object
	var want []string
	for i := range 3 {
		w.clock.standAt(second.Add(time.Duration(i+2) * time.Second))
		id := fmt.Sprintf("save-%d", i+2)
		want = append(want, w.asked(id).Asked[id].Done.Object)
	}
	w.await("the retention went through", func(etcdpage.Saves) bool { return !slices.Contains(w.objects(), next) })
	w.stop()
	if got := w.objects(); !slices.Equal(got, want) {
		t.Errorf("the store keeps %q, want the three newest, %q", got, want)
	}
}

func TestTheNamesOfFailedSavesStayFewHoweverLongEachSaveFails(t *testing.T) {
	refuse := storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}
	for name, lists := range map[string]bool{"while the store lists its saves": true, "while the store lists nothing": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w, _ := beside(t, nil)
			w.store.Failing["CreateMultipartUpload"] = storetest.Failure{Status: refuse.Status, Code: refuse.Code}
			if !lists {
				w.store.Next("ListObjectsV2", append(make([]storetest.Fault, 2), slices.Repeat([]storetest.Fault{refuse}, 100)...)...)
			}
			w.start()
			for tries := range 6 {
				w.await("the save failed once more", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count > tries })
				w.clock.pass(time.Minute)
			}
			w.stop()
			if n := len(w.unmade); n > 1 {
				t.Errorf("after six saves that failed the agent holds %d names, want one at the most", n)
			}
		})
	}
}
