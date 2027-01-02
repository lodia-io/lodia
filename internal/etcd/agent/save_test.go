// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func TestASaveIsEtcdsDatabaseWithItsSHA256AndThePageSaysWhatItIs(t *testing.T) {
	w, etcd := beside(t, nil)
	w.start()
	page := w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	sum := sha256.Sum256(etcd.database)
	want := slices.Concat(etcd.database, sum[:])
	n := page.Newest
	if n.Revision != 7 || n.Cause != "first" || n.SHA256 != hex.EncodeToString(sum[:]) || n.Bytes != int64(len(want)) || n.Took <= 0 || n.Version != "3.7.0" {
		t.Errorf("the page has the newest save as %+v", n)
	}
	if save, err := objectstore.ParseSave(n.Object); err != nil || save.Member != fakeMember || save.Cluster != fakeCluster || save.Revision != 7 {
		t.Errorf("the save is named %s: %v", n.Object, err)
	}
	if !bytes.Equal(w.fetch(n.Object), want) {
		t.Error("the save unpacks to other bytes than etcd sent")
	}
	if page.Pod != "pod-1" || page.Understands != 1 || !page.Leads || *page.Member != fakeMember || *page.Cluster != fakeCluster || !page.Silent.IsZero() || !page.Read {
		t.Errorf("the page is %s", text(page))
	}
	if want := (etcdpage.SavesIn{Endpoint: w.store.URL, Bucket: "saves", Prefix: ownPrefix}); page.Store != want {
		t.Errorf("the page has the store as %+v, want %+v", page.Store, want)
	}
}

func TestAStreamThatIsNotWholeLeavesNothingInTheStore(t *testing.T) {
	const large, cut = 24 << 20, 20 << 20
	for _, c := range []struct {
		name  string
		words string
		send  func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error
	}{
		{"another SHA-256", "etcd's snapshot does not match the SHA-256 at its end", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
			if err := sendDatabase(stream, database, large); err != nil {
				return err
			}
			return stream.Send(&etcdserverpb.SnapshotResponse{Blob: make([]byte, sha256.Size)})
		}},
		{"an end within the database", "etcd ended its snapshot before the snapshot was whole", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
			return sendDatabase(stream, database, cut)
		}},
		{"an end before the SHA-256", "etcd ended its snapshot before the snapshot was whole", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
			return sendDatabase(stream, database, large)
		}},
		{"an error", "etcd broke its snapshot off: etcdserver: no space", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
			if err := sendDatabase(stream, database, cut); err != nil {
				return err
			}
			return status.Error(codes.Internal, "etcdserver: no space")
		}},
		{"more than was announced", "etcd's snapshot does not match the SHA-256 at its end", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
			if err := sendDatabase(stream, database, large); err != nil {
				return err
			}
			return sendWhole(stream, database[:blobSize])
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w, etcd := beside(t, nil)
			etcd.database, etcd.send = random(large), c.send
			w.start()
			w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
			w.skipPause(&w.state.failed.save)
			page := w.await("the save failed twice", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count >= 2 })
			if page.Failed.Save.Words != c.words || page.Newest != nil {
				t.Errorf("the page says %q with the newest save %v, want %q and none", page.Failed.Save.Words, page.Newest, c.words)
			}
			w.stop()
			w.mustHaveNothing()
			if begun := count(w.store.Operations(), "CreateMultipartUpload"); begun == 0 {
				t.Error("no upload was ever begun, so that none could have been left")
			}
			etcd.set(func(f *fakeEtcd) { f.send = sendWhole })
			next := prepare(t, w.cfg, w.store, w.files).start()
			next.await("the next save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
		})
	}
}

func TestASaveWithoutAByteOfEtcdsForThirtySecondsIsGivenUp(t *testing.T) {
	for _, c := range []struct {
		name string
		send func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error
	}{
		{"from the start", func(stream etcdserverpb.Maintenance_SnapshotServer, _ []byte) error {
			<-stream.Context().Done()
			return nil
		}},
		{"after the first message", sendAndHang},
		{"with empty messages only", func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
			if err := sendDatabase(stream, database, blobSize); err != nil {
				return err
			}
			for stream.Send(&etcdserverpb.SnapshotResponse{RemainingBytes: uint64(len(database) - blobSize)}) == nil {
				time.Sleep(time.Millisecond)
			}
			return nil
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w, etcd := beside(t, nil)
			etcd.send = c.send
			w.start()
			w.await("the save is open", func(p etcdpage.Saves) bool { return p.Saving != nil && etcd.opened() > 0 })
			time.Sleep(500 * time.Millisecond)
			w.clock.pass(27 * time.Second)
			time.Sleep(500 * time.Millisecond)
			if page, err := w.get(); err != nil || page.Saving == nil || page.Failed.Save != nil {
				t.Fatalf("28 s without a byte ended the save, %v: %s", err, text(page))
			}
			w.clock.pass(4 * time.Second)
			page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
			if want := errStalled.Error(); page.Failed.Save.Words != want {
				t.Errorf("the page says %q, want %q", page.Failed.Save.Words, want)
			}
			etcd.letGo(t, time.Second)
			w.stop()
			w.mustHaveNothing()
		})
	}
}

func TestASaveThatTheStoreHoldsForThirtySecondsIsGivenUpInTheStoresWords(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	etcd.database = random(40 << 20)
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Hold: hold, Bytes: 64 << 20})
	w.start()
	w.store.Await(t, "UploadPart", 1)
	begun := time.Now()
	etcd.letGo(t, 45*time.Second)
	if took := time.Since(begun); took < 25*time.Second {
		t.Errorf("the store held the save for %s alone", took)
	}
	page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	if words := page.Failed.Save.Words; !strings.Contains(words, "the store moved no byte") {
		t.Errorf("the page says %q, want that the store took nothing", words)
	}
	w.clock.pass(time.Minute)
	w.await("the next try is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Failed.Save == nil })
	close(hold)
}

func TestEtcdIsLetGoBeforeTheUploadOfAFailedSaveIsEnded(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	etcd.database = random(40 << 20)
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.store.Next("AbortMultipartUpload", storetest.Fault{Hold: hold})
	w.start()
	w.store.Await(t, "AbortMultipartUpload", 1)
	etcd.letGo(t, 5*time.Second)
	close(hold)
	w.await("the next try is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
}

func TestASaveThatLastsAnHourIsGivenUp(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	hold := make(chan struct{})
	defer close(hold)
	w.store.Next("UploadPart", storetest.Fault{Hold: hold})
	w.start()
	w.store.Await(t, "UploadPart", 1)
	w.clock.pass(59 * time.Minute)
	time.Sleep(500 * time.Millisecond)
	if page, err := w.get(); err != nil || page.Saving == nil {
		t.Fatalf("the save ended within its hour, %v: %s", err, text(page))
	}
	w.clock.pass(2 * time.Minute)
	page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	if want := errTooLong.Error(); page.Failed.Save.Words != want {
		t.Errorf("the page says %q, want %q", page.Failed.Save.Words, want)
	}
	if n := etcd.opened(); n != 1 {
		t.Errorf("%d streams were opened, want 1", n)
	}
	w.stop()
	w.mustHaveNothing()
}

func TestTheGuardGoesByWhatTheQuotaHadLeftAsTheSaveBegan(t *testing.T) {
	const (
		quota = 100 << 20
		open  = 40 << 20
	)
	type sizes struct{ file, inUse int64 }
	for _, c := range []struct {
		name          string
		database      int
		before, after sizes
		words         string
	}{
		{"the file by more than half", open, sizes{60 << 20, 60 << 20}, sizes{81 << 20, 60 << 20}, errFile.Error()},
		{"what is in use by more than half", open, sizes{90 << 20, 40 << 20}, sizes{90 << 20, 71 << 20}, errInUse.Error()},
		{"both by less", open, sizes{60 << 20, 40 << 20}, sizes{79 << 20, 69 << 20}, ""},
		{"with the quota used up", open, sizes{quota, 20 << 20}, sizes{quota + 50<<20, 90 << 20}, ""},
		{"the file by more than half once etcd has sent everything", 300 << 10, sizes{60 << 20, 60 << 20}, sizes{81 << 20, 60 << 20}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w, etcd := beside(t, nil)
			etcd.database = random(c.database)
			put := func(is sizes) {
				etcd.set(func(f *fakeEtcd) {
					f.stands.DbSize, f.stands.DbSizeInUse, f.stands.DbSizeQuota = is.file, is.inUse, quota
				})
			}
			put(c.before)
			hold := make(chan struct{})
			w.store.Next("UploadPart", storetest.Fault{Hold: hold})
			w.start()
			w.store.Await(t, "UploadPart", 1)
			put(c.after)
			if c.words == "" {
				time.Sleep(time.Second)
				if page, err := w.get(); err != nil || page.Saving == nil {
					t.Errorf("the save was given up, %v: %s", err, text(page))
				}
				close(hold)
				w.await("the save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
				return
			}
			defer close(hold)
			page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
			if page.Failed.Save.Words != c.words {
				t.Errorf("the page says %q, want %q", page.Failed.Save.Words, c.words)
			}
		})
	}
}

func TestNothingIsSavedWithoutAnAnswerOfTheQuorumAndUnderNoOtherRevision(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	etcd.quorum = status.Error(codes.Unavailable, "etcdserver: request timed out")
	w.start()
	page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	if want := "etcd answers no read through its quorum: etcdserver: request timed out"; page.Failed.Save.Words != want {
		t.Errorf("the page says %q, want %q", page.Failed.Save.Words, want)
	}
	if etcd.opened() != 0 {
		t.Error("a snapshot was opened without an answer of the quorum")
	}
	etcd.set(func(f *fakeEtcd) {
		if f.patience > 5*time.Second || f.patience < 3*time.Second {
			t.Errorf("the quorum had %s to answer, want 5 s", f.patience)
		}
	})
	w.mustHaveNothing()
	etcd.set(func(f *fakeEtcd) { f.quorum, f.revision = nil, 4711 })
	page = w.await("the save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	if page.Newest.Revision != 4711 || page.Failed.Save != nil {
		t.Errorf("the page is %s, want the revision 4711 and no failure", text(page))
	}
}

func TestAnUploadThatFailsAtAnyCallIsTriedAgainAndLeavesNothing(t *testing.T) {
	refuse := storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}
	for _, c := range []struct {
		operation string
		faults    []storetest.Fault
	}{
		{"CreateMultipartUpload", []storetest.Fault{refuse, refuse}},
		{"UploadPart", []storetest.Fault{refuse, refuse}},
		{"UploadPart", []storetest.Fault{{}, refuse, {}, refuse}},
		{"CompleteMultipartUpload", []storetest.Fault{refuse, refuse}},
	} {
		t.Run(c.operation, func(t *testing.T) {
			t.Parallel()
			w, etcd := beside(t, nil)
			etcd.database = random(20 << 20)
			w.store.Next(c.operation, c.faults...)
			w.start()
			page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
			if !strings.Contains(page.Failed.Save.Words, "AccessDenied") || page.Newest != nil {
				t.Errorf("the page is %s, want the store's refusal and no newest save", text(page))
			}
			w.skipPause(&w.state.failed.save)
			w.await("the save failed twice", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count == 2 })
			w.skipPause(&w.state.failed.save)
			page = w.await("the next save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
			if page.Failed.Save != nil || page.Newest.Bytes != 20<<20+sha256.Size {
				t.Errorf("the page is %s, want no failure and a whole save", text(page))
			}
			w.stop()
			if left := w.uploads(); len(left) > 0 {
				t.Errorf("the uploads %q are left", left)
			}
			for _, object := range w.objects() {
				w.fetch(object)
			}
		})
	}
}

func TestTheLeadershipThatGoesBeforeASaveIsOpenTakesTheSaveWithIt(t *testing.T) {
	w, etcd := beside(t, nil)
	etcd.reading = make(chan struct{})
	w.start()
	<-etcd.reading
	etcd.leads(false)
	w.await("the member does not lead", func(p etcdpage.Saves) bool { return p.Member != nil && !p.Leads })
	etcd.reading <- struct{}{}
	time.Sleep(200 * time.Millisecond)
	if page, err := w.get(); err != nil || etcd.opened() > 0 || page.Saving != nil {
		t.Errorf("a member that does not lead was asked for %d snapshots, %v: %s", etcd.opened(), err, text(page))
	}
}

func TestTheGuardAsksFourTimesASecondAndTwoAnswersMissedInARowEndTheSave(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	etcd.missed = []bool{true, false, true, false, true, true}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ctx, giveUp := context.WithCancelCause(ctx)
	begun := time.Now()
	w.guard(ctx, giveUp, &etcdserverpb.StatusResponse{DbSizeQuota: 1 << 30})
	took := time.Since(begun)
	etcd.set(func(f *fakeEtcd) {
		if !errors.Is(context.Cause(ctx), errUnseen) || f.asked != 6 || took > 3*time.Second {
			t.Errorf("after %d questions in %s the save ended with %v, want %v at the sixth within 3 s", f.asked, took, context.Cause(ctx), errUnseen)
		}
	})
}

func TestTheNextSaveByPeriodWaitsTenTimesAsLongAsTheLastOneTook(t *testing.T) {
	w, _ := beside(t, func(cfg *Config) { cfg.Period = 5 * time.Minute })
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Hold: hold})
	w.start()
	w.store.Await(t, "UploadPart", 1)
	w.clock.pass(48 * time.Second)
	close(hold)
	page := w.await("the save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
	if wait := page.Due.Sub(page.Current); wait < 8*time.Minute || wait > 9*time.Minute {
		t.Errorf("after a save of 48 s the next is due %s later, want 8m", wait)
	}
}

func TestTheWordsOfAFailureStayFromTryToTry(t *testing.T) {
	t.Run("without the save's name", func(t *testing.T) {
		w, _ := beside(t, nil)
		now := time.Now()
		w.wall = func() time.Time { return now }
		name := key(fakeCluster, 7, now, objectstore.CauseFirst)
		w.store.Canned["CreateMultipartUpload"] = storetest.Canned{
			Status: http.StatusForbidden, Body: "<Error><Code>AccessDenied</Code><Message>nobody writes " + name + "</Message></Error>",
		}
		w.start()
		page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
		if words := page.Failed.Save.Words; words != "AccessDenied: nobody writes the save" {
			t.Errorf("the page says %q", words)
		}
	})
	t.Run("without the upload's ID and the request's", func(t *testing.T) {
		w, _ := beside(t, nil)
		w.store.Canned["CompleteMultipartUpload"] = storetest.Canned{Status: http.StatusOK, Body: "<CompleteMultipartUploadResult></CompleteMultipartUploadResult>"}
		w.store.Failing["AbortMultipartUpload"] = storetest.Failure{Status: http.StatusForbidden, Code: "AccessDenied"}
		w.start()
		said := map[string]bool{}
		for tries := range 3 {
			page := w.await("the save failed once more", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count > tries })
			said[page.Failed.Save.Words] = true
			w.clock.pass(time.Minute)
		}
		if len(said) != 1 {
			t.Errorf("three tries failed with the words %q", slices.Collect(maps.Keys(said)))
		}
	})
}

func TestASaveThatTheStoreDoesNotShowDoesNotCountUntilItDoes(t *testing.T) {
	t.Parallel()
	w, _ := beside(t, nil)
	var short atomic.Bool
	size := regexp.MustCompile("<Size>[0-9]*</Size>")
	w.store.Replace["ListObjectsV2"] = func(body string) string {
		if short.Load() {
			return size.ReplaceAllString(body, "<Size>1</Size>")
		}
		return body
	}
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
	time.Sleep(200 * time.Millisecond)
	w.store.Next("ListObjectsV2", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.ask("one")
	page := w.await("the request failed", func(p etcdpage.Saves) bool { return p.Asked["one"].Failed != nil || p.Asked["one"].Done != nil })
	if failed := page.Asked["one"].Failed; failed == nil || failed.Words != "the store does not show what it took: AccessDenied: the fake store answers AccessDenied" {
		t.Errorf("the page is %s, want a request that is not done", text(page))
	}
	w.await("the request is done", func(p etcdpage.Saves) bool { return p.Asked["one"].Done != nil })
	short.Store(true)
	w.ask("two")
	page = w.await("the next request failed", func(p etcdpage.Saves) bool { return p.Asked["two"].Failed != nil || p.Asked["two"].Done != nil })
	if failed := page.Asked["two"].Failed; failed == nil || failed.Words != "the store took the save and does not list it with the size that was sent" {
		t.Errorf("the page is %s, want a request that is not done", text(page))
	}
	short.Store(false)
	w.await("the next request is done", func(p etcdpage.Saves) bool { return p.Asked["two"].Done != nil })
}

func TestASaveWhoseLastCallGotNoAnswerCountsByTheListing(t *testing.T) {
	w, _ := beside(t, nil)
	cut := storetest.Fault{Answer: true, Cut: true}
	w.store.Next("CompleteMultipartUpload", cut, cut, cut, cut, cut)
	w.start()
	page := w.await("the save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	if page.Failed.Save != nil || page.Newest.SHA256 == "" || count(w.store.Operations(), "CreateMultipartUpload") != 1 {
		t.Errorf("the page is %s after %q, want one save that counts", text(page), w.store.Operations())
	}
}

func TestASaveWhoseLastCallGotNoAnswerCountsByALaterListing(t *testing.T) {
	w, _ := beside(t, nil)
	w.store.Next("CompleteMultipartUpload", slices.Repeat([]storetest.Fault{{Answer: true, Cut: true}}, 5)...)
	w.store.Next("ListObjectsV2", storetest.Fault{}, storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	w.start()
	page := w.await("the save is there", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Failed.Save == nil })
	if objects := w.objects(); !slices.Equal(objects, []string{page.Newest.Object}) || count(w.store.Operations(), "CreateMultipartUpload") != 1 {
		t.Errorf("the store has %q after %q, want the one save that the page names", objects, w.store.Operations())
	}
}

func TestASaveWaitsForAnotherSecondThanTheLastOneHas(t *testing.T) {
	w, etcd := beside(t, nil)
	second := time.Now().UTC().Truncate(time.Second)
	w.clock.standAt(second)
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
	etcd.set(func(f *fakeEtcd) { f.revision++ })
	done := w.asked("one").Asked["one"].Done.Object
	w.store.Next("UploadPart", slices.Repeat([]storetest.Fault{{Status: http.StatusForbidden, Code: "AccessDenied"}}, 100)...)
	w.ask("two")
	questions := func() (n int) { etcd.set(func(f *fakeEtcd) { n = f.asked }); return n }
	began, before := time.Now(), questions()
	time.Sleep(300 * time.Millisecond)
	page, err := w.get()
	two, kept := page.Asked["two"]
	if err != nil || !kept || two.Done != nil || two.Failed != nil || page.Failed.Save != nil || page.Newest == nil || page.Newest.Object != done {
		t.Errorf("the page is %s, %v; want %s as the newest save, and the second request as it was taken", text(page), err, done)
	}
	if asked, passes := questions()-before, int(time.Since(began)/w.every)+2; asked > 2*passes {
		t.Errorf("etcd was asked %d times in %d passes, want one question of each pass and one beside it", asked, passes)
	}
	w.clock.standAt(second.Add(time.Second))
	page = w.await("the second request failed", func(p etcdpage.Saves) bool { return p.Asked["two"].Failed != nil })
	if page.Newest == nil || page.Newest.Object != done || !page.Current.Equal(second) {
		t.Errorf("the page is %s, want %s as the newest save, and nothing known since", text(page), done)
	}
}

func TestASaveEndsWithTheCredentialsThatItBeganWith(t *testing.T) {
	w, _ := beside(t, nil)
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Hold: hold})
	w.start()
	w.store.Await(t, "UploadPart", 1)
	files := s3Files()
	files["accessKeyID"] = "AKIATHENEWGENERATION"
	mount(t, w.cfg.Store.Credentials, files)
	close(hold)
	w.await("the save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	w.asked("next")
	signed := w.store.Signatures()
	operations := w.store.Operations()
	first := slices.Index(operations, "CompleteMultipartUpload")
	last := len(operations) - 1 - slices.Index(reversed(operations), "CompleteMultipartUpload")
	for i := first; i <= first+1; i++ {
		if !strings.HasPrefix(signed[i], accessKey) {
			t.Errorf("the %s of the save that was open is signed by %q", operations[i], signed[i])
		}
	}
	if operations[first+1] != "ListObjectsV2" {
		t.Errorf("a %s came behind the upload, want the listing that confirms it", operations[first+1])
	}
	if got := signed[last]; first == last || !strings.HasPrefix(got, "AKIATHENEWGENERATION") {
		t.Errorf("the next save ended as %q", got)
	}
}

func TestToldToEndTheAgentLetsGoOfEtcdAtOnceAndLeavesNothing(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	etcd.database = random(40 << 20)
	hold := make(chan struct{})
	defer close(hold)
	w.store.Next("UploadPart", storetest.Fault{Hold: hold, Bytes: 64 << 20})
	w.start()
	w.store.Await(t, "UploadPart", 1)
	select {
	case <-etcd.closed:
		t.Fatal("etcd's stream has ended before the agent was told")
	default:
	}
	w.told()
	etcd.letGo(t, time.Second)
	w.stop()
	w.mustHaveNothing()
	lines := strings.Split(strings.TrimSpace(w.log.String()), "\n")
	if last := lines[len(lines)-1]; !strings.Contains(last, `"uploadsLeft":0`) || strings.Contains(w.log.String(), `"failed"`) {
		t.Errorf("the log ends with %s, want how many uploads are left and no failure", last)
	}
}

func TestAnUploadThatTheLastLookEndsIsNotLeft(t *testing.T) {
	t.Parallel()
	w, etcd := beside(t, nil)
	etcd.database = random(40 << 20)
	part, came, look := make(chan struct{}), make(chan struct{}), make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{Hold: part, Held: came, Bytes: 64 << 20})
	w.store.Next("ListMultipartUploads", storetest.Fault{}, storetest.Fault{Hold: look})
	w.start()
	<-came
	w.told()
	w.store.Await(t, "ListMultipartUploads", 2)
	close(part)
	for deadline := time.Now().Add(5 * time.Second); len(w.uploads()) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the late part brought no upload back")
		}
	}
	close(look)
	w.stop()
	w.mustHaveNothing()
	lines := strings.Split(strings.TrimSpace(w.log.String()), "\n")
	if last := lines[len(lines)-1]; !strings.Contains(last, `"uploadsLeft":0`) {
		t.Errorf("the store has no upload, and the log ends with %s", last)
	}
}

func reversed[E any](all []E) []E {
	all = slices.Clone(all)
	slices.Reverse(all)
	return all
}
