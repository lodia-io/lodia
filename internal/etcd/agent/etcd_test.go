// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

type etcd struct {
	*testetcd.Member
	*clientv3.Client
	t     *testing.T
	files *testetcd.TLS
}

func clientOf(t *testing.T, member *testetcd.Member, files *testetcd.TLS) *etcd {
	t.Helper()
	conf, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{member.ClientURL}, TLS: conf, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return &etcd{Member: member, Client: client, t: t, files: files}
}

func startEtcd(t *testing.T, cfg testetcd.Config) *etcd {
	t.Helper()
	cfg.TLS = testetcd.NewTLS(t)
	return clientOf(t, testetcd.StartEngine(t, cfg), cfg.TLS)
}

func (e *etcd) put(key string) {
	e.t.Helper()
	if _, err := e.Put(e.t.Context(), key, "x"); err != nil {
		e.t.Fatal(err)
	}
}

func (e *etcd) etcdctl() []byte {
	e.t.Helper()
	stream, err := e.Snapshot(e.t.Context())
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	raw, err := io.ReadAll(stream)
	if err != nil {
		e.t.Fatal(err)
	}
	return raw
}

func (e *etcd) statusOf(save []byte) string {
	e.t.Helper()
	file := filepath.Join(e.t.TempDir(), "save.db")
	if err := os.WriteFile(file, save, 0o600); err != nil {
		e.t.Fatal(err)
	}
	etcdutl := filepath.Join(filepath.Dir(testetcd.EngineBinary(e.t)), "etcdutl")
	out, err := exec.CommandContext(e.t.Context(), etcdutl, "snapshot", "status", "--write-out=json", file).Output()
	if err != nil {
		e.t.Fatalf("etcdutl says of the save: %v: %s", err, out)
	}
	return string(out)
}

func (e *etcd) alarms() int {
	e.t.Helper()
	answer, err := e.AlarmList(e.t.Context())
	if err != nil {
		e.t.Fatal(err)
	}
	return len(answer.Alarms)
}

func (e *etcd) agent(change func(cfg *Config)) *world {
	e.t.Helper()
	return e.agentAt(storetest.New(e.t, "saves"), change)
}

func (e *etcd) agentAt(store *storetest.S3, change func(cfg *Config)) *world {
	e.t.Helper()
	cfg := configFor(e.t, store, e.ClientURL, e.files)
	if change != nil {
		change(&cfg)
	}
	return prepare(e.t, cfg, store, e.files)
}

func (e *etcd) keepsWriting() {
	ctx, stop := context.WithCancel(e.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ctx.Err() == nil; i++ {
			_, _ = e.Put(ctx, "/written", fmt.Sprint(i))
			time.Sleep(50 * time.Millisecond)
		}
	}()
	e.t.Cleanup(func() {
		stop()
		<-done
	})
}

func TestASaveIsWhatEtcdctlSaves(t *testing.T) {
	t.Parallel()
	e := startEtcd(t, testetcd.Config{})
	e.put("/a")
	w := e.agent(nil).start()
	page := w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	if page.Newest.Version != "3.7.0" || page.Newest.Revision != 2 {
		t.Errorf("the newest save is %+v", page.Newest)
	}
	for i := range 20 {
		want, id := e.statusOf(e.etcdctl()), fmt.Sprint("request-", i)
		w.ask(id)
		object := w.await("the request is done", func(p etcdpage.Saves) bool { return p.Asked[id].Done != nil }).Asked[id].Done.Object
		if e.statusOf(e.etcdctl()) != want {
			continue
		}
		if got := e.statusOf(w.fetch(object)); got != want {
			t.Errorf("etcdutl says %s of the save, and %s of etcdctl's before and behind it", got, want)
		}
		return
	}
	t.Fatal("etcd's database did not stand still around any of 20 saves")
}

func TestSavesOfARunningEtcd(t *testing.T) {
	e := startEtcd(t, testetcd.Config{})
	e.put("/a")
	e.put("/b")
	e.keepsWriting()

	t.Run("a clock that is put right under the agent", func(t *testing.T) {
		t.Parallel()
		w := e.in(t).agent(func(cfg *Config) { cfg.Period = 2 * time.Second })
		w.clock.put(2 * time.Hour)
		w.start()
		ahead := w.await("a second save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Newest.Cause == "period" })
		if time.Until(ahead.Newest.Time) < time.Hour {
			t.Fatalf("the clock that runs ahead dates a save %s", ahead.Newest.Time)
		}
		w.clock.put(0)
		right := time.Now()
		page := w.await("a save follows", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Newest.Time.Before(ahead.Newest.Time) })
		if took := time.Since(right); took > 4*time.Second || page.Newest.Revision < ahead.Newest.Revision || page.Current.After(time.Now()) {
			t.Errorf("%s later the page is %s, want a save of this revision or a newer one within a period", took, text(page))
		}
	})

	t.Run("a save that is dated in the future", func(t *testing.T) {
		t.Parallel()
		w := e.in(t).agent(func(cfg *Config) { cfg.Period, cfg.Schedule = time.Hour, hourly })
		future := key(e.cluster(), 2, time.Now().Add(48*time.Hour), objectstore.CauseScheduled)
		w.put(future)
		w.start()
		page := w.await("a newer one is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Newest.Object != future })
		if page.Newest.Cause != "scheduled" || page.Newest.Revision <= 2 {
			t.Errorf("the newest save is %+v", page.Newest)
		}
	})

	t.Run("what the retention keeps of saves by the schedule", func(t *testing.T) {
		t.Parallel()
		w := e.in(t).agent(func(cfg *Config) { cfg.Schedule, cfg.Keep = "0 * * * *", 4 })
		w.start()
		page := w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
		for range 6 {
			before := page.Newest.Object
			w.clock.pass(time.Hour)
			page = w.await("a scheduled save is done", func(p etcdpage.Saves) bool {
				return p.Newest.Object != before && p.Newest.Cause == "scheduled" && p.Saving == nil
			})
			if late := page.Newest.Time.Sub(page.Due); late > 0 || late < -time.Hour {
				t.Errorf("after the save of %s the next is due at %s", page.Newest.Time, page.Due)
			}
		}
		w.skipPause(&w.state.failed.retention)
		w.await("four are left", func(etcdpage.Saves) bool { return len(w.objects()) == 4 })
		ahead := key(e.cluster(), 2, time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), objectstore.CauseScheduled)
		w.put(ahead)
		before := page.Newest.Object
		w.clock.pass(time.Hour)
		page = w.await("one more is done", func(p etcdpage.Saves) bool { return p.Newest.Object != before })
		if page.Newest.Revision == 2 {
			t.Errorf("the newest save is %s, by a clock that ran ahead", page.Newest.Object)
		}
		w.skipPause(&w.state.failed.retention)
		w.await("the older revision of a later date is deleted", func(etcdpage.Saves) bool { return !slices.Contains(w.objects(), ahead) })
	})

	t.Run("what the retention keeps of saves by period and of those asked for", func(t *testing.T) {
		t.Parallel()
		w := e.in(t).agent(func(cfg *Config) { cfg.Period = time.Minute })
		w.start()
		w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
		roll := w.asked("roll?as=scheduled").Asked["roll"].Done.Object
		plain := w.asked("plain").Asked["plain"].Done.Object
		page := w.await("the page is there", func(etcdpage.Saves) bool { return true })
		for range 4 {
			before := page.Newest.Object
			e.put("/moved")
			w.clock.pass(2 * time.Minute)
			page = w.await("a save by period is done", func(p etcdpage.Saves) bool { return p.Newest.Object != before })
		}
		w.await("the retention went through", func(etcdpage.Saves) bool { return len(w.objects()) == 4 })
		if objects := w.objects(); !slices.Contains(objects, roll) || slices.Contains(objects, plain) {
			t.Errorf("the store has %q, want %s and not %s", objects, roll, plain)
		}
	})

	t.Run("an open save that is broken off again and again", func(t *testing.T) {
		t.Parallel()
		w := e.in(t).agent(func(cfg *Config) { cfg.Period = time.Minute })
		w.start()
		first := w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
		refuse := storetest.Fault{Status: 403, Code: "AccessDenied"}
		w.store.Next("UploadPart", refuse, refuse, refuse, refuse)
		e.put("/moved")
		for tries := range 4 {
			w.clock.pass(5 * time.Minute)
			page := w.await("another try failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count > tries })
			if page.Newest.Object != first.Newest.Object || !page.Due.Before(w.clock.wall()) {
				t.Errorf("the page is %s, want the save before and one that is late", text(page))
			}
		}
		w.clock.pass(5 * time.Minute)
		w.await("the next save is done", func(p etcdpage.Saves) bool {
			return p.Newest.Object != first.Newest.Object && p.Failed.Save == nil
		})
		w.await("nothing is left of the others", func(etcdpage.Saves) bool { return len(w.uploads()) == 0 && len(w.objects()) == 2 })
	})
}

func (e *etcd) in(t *testing.T) *etcd {
	return &etcd{Member: e.Member, Client: e.Client, t: t, files: e.files}
}

func (e *etcd) cluster() etcdpage.ID {
	e.t.Helper()
	status, err := e.Status(context.Background(), e.ClientURL)
	if err != nil {
		e.t.Fatal(err)
	}
	return etcdpage.ID(status.Header.GetClusterId())
}

func TestTwoClustersUnderOneControlPlaneTouchNothingOfEachOther(t *testing.T) {
	t.Parallel()
	store := storetest.New(t, "saves")
	old, living := startEtcd(t, testetcd.Config{Token: "old"}), startEtcd(t, testetcd.Config{Token: "living"})
	often := func(cfg *Config) { cfg.Period, cfg.Keep = time.Second, 1 }
	first, second := old.agentAt(store, often), living.agentAt(store, often)
	first.start()
	second.start()
	for _, pod := range []struct {
		*world
		*etcd
	}{{first, old}, {second, living}} {
		for range 6 {
			before := pod.await("a save is done", func(p etcdpage.Saves) bool { return p.Newest != nil }).Newest.Object
			pod.etcd.put("/moved")
			pod.clock.pass(2 * time.Second)
			pod.await("the next one is done", func(p etcdpage.Saves) bool { return p.Newest.Object != before })
		}
	}
	three := func(cluster etcdpage.ID) func(etcdpage.Saves) bool {
		return func(etcdpage.Saves) bool {
			entries, _ := store.Under(ownPrefix + "/snapshots/" + cluster.String() + "/")
			return len(entries) == 3
		}
	}
	first.await("the old cluster has three saves", three(old.cluster()))
	second.await("the living cluster has three saves", three(living.cluster()))
}

func TestAVolumeThatWasPutBackSavesNothingUntilTheNewerSavesAreGone(t *testing.T) {
	t.Parallel()
	e := startEtcd(t, testetcd.Config{})
	e.put("/a")
	w := e.agent(nil).start()
	early := w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil }).Newest.Object
	file := filepath.Join(t.TempDir(), "early.db")
	if err := os.WriteFile(file, w.fetch(early), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		e.put("/a")
	}
	late := w.asked("late").Asked["late"].Done.Object
	w.stop()
	before := e.cluster()
	e.Restore(file, testetcd.Config{TLS: e.files})
	e.Restart(testetcd.Config{TLS: e.files})
	back := clientOf(t, e.Member, e.files)
	if got := back.cluster(); got != before {
		t.Fatalf("the cluster that was put back is %s, want %s", got, before)
	}
	next := back.agentAt(w.store, func(cfg *Config) { cfg.Period = time.Second }).start()
	page := next.await("the save failed twice", func(p etcdpage.Saves) bool { return p.Failed.Save != nil && p.Failed.Save.Count > 1 })
	if page.Failed.Save.Words != errBehind.Error() || page.Newest.Object != late {
		t.Errorf("the page is %s, want words of a volume that was put back", text(page))
	}
	if got := next.objects(); !slices.Equal(got, []string{early, late}) {
		t.Errorf("the store has %q, want what was there", got)
	}
	back.put("/b")
	b, err := w.cfg.Store.open()
	if err != nil {
		t.Fatal(err)
	}
	gone, err := objectstore.ParseSave(late)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteSave(t.Context(), gone); err != nil {
		t.Fatal(err)
	}
	next.clock.pass(time.Minute)
	page = next.await("saves go on", func(p etcdpage.Saves) bool {
		return p.Failed.Save == nil && p.Newest != nil && p.Newest.Object != early
	})
	if page.Newest.Revision >= gone.Revision || page.Newest.Cause != "period" {
		t.Errorf("the newest save is %+v", page.Newest)
	}
}

func TestAFullEtcdIsSavedWhenItIsAskedFor(t *testing.T) {
	t.Parallel()
	e := startEtcd(t, testetcd.Config{QuotaBackendBytes: 16 << 20})
	w := e.agent(nil).start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil })
	full := false
	for i := 0; i < 100 && !full; i++ {
		_, err := e.Put(t.Context(), fmt.Sprint("/", i), string(random(1<<20)))
		full = err != nil
	}
	if !full || e.alarms() == 0 {
		t.Fatal("etcd raised no alarm")
	}
	page := w.asked("one")
	if page.Newest.Object != page.Asked["one"].Done.Object || page.Newest.Bytes < 15<<20 {
		t.Errorf("the page is %s, want the save of a full etcd", text(page))
	}
}

func TestAMemberThatStandsStillForAMomentIsSavedAndOneThatStaysSoIsGivenUp(t *testing.T) {
	t.Parallel()
	e := startEtcd(t, testetcd.Config{})
	w := e.agent(nil)
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{}, storetest.Fault{Hold: hold})
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
	contents := random(60 << 20)
	for i := range 60 {
		if _, err := e.Put(t.Context(), fmt.Sprint("/", i), string(contents[i<<20:(i+1)<<20])); err != nil {
			t.Fatal(err)
		}
	}
	stands := func(d time.Duration, look func()) {
		e.Signal(syscall.SIGSTOP)
		defer e.Signal(syscall.SIGCONT)
		time.Sleep(d)
		look()
	}
	w.ask("one")
	w.store.Await(t, "UploadPart", 2)
	stands(3*time.Second, func() {
		page, err := w.get()
		if err != nil || page.Saving == nil || !page.Leads || page.Silent.IsZero() {
			t.Errorf("after 3 s the page is %s, %v, want an open save, a member that leads and is silent", text(page), err)
		}
	})
	w.await("the member answers again", func(p etcdpage.Saves) bool { return p.Silent.IsZero() })
	close(hold)
	w.await("the save is done", func(p etcdpage.Saves) bool { return p.Asked["one"].Done != nil })

	again := make(chan struct{})
	defer close(again)
	sent := count(w.store.Operations(), "UploadPart")
	w.store.Next("UploadPart", storetest.Fault{Hold: again})
	w.ask("two")
	w.store.Await(t, "UploadPart", sent+1)
	begun := time.Now()
	stands(10*time.Second, func() {
		page, err := w.get()
		if err != nil || !page.Leads || !page.Read || page.Newest == nil {
			t.Errorf("after 10 s the page is %s, %v, want a member that leads and what was known", text(page), err)
		}
		if since := page.Silent.Sub(begun); since < -3*time.Second || since > 3*time.Second {
			t.Errorf("the member is silent since %s, and stands still since %s", page.Silent, begun.UTC())
		}
		if failed := page.Asked["two"].Failed; failed == nil || failed.Words != errUnseen.Error() {
			t.Errorf("the save failed as %+v, want %q", failed, errUnseen)
		}
	})
	w.clock.pass(time.Minute)
	w.await("the next try is done", func(p etcdpage.Saves) bool { return p.Asked["two"].Done != nil })
}

func TestAnOpenSaveGoesOnWhileTheLeadershipMovesAway(t *testing.T) {
	t.Parallel()
	files := testetcd.NewTLS(t)
	cluster := testetcd.StartEngineCluster(t, 3, func(_ int, cfg *testetcd.Config) { cfg.TLS = files })
	members := make([]*etcd, len(cluster.Members))
	for i, member := range cluster.Members {
		members[i] = clientOf(t, member, files)
	}
	status := func(e *etcd) *clientv3.StatusResponse {
		answer, err := e.Status(t.Context(), e.ClientURL)
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}
	lead := func(to *etcd) {
		target := status(to).Header.GetMemberId()
		for deadline := time.Now().Add(20 * time.Second); status(to).Leader != target; time.Sleep(50 * time.Millisecond) {
			for _, e := range members {
				if answer := status(e); answer.Leader == answer.Header.GetMemberId() {
					_, _ = e.MoveLeader(t.Context(), target)
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("the leadership did not move")
			}
		}
	}
	ours := members[0]
	lead(ours)
	w := ours.agent(func(cfg *Config) { cfg.Period = time.Hour })
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{}, storetest.Fault{Hold: hold})
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
	ours.put("/a")
	w.ask("one")
	w.store.Await(t, "UploadPart", 2)
	lead(members[1])
	page := w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
	if page.Saving == nil || page.Read || page.Newest != nil {
		t.Errorf("the page is %s, want an open save and nothing of the bucket", text(page))
	}
	close(hold)
	object := w.await("the save is done", func(p etcdpage.Saves) bool { return p.Asked["one"].Done != nil && p.Newest == nil }).Asked["one"].Done.Object
	listed := count(w.store.Operations(), "ListObjectsV2")
	lead(ours)
	page = w.await("the directory is read", func(p etcdpage.Saves) bool { return p.Leads && p.Newest != nil })
	if count(w.store.Operations(), "ListObjectsV2") == listed || page.Newest.Object != object {
		t.Errorf("the page is %s, want what the store lists", text(page))
	}
}

func TestBesideASlowStoreAndARequestABusyEtcdIsNotFilled(t *testing.T) {
	t.Parallel()
	const (
		quota = 64 << 20
		value = 64 << 10
		keys  = 1 << 9
	)
	e := startEtcd(t, testetcd.Config{QuotaBackendBytes: quota})
	contents := random(keys * value)
	overwrite := func(i int) error {
		i %= keys
		_, err := e.Put(t.Context(), fmt.Sprintf("/%05d", i), string(contents[i*value:(i+1)*value]))
		return err
	}
	for i := range keys {
		if err := overwrite(i); err != nil {
			t.Fatal(err)
		}
	}
	w := e.agent(nil)
	slow := make([]storetest.Fault, 20)
	for i := range slow {
		slow[i] = storetest.Fault{Rate: 1 << 20}
	}
	w.store.Next("UploadPart", slow...)
	w.start()
	w.store.Await(t, "UploadPart", 1)
	w.ask("roll?as=scheduled")
	var refused atomic.Int64
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(4 * time.Millisecond):
			}
			if overwrite(i) != nil {
				refused.Add(1)
			}
			if i%50 == 0 {
				if answer, err := e.Get(t.Context(), "/"); err == nil {
					_, _ = e.Compact(t.Context(), answer.Header.GetRevision())
				}
			}
		}
	}()
	page := w.await("the save failed", func(p etcdpage.Saves) bool { return p.Failed.Save != nil })
	if words := page.Failed.Save.Words; words != errFile.Error() && words != errInUse.Error() {
		t.Errorf("the page says %q, want that etcd grew", words)
	}
	time.Sleep(8 * time.Second)
	close(stop)
	<-stopped
	if n := refused.Load(); n > 0 || e.alarms() > 0 {
		t.Errorf("etcd refused %d writes and has %d alarms", n, e.alarms())
	}
	for _, object := range w.objects() {
		w.fetch(object)
	}
	if !strings.Contains(w.log.String(), "grew") {
		t.Error("the log does not say why the save was given up")
	}
}
