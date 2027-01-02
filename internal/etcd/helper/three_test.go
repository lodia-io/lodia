// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

type three struct {
	t       *testing.T
	all     *tenant
	binary  string
	members []*member
}

func newThree(t *testing.T, host string) *three {
	t.Helper()
	c := &three{t: t, all: newTenant(t, host), binary: testetcd.EngineBinary(t)}
	for i := range 3 {
		c.members = append(c.members, c.pod(i))
	}
	c.members[0].born()
	c.members[0].put()
	for i, m := range c.members[1:] {
		m.say(join(c.adds(i + 1)))
		m.start()
		c.promotes(i + 1)
	}
	return c
}

func (c *three) pod(ordinal int) *member {
	c.t.Helper()
	return c.all.member(c.t, ordinal, runs, c.binary)
}

func (c *three) list() *clientv3.MemberListResponse {
	c.t.Helper()
	list, err := c.members[0].dial().MemberList(soon(c.t))
	if err != nil {
		c.t.Fatal(err)
	}
	return list
}

func (c *three) id(ordinal int) uint64 {
	c.t.Helper()
	for _, m := range c.list().Members {
		if slices.Contains(m.GetPeerURLs(), c.all.peers[ordinal]) {
			return m.GetID()
		}
	}
	c.t.Fatalf("the cluster lists no member at %s", c.all.peers[ordinal])
	return 0
}

func (c *three) adds(ordinal int) string {
	c.t.Helper()
	client, learner := c.members[0].dial(), ""
	eventually(c.t, "a second other than the last learner's, whose ID etcd would give again", func() bool {
		added, err := client.MemberAddAsLearner(soon(c.t), []string{c.all.peers[ordinal]})
		if err != nil {
			return false
		}
		learner = etcdpage.ID(added.Member.GetID()).String()
		return true
	})
	return learner
}

func (c *three) promotes(ordinal int) {
	c.t.Helper()
	c.members[ordinal].awaitData()
	id, client := c.id(ordinal), c.members[0].dial()
	eventually(c.t, "the learner is promoted", func() bool {
		_, err := client.MemberPromote(soon(c.t), id)
		return err == nil
	})
	c.members[ordinal].awaitReady()
}

func (c *three) removes(ordinal int) {
	c.t.Helper()
	if _, err := c.members[0].dial().MemberRemove(soon(c.t), c.id(ordinal)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *three) voteAndServe() {
	c.t.Helper()
	list := c.list()
	if len(list.Members) != 3 || slices.ContainsFunc(list.Members, func(m *etcdserverpb.Member) bool { return m.GetIsLearner() || m.GetName() == "" }) {
		c.t.Errorf("the cluster lists %v, want three that vote", list.Members)
	}
	for _, m := range c.members {
		if got, err := m.dial().Get(soon(c.t), "/held"); err != nil || len(got.Kvs) != 1 {
			c.t.Errorf("%s has %v, %v, want the key that was written first", m.name, got, err)
		}
		if page := m.page(); page.State != etcdpage.StateRuns || page.Failed != "" || page.Cluster == nil || *page.Cluster != c.members[0].cluster(wordA) {
			c.t.Errorf("the page of %s says %+v, want the cluster %s", m.name, page, c.members[0].cluster(wordA))
		}
	}
}

func (m *member) awaitData() {
	m.t.Helper()
	var page etcdpage.Page
	eventually(m.t, "the page names the learner's cluster", func() bool {
		page = m.page()
		return page.State == etcdpage.StateRuns && page.Cluster != nil
	})
	for _, dir := range []string{m.claim, m.cfg.Own} {
		if n, err := readNote(dir); err != nil || n == nil || !slices.Contains(n.Words, page.Word) {
			m.t.Errorf("the page says %+v while %s in %s says %+v, %v, want the cluster only once the word is noted", page, noteFile, dir, n, err)
		}
	}
}

func (m *member) failsWithoutData() bool {
	m.t.Helper()
	var page etcdpage.Page
	eventually(m.t, "the learner runs on its data or says why not", func() bool {
		page = m.page()
		return page.State == etcdpage.StateFailed || page.State == etcdpage.StateRuns && page.Cluster != nil
	})
	if page.State == etcdpage.StateRuns {
		return false
	}
	if data, err := ownerOf(filepath.Join(m.claim, "etcd", "member", "wal")); data != nil || err != nil {
		m.t.Errorf("the page says %+v beside the data of %v, %v, want a word to fail only where there is none", page, data, err)
	}
	return true
}

func (m *member) kill() {
	m.t.Helper()
	m.signal(syscall.SIGKILL)
	m.ended()
}

func (m *member) startedNoEtcdSince(launches int) {
	m.t.Helper()
	if now := m.launches(); len(now) != launches {
		m.t.Errorf("%s started etcd as %v, want no start after the first %d", m.name, now[launches:], launches)
	}
	if _, err := get(m.etcd + livePath); err == nil {
		m.t.Errorf("an etcd answers at %s, want none", m.etcd)
	}
}

func TestThreeMembersThatLoseTheirProcessesAtOnceComeBack(t *testing.T) {
	t.Parallel()
	c := newThree(t, "::1")
	c.voteAndServe()
	for _, m := range c.members {
		m.remove(m.cfg.Word)
		m.signal(syscall.SIGKILL)
	}
	for _, m := range c.members {
		m.ended()
	}
	for _, m := range c.members {
		m.start()
	}
	for _, m := range c.members {
		m.awaitReady()
		if launches := m.launches(); len(launches) != 2 || !strings.HasSuffix(launches[1], " --initial-cluster-state=existing\n") || strings.Contains(launches[1], "--initial-cluster=") {
			t.Errorf("%s started as %v, want one more start, on its data alone", m.name, launches)
		}
	}
	c.voteAndServe()
}

func TestAPodBesideItsSuccessorTakesNoLearnersPlace(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	old := c.members[2]
	old.kill()
	c.removes(2)
	learner := c.adds(2)
	before := sums(t, old.claim)
	old.start()
	old.await(etcdpage.StateNotListed)

	c.members[2] = c.pod(2)
	c.members[2].start()
	c.members[2].await(etcdpage.StateNotListed)
	time.Sleep(10 * old.times.table)
	old.unchanged(before)
	old.startedNoEtcdSince(1)
	c.members[2].startedNoEtcdSince(0)

	c.members[2].say(join(learner))
	c.promotes(2)
	c.voteAndServe()
	c.members[2].noted(c.members[2].claim, "join-"+learner)
	if page := old.await(etcdpage.StateDataLost); page.Cluster != nil {
		t.Errorf("the page says %+v, want no data once it is set aside", page)
	}
	if launches := old.launches(); len(launches) != 1 {
		t.Errorf("%s started as %v, want the old pod's first start alone", old.name, launches)
	}
}

func TestTheWordOfItsBirthMakesNoClusterBesideTheLivingOne(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	first := c.members[0]
	first.kill()
	etcd := filepath.Join(first.claim, "etcd")
	for _, gone := range [][]string{{etcd}, {etcd, filepath.Join(first.claim, noteFile), filepath.Join(first.cfg.Own, noteFile)}} {
		first.remove(gone...)
		first.start()
		if page := first.await(etcdpage.StateDataLost); page.Word != wordA || page.Cluster != nil {
			t.Errorf("without %v the page says %+v, want the word and no data", gone, page)
		}
		time.Sleep(10 * first.times.table)
		first.startedNoEtcdSince(1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		if got, err := first.dial().Get(ctx, "/held", clientv3.WithSerializable()); err == nil {
			t.Errorf("without %v a client is answered with %v, want no answer", gone, got)
		}
		cancel()
		first.stop()
	}
}

func TestAnEmptiedVolumeBesideTwoIsDataLostAndNoDataWithoutAQuorum(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	lost, id := c.members[1], c.id(1)
	lost.kill()
	lost.remove(filepath.Join(lost.claim, "etcd"), filepath.Join(lost.claim, noteFile), filepath.Join(lost.cfg.Own, noteFile), lost.cfg.Word)
	lost.start()
	lost.await(etcdpage.StateDataLost)
	if c.id(1) != id {
		t.Errorf("the cluster lists %x at %s, want %x as before", c.id(1), c.all.peers[1], id)
	}

	c.members[2].kill()
	survivor := c.members[0].dial()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := survivor.Put(ctx, "/voted", "1"); err == nil {
		t.Error("one member of three took a write, so the one without data voted")
	}
	lost.stop()
	lost.start()
	eventually(t, "the page says NoData", func() bool {
		page := lost.page()
		if page.State != "" && page.State != etcdpage.StateNoData {
			t.Fatalf("the page says %+v beside a member without a quorum, want NoData", page)
		}
		return page.State == etcdpage.StateNoData
	})
	if list, err := survivor.MemberList(soon(t), clientv3.WithSerializable()); err != nil || len(list.Members) != 3 {
		t.Errorf("the survivor lists %v, %v, want three from its own state", list, err)
	}
	lost.startedNoEtcdSince(1)
}

func TestTwoMembersWithSwappedVolumesAreForeign(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	a, b := c.members[1], c.members[2]
	a.kill()
	b.kill()
	a.claim, b.claim = b.claim, a.claim
	a.cfg.Etcd[2], b.cfg.Etcd[2] = b.cfg.Etcd[2], a.cfg.Etcd[2]
	for _, m := range []*member{a, b} {
		before := sums(t, m.claim)
		m.start()
		m.await(etcdpage.StateForeign)
		time.Sleep(5 * m.times.table)
		m.unchanged(before)
		m.startedNoEtcdSince(1)
	}
}

func TestAWordToJoinThatDoesNotHoldChangesNothing(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	old := c.members[2]
	old.kill()
	fails := func(source string) {
		t.Helper()
		before := sums(t, old.claim)
		old.say(join(source))
		old.start()
		if page := old.await(etcdpage.StateFailed); page.Word != "join-"+source || !strings.Contains(page.Failed, source) {
			t.Errorf("the page says %+v, want the word and the member %s", page, source)
		}
		time.Sleep(5 * old.times.table)
		old.unchanged(before)
		old.startedNoEtcdSince(1)
		old.stop()
	}
	fails("00000000000000aa")

	c.removes(2)
	learner := c.adds(2)
	c.members[2] = c.pod(2)
	c.members[2].say(join(learner))
	c.members[2].start()
	c.members[2].awaitData()
	eventually(t, "the learner has its name", func() bool {
		return slices.ContainsFunc(c.list().Members, func(m *etcdserverpb.Member) bool { return m.GetIsLearner() && m.GetName() != "" })
	})
	fails(learner)
}

func TestAWordToJoinWaitsForTheClusterAndThenDeletesTheRemovedMembersData(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	m := c.members[2]
	m.kill()
	c.removes(2)
	learner := c.adds(2)
	m.write("etcd.aside/member/snap/db", "older")
	before := sums(t, m.claim)
	for _, other := range c.members[:2] {
		other.kill()
	}
	m.say(join(learner))
	m.start()
	eventually(t, "the page says what it waits for", func() bool { return strings.Contains(m.page().Waits, "answer") })
	time.Sleep(20 * m.times.table)
	if page := m.page(); page.State != "" || page.Word != "join-"+learner {
		t.Errorf("the page says %+v while nobody answers, want no decision", page)
	}
	m.unchanged(before)
	m.startedNoEtcdSince(1)

	for _, other := range c.members[:2] {
		other.start()
	}
	c.promotes(2)
	c.voteAndServe()
	if got := etcdpage.ID(c.id(2)).String(); got != learner {
		t.Errorf("the cluster lists %s at %s, want the learner %s", got, c.all.peers[2], learner)
	}
	if left := lacking(sums(t, m.claim), filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, noteFile)); len(left) > 0 {
		t.Errorf("the claim holds %v beside the new data, want nothing that was set aside", left)
	}
}

func TestTheNewestDataOfAMemberThatIsNotListedLiesSetAside(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	m := c.members[2]
	m.kill()
	c.removes(2)
	m.write("etcd.aside/member/snap/older", "older")
	etcd := filepath.Join(m.claim, "etcd")
	want := moved(lacking(sums(t, m.claim), etcd+".aside"), etcd, etcd+".aside")
	for range 2 {
		m.start()
		m.await(etcdpage.StateNotListed)
		time.Sleep(5 * m.times.table)
		if got := sums(t, m.claim); !maps.Equal(got, want) {
			t.Errorf("the claim holds\n%v\nwant the newest data set aside whole and nothing older\n%v", got, want)
		}
		m.startedNoEtcdSince(1)
		m.stop()
	}
}

func TestALeaderThatIsToldToEndHandsLeadershipOverFirst(t *testing.T) {
	t.Parallel()
	c := newThree(t, "127.0.0.1")
	status := func(m *member) *clientv3.StatusResponse {
		t.Helper()
		got, err := m.dial().Status(soon(t), m.client)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	at := slices.IndexFunc(c.members, func(m *member) bool { s := status(m); return s.Leader == s.Header.GetMemberId() })
	if at < 0 {
		t.Fatal("no member leads")
	}
	leader, others := c.members[at], slices.Delete(slices.Clone(c.members), at, at+1)
	led := status(leader).Header.GetMemberId()
	client, watched := others[0].dial(), others[1].dial()

	ended, lost := make(chan struct{}), make(chan []error, 1)
	go func() {
		var failed []error
		for over := false; !over; {
			select {
			case <-ended:
				over = true
			default:
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			if _, err := client.Put(ctx, "/meanwhile", "1"); err != nil {
				failed = append(failed, err)
			}
			cancel()
		}
		lost <- failed
	}()
	leader.run.tell()
	go func() {
		<-leader.run.done
		close(ended)
	}()
	handed := false
	for over, end := false, time.Now().Add(within); !over; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the leader has not ended within %s", within)
		}
		got, err := watched.Status(soon(t), others[1].client)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ended:
			over = true
		default:
			handed = handed || got.Leader != 0 && got.Leader != led
		}
	}
	if !handed {
		t.Errorf("the leader %x ended before another led", led)
	}
	if failed := <-lost; len(failed) > 1 {
		t.Errorf("%d writes at another member failed, want at most the one that raft drops while it hands leadership over: %v", len(failed), failed)
	}
	if _, code := leader.ended(); code != 143 {
		t.Errorf("the helper ended with %d, want 143", code)
	}
}

func TestALearnerThatWasSentADatabaseStartsOnIt(t *testing.T) {
	t.Parallel()
	c := &three{t: t, all: newTenant(t, "127.0.0.1"), binary: testetcd.EngineBinary(t)}
	c.members = []*member{c.pod(0), c.pod(1)}
	first, m := c.members[0], c.members[1]
	first.cfg.Etcd = append(first.cfg.Etcd, "--snapshot-count=10", "--snapshot-catchup-entries=10")
	first.born()
	for range 50 {
		first.put()
	}
	m.times.look = time.Hour
	snaps := func(pattern string) []string {
		files, err := filepath.Glob(filepath.Join(m.claim, "etcd", "member", "snap", pattern))
		if err != nil {
			t.Fatal(err)
		}
		return files
	}
	learner := ""
	eventually(t, "the learner is ended with the database that it was sent and no entry", func() bool {
		learner = c.adds(1)
		m.say(join(learner))
		m.remove(m.starts)
		m.start()
		for end := time.Now().Add(within); len(snaps("*.snap.db"))+len(snaps("*.snap")) == 0 && time.Now().Before(end); time.Sleep(time.Millisecond) {
		}
		first.signal(syscall.SIGSTOP)
		eventually(t, "the database is in the log", func() bool { return len(snaps("*.snap")) > 0 })
		m.awaitData()
		m.kill()
		first.signal(syscall.SIGCONT)
		if m.holdsAnEntry() {
			c.removes(1)
			return false
		}
		return true
	})
	database := snaps("*.snap")

	m.start()
	eventually(t, "etcd has started again", func() bool { return len(m.launches()) == 2 })
	if again := m.launches()[1]; strings.Contains(again, "--initial-cluster=") {
		t.Errorf("etcd started again as %s, want it on the data that it was sent", again)
	}
	m.awaitData()
	if again := snaps("*.snap"); len(again) == 0 || again[0] != database[0] {
		t.Errorf("the learner has the databases %v, and was sent %v first", again, database)
	}
	if got := etcdpage.ID(c.id(1)).String(); got != learner {
		t.Errorf("the cluster lists %s, want the learner %s", got, learner)
	}
	c.promotes(1)
	if got, err := m.dial().Get(soon(t), "/held"); err != nil || len(got.Kvs) != 1 {
		t.Errorf("the member has %v, %v, want the key", got, err)
	}
}

func (m *member) holdsAnEntry() bool {
	m.t.Helper()
	files, err := filepath.Glob(filepath.Join(m.claim, "etcd", "member", "wal", "*.wal"))
	if err != nil || len(files) != 1 {
		m.t.Fatalf("the log has the files %v, %v, want one", files, err)
	}
	f, err := os.Open(files[0])
	if err != nil {
		m.t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	log, record := wal.NewDecoder(fileutil.NewFileReader(f)), &walpb.Record{}
	for {
		switch err := log.Decode(record); {
		case errors.Is(err, io.EOF):
			return false
		case err != nil:
			m.t.Fatal(err)
		}
		switch record.GetType() {
		case wal.CrcType:
			log.UpdateCRC(record.GetCrc())
		case wal.EntryType:
			return true
		}
	}
}

func TestALearnerServesWhereverItsFirstStartWasKilled(t *testing.T) {
	t.Parallel()
	c := &three{t: t, all: newTenant(t, "127.0.0.1"), binary: testetcd.EngineBinary(t)}
	c.members = []*member{c.pod(0), c.pod(1)}
	c.members[0].born()
	m := c.members[1]
	for i := range 6 {
		learner := c.adds(1)
		m.say(join(learner))
		m.remove(m.starts)
		m.start()
		eventually(t, "etcd has started", func() bool { return m.pid() > 0 })
		time.Sleep(time.Duration(i) * 40 * time.Millisecond)
		m.kill()

		m.start()
		if etcdGaveItsNameFirst := m.failsWithoutData(); etcdGaveItsNameFirst {
			m.say("")
			m.await(etcdpage.StateDataLost)
			c.removes(1)
			learner = c.adds(1)
			m.say(join(learner))
		}
		m.awaitData()
		status, err := m.dial().Status(soon(t), m.client)
		if err != nil {
			t.Fatal(err)
		}
		if got := etcdpage.ID(status.Header.GetMemberId()).String(); got != learner {
			t.Errorf("after a kill %d ms into the start the member is %s, want the learner %s", i*40, got, learner)
		}
		m.kill()
		c.removes(1)
	}
}
