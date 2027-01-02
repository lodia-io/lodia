// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestTheFirstOfTheFlagsThatAreMissingIsNamed(t *testing.T) {
	for range 20 {
		_, err := New(Config{Page: ":0", Etcd: []string{"etcd"}}, slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), "--name ") {
			t.Fatalf("a command line without flags is refused with %v, want the first of them each time", err)
		}
	}
}

func TestWithoutDataAndWithoutAWordNoEtcdStarts(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	if err := os.Mkdir(filepath.Join(m.claim, etcdpage.FetchDir), 0o700); err != nil {
		t.Fatal(err)
	}
	before := sums(t, m.claim)
	m.start()

	page := m.await(etcdpage.StateNoData)
	if page.Pod != "pod-1" || page.Understands != 1 || page.Waits == "" || page.Cluster != nil {
		t.Errorf("the page says %+v, want the pod, what it understands and what it waits for", page)
	}
	m.says(livePath, http.StatusOK)
	for _, path := range []string{readyPath, metricsPath, "/health", "/"} {
		m.says(path, http.StatusServiceUnavailable)
	}
	time.Sleep(5 * m.times.look)
	if page = m.page(); page.State != etcdpage.StateNoData || len(m.launches()) > 0 {
		t.Errorf("the page says %+v after %v, want NoData and no etcd", page, m.launches())
	}
	m.unchanged(before)
}

func TestTheWordEmptyIsTriedAndStartsItsClusterWithGo(t *testing.T) {
	t.Parallel()
	for _, host := range []string{"127.0.0.1", "::1"} {
		t.Run(host, func(t *testing.T) {
			t.Parallel()
			m := memberOn(t, host, runs, testetcd.EngineBinary(t))
			if err := os.Mkdir(filepath.Join(m.claim, "lost+found"), 0); err != nil {
				t.Fatal(err)
			}
			before := sumsBut(t, m.claim, "lost+found")
			m.say(empty(wordA, false))
			m.start()

			page := m.await(etcdpage.StateTried)
			if page.Word != wordA || page.Tried == nil || page.Cluster != nil || page.Waits != "go" {
				t.Fatalf("the page says %+v, want the word and the cluster that it makes", page)
			}
			cluster := page.Tried.Cluster
			m.says(livePath, http.StatusOK)
			m.says(readyPath, http.StatusServiceUnavailable)

			if err := os.Remove(m.cfg.Word); err != nil {
				t.Fatal(err)
			}
			if page := m.await(etcdpage.StateNoData); page.Word != wordA || page.Tried != nil || page.Waits != "a word" {
				t.Errorf("the page says %+v, want the word that it saw last and that it waits for one", page)
			}
			if after := sumsBut(t, m.claim, "lost+found"); len(before)+len(after)+len(sums(t, m.cfg.Own))+len(m.launches()) > 0 {
				t.Errorf("a word that was taken off left %v on the claim, %v in the pod and the starts %v", after, sums(t, m.cfg.Own), m.launches())
			}

			m.say(empty(wordA, true))
			m.awaitReady()
			page = m.await(etcdpage.StateRuns)
			if page.Cluster == nil || *page.Cluster != cluster || page.Word != wordA || page.Tried != nil || page.Failed != "" || page.Waits != "" {
				t.Errorf("the page says %+v, want the cluster %s that it tried", page, cluster)
			}
			status, err := m.dial().Status(soon(t), m.client)
			if err != nil {
				t.Fatal(err)
			}
			if got := etcdpage.ID(status.Header.GetClusterId()); got != cluster {
				t.Errorf("etcd says that its cluster is %s, and the page said %s", got, cluster)
			}
			m.noted(m.claim, wordA)
			m.noted(m.cfg.Own, wordA)
		})
	}
}

func TestGoIsSeenSoonAfterTheWordIsTried(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.times.look, m.times.table = time.Hour, time.Hour
	m.say(empty(wordA, false))
	m.start()
	m.await(etcdpage.StateTried)
	m.say(empty(wordA, true))
	m.awaitReady()
}

func TestAStartThatWaitsLooksByTheTablesOwnTime(t *testing.T) {
	t.Parallel()
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.times.look = time.Hour
	m.start()
	m.await(etcdpage.StateNoData)
	m.say(empty(wordA, false))
	m.await(etcdpage.StateTried)
}

func sumsBut(t *testing.T, dir, name string) map[string]string {
	t.Helper()
	if err := os.Chmod(filepath.Join(dir, name), 0o700); err != nil {
		t.Fatal(err)
	}
	files := sums(t, dir)
	if err := os.Chmod(filepath.Join(dir, name), 0); err != nil {
		t.Fatal(err)
	}
	delete(files, filepath.Join(dir, name))
	return files
}

func TestNoWordIsObeyedTwice(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		loses func(*member)
	}{
		{"the volume is emptied under the pod", func(m *member) { m.remove(filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, noteFile)) }},
		{"another pod finds the volume without etcd's directory", func(m *member) { m.remove(filepath.Join(m.claim, "etcd"), filepath.Join(m.cfg.Own, noteFile)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.born()
			m.stop()
			c.loses(m)

			m.start()
			page := m.await(etcdpage.StateNoData)
			time.Sleep(5 * m.times.look)
			if launches := m.launches(); len(launches) != 1 || page.Word != wordA {
				t.Errorf("etcd started as %q and the page says %+v, want the first start alone", launches, page)
			}

			m.say(empty(wordB, true))
			m.awaitReady()
			if page := m.page(); page.Cluster == nil || *page.Cluster != m.cluster(wordB) {
				t.Errorf("the page says %+v, want the cluster %s of another word", page, m.cluster(wordB))
			}
			m.noted(m.claim, wordA, wordB)
			m.noted(m.cfg.Own, wordA, wordB)
		})
	}
}

func TestAMemberWithItsDataStarts(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		before func(*member)
		words  []string
	}{
		{"in another pod, with the word still there", func(m *member) { m.remove(filepath.Join(m.cfg.Own, noteFile)) }, []string{wordA}},
		{"without a word", func(m *member) { m.remove(m.cfg.Word) }, []string{wordA}},
		{"that ended before its first note", func(m *member) {
			for _, dir := range []string{m.claim, m.cfg.Own} {
				m.remove(filepath.Join(dir, noteFile))
				if err := os.WriteFile(filepath.Join(dir, noteFile+".new"), []byte(`{"controlPlane":"another","words":["`+strings.Repeat("x", 1000)), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}, []string{wordA}},
		{"that ended before its first note, in another pod", func(m *member) {
			m.remove(filepath.Join(m.claim, noteFile), filepath.Join(m.cfg.Own, noteFile), m.cfg.Word)
		}, []string{}},
		{"of a word in its notes, beside another that was obeyed", func(m *member) {
			m.notes(m.claim, wordB, wordA)
			m.say(empty(wordB, true))
		}, []string{wordB, wordA}},
		{"beside a word of another kind that was obeyed", func(m *member) {
			m.notes(m.claim, wordB)
			m.remove(filepath.Join(m.cfg.Own, noteFile))
			m.say(`{"id":"` + wordB + `","from":"cluster","source":"0dff9075b40debe6"}`)
		}, []string{wordB}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.born()
			m.put()
			m.stop()
			c.before(m)

			m.start()
			m.awaitReady()
			if page := m.page(); page.State != etcdpage.StateRuns || page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
				t.Errorf("the page says %+v, want etcd on the data of %s", page, m.cluster(wordA))
			}
			if got, err := m.dial().Get(soon(t), "/held"); err != nil || len(got.Kvs) != 1 {
				t.Errorf("etcd has %v, %v, want the key that was written before", got, err)
			}
			m.noted(m.claim, c.words...)
			m.noted(m.cfg.Own, c.words...)
			flags := m.launches()[1]
			if !strings.Contains(flags, " --initial-cluster-state=existing\n") || strings.Contains(flags, "--initial-cluster=") || strings.Contains(flags, "--initial-cluster-token") {
				t.Errorf("etcd started with %q, want it to begin no cluster", flags)
			}
		})
	}
}

func TestAWordThatDoesNotHoldFailsAndChangesNothing(t *testing.T) {
	t.Parallel()
	full, bare := newMember(t), newMember(t)
	full.born()
	full.stop()
	before := sums(t, full.claim)
	words := []struct {
		name, word, id, failed string
		data                   bool
	}{
		{"empty on a volume with data", empty(wordB, true), wordB, "holds the data of the cluster " + full.cluster(wordA).String() + ", and the word gives up none", true},
		{"empty for the data of another cluster", written(etcdpage.Word{ID: wordB, From: etcdpage.FromEmpty, GiveUp: new(full.cluster(wordB)), Go: true}), wordB, full.cluster(wordA).String() + ", and the word gives up " + full.cluster(wordB).String(), true},
		{"snapshot on a volume with data", written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "key", Go: true}), wordB, "holds the data of the cluster " + full.cluster(wordA).String() + ", and the word gives up none", true},
		{"snapshot for the data of another cluster", written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "key", GiveUp: new(full.cluster(wordB)), Go: true}), wordB, full.cluster(wordA).String() + ", and the word gives up " + full.cluster(wordB).String(), true},
		{"member", `{"id":"` + wordB + `","from":"member","go":true}`, wordB, `"member"`, false},
		{"a field that the helper does not know", `{"id":"` + wordB + `","from":"empty","go":true,"bump":1}`, wordB, `"bump"`, false},
		{"a field that stands twice", `{"id":"` + wordB + `","from":"empty","go":true,"go":true}`, wordB, `"go"`, false},
		{"an id that is none", `{"id":"B","from":"empty","go":true}`, "", `"B"`, false},
	}
	full.say(words[0].word)
	full.start()
	bare.start()
	for _, c := range words {
		for _, m := range []*member{full, bare} {
			if m == bare && c.data {
				continue
			}
			t.Run(c.name+", "+filepath.Base(filepath.Dir(m.claim)), func(t *testing.T) {
				m.t = t
				m.say(c.word)
				var page etcdpage.Page
				eventually(t, "the page names the fault", func() bool {
					page = m.page()
					return page.State == etcdpage.StateFailed && strings.Contains(page.Failed, c.failed)
				})
				if page.Word != c.id || page.Understands != 1 {
					t.Errorf("the page says %+v, want the word and the form that it understands", page)
				}
				m.says(livePath, http.StatusOK)
				m.says(readyPath, http.StatusServiceUnavailable)
			})
			m.t = t
		}
	}
	full.unchanged(before)
	bare.unchanged(nil)
	if len(full.launches()) != 1 || len(bare.launches()) > 0 {
		t.Errorf("etcd started as %v and %v, want no start by a word that does not hold", full.launches(), bare.launches())
	}
}

func TestAWordThatWasObeyedFailsBesideTheDataOfAWordThatIsInNoNote(t *testing.T) {
	t.Parallel()
	for name, word := range map[string]etcdpage.Word{
		"empty":                          {ID: wordB, From: etcdpage.FromEmpty, Go: true},
		"a save, over that very cluster": {ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(etcdpage.ID(0)), Go: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			if word.GiveUp != nil {
				*word.GiveUp = m.cluster(wordA)
			}
			m.born()
			m.stop()
			m.remove(filepath.Join(m.claim, noteFile))
			m.notes(m.cfg.Own, wordB)
			claim, own := sums(t, m.claim), sums(t, m.cfg.Own)
			m.say(written(word))
			m.start()

			page := m.await(etcdpage.StateFailed)
			if page.Word != wordB || page.Cluster == nil || *page.Cluster != m.cluster(wordA) || !strings.Contains(page.Failed, m.cluster(wordA).String()+", whose own word is in no note") {
				t.Errorf("the page says %+v, want the cluster %s of the data, also in words", page, m.cluster(wordA))
			}
			m.says(livePath, http.StatusOK)
			m.says(readyPath, http.StatusServiceUnavailable)
			time.Sleep(5 * m.times.look)
			if page := m.page(); page.State != etcdpage.StateFailed || len(m.launches()) != 1 {
				t.Errorf("the page says %+v after %v, want no etcd under the word", page, m.launches())
			}
			m.unchanged(claim)
			if after := sums(t, m.cfg.Own); !maps.Equal(own, after) {
				t.Errorf("the pod's own directory held\n%v\nand holds\n%v", own, after)
			}

			m.say(empty(wordA, false))
			m.awaitReady()
			m.noted(m.claim, wordB, wordA)
			m.noted(m.cfg.Own, wordB, wordA)
		})
	}
}

func TestAVolumeOfAnotherIsForeign(t *testing.T) {
	t.Parallel()
	a, b := newMember(t), newMember(t)
	b.cfg.ControlPlane = "6c1b8d2f-7b67-4d1f-8e10-302071e1b805"
	members := []*member{a, b}
	for _, m := range members {
		m.born()
		m.stop()
	}
	swap := a.claim + ".aside"
	for _, move := range [][2]string{{a.claim, swap}, {b.claim, a.claim}, {swap, b.claim}} {
		if err := os.Rename(move[0], move[1]); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range members {
		before := sums(t, m.claim)
		m.start()
		if page := m.await(etcdpage.StateForeign); page.Failed == "" || page.Waits == "" {
			t.Errorf("the page says %+v, want whose the volume is", page)
		}
		m.says(livePath, http.StatusOK)
		m.says(readyPath, http.StatusServiceUnavailable)
		time.Sleep(5 * m.times.look)
		if len(m.launches()) != 1 {
			t.Errorf("etcd started as %v, want none on another's data", m.launches())
		}
		m.unchanged(before)
		m.stop()
	}

	a.cfg.ControlPlane = b.cfg.ControlPlane
	a.cfg.Etcd[1] = "--name=cp-etcd-1"
	a.start()
	a.await(etcdpage.StateForeign)
}

func TestAVolumeThatCannotBeUsedStartsNoEtcd(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads and writes everywhere")
	}
	chmod := func(mode os.FileMode, name string) func(*member) {
		return func(m *member) {
			if err := os.Chmod(filepath.Join(m.claim, name), mode); err != nil {
				m.t.Fatal(err)
			}
		}
	}
	write := func(name, content string) func(*member) {
		return func(m *member) {
			if err := os.WriteFile(filepath.Join(m.claim, name), []byte(content), 0o600); err != nil {
				m.t.Fatal(err)
			}
		}
	}
	const firstLogFile = "etcd/member/wal/0000000000000000-0000000000000000.wal"
	for _, c := range []struct {
		name        string
		has         func(*member)
		spoil, mend func(*member)
		state       etcdpage.State
		mended      etcdpage.State
	}{
		{"it is new and cannot be written", func(m *member) {
			for _, dir := range []string{"lost+found", etcdpage.FetchDir} {
				if err := os.Mkdir(filepath.Join(m.claim, dir), 0o700); err != nil {
					m.t.Fatal(err)
				}
			}
		}, chmod(0o500, ""), chmod(0o700, ""), etcdpage.StateUnwritable, etcdpage.StateTried},
		{"it cannot be written and holds half a save", func(m *member) { m.write("fetch/"+wordB+".db.part", "half") }, chmod(0o500, ""), chmod(0o700, ""), etcdpage.StateUnreadable, etcdpage.StateTried},
		{"it cannot be written and holds a file in the place of the saves", write(etcdpage.FetchDir, ""), chmod(0o500, ""), chmod(0o700, ""), etcdpage.StateUnreadable, etcdpage.StateTried},
		{"it cannot be written and holds something else", write("other", ""), chmod(0o500, ""), chmod(0o700, ""), etcdpage.StateUnreadable, etcdpage.StateTried},
		{"it cannot be read", nil, chmod(0o300, ""), chmod(0o700, ""), etcdpage.StateUnreadable, etcdpage.StateTried},
		{"its note cannot be read", write(noteFile, `{"controlPlane":"`+controlPlane+`","member":"cp-etcd-0","words":[]}`), chmod(0, noteFile), chmod(0o600, noteFile), etcdpage.StateUnreadable, etcdpage.StateTried},
		{"its note is broken", nil, write(noteFile, `{"contr`), func(m *member) { m.remove(filepath.Join(m.claim, noteFile)) }, etcdpage.StateUnreadable, etcdpage.StateTried},
		{"its log cannot be read", func(m *member) { makeLog(m.t, filepath.Join(m.claim, "etcd", "member", "wal")).entry(1, 10) }, chmod(0, "etcd/member/wal"), chmod(0o700, "etcd/member/wal"), etcdpage.StateUnreadable, etcdpage.StateFailed},
		{"its log's file cannot be opened", func(m *member) { makeLog(m.t, filepath.Join(m.claim, "etcd", "member", "wal")).entry(1, 10) }, chmod(0, firstLogFile), chmod(0o600, firstLogFile), etcdpage.StateUnreadable, etcdpage.StateFailed},
		{"what is no data cannot be deleted", func(m *member) { makeLog(m.t, filepath.Join(m.claim, "etcd", "member", "wal")) }, chmod(0o500, "etcd/member/wal"), chmod(0o700, "etcd/member/wal"), etcdpage.StateFailed, etcdpage.StateTried},
		{"the pod's own note is broken", nil, func(m *member) {
			if err := os.WriteFile(filepath.Join(m.cfg.Own, noteFile), []byte(`{"contr`), 0o600); err != nil {
				m.t.Fatal(err)
			}
		}, func(m *member) { m.remove(filepath.Join(m.cfg.Own, noteFile)) }, etcdpage.StateUnreadable, etcdpage.StateTried},
		{"etcd's directory cannot be read", func(m *member) { makeLog(m.t, filepath.Join(m.claim, "etcd", "member", "wal")) }, chmod(0, "etcd"), chmod(0o700, "etcd"), etcdpage.StateUnreadable, etcdpage.StateTried},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			if c.has != nil {
				c.has(m)
			}
			c.spoil(m)
			t.Cleanup(func() { c.mend(m) })
			m.say(empty(wordA, true))
			m.start()
			page := m.await(c.state)
			if page.Failed == "" || page.Waits == "" || page.Word != wordA {
				t.Errorf("the page says %+v, want why, what it waits for and the word", page)
			}
			if tried := m.deletions() > 0; tried != (c.state == etcdpage.StateFailed) {
				t.Errorf("the log names %d deletions, want one before each try and none else", m.deletions())
			}
			m.says(livePath, http.StatusOK)
			m.says(readyPath, http.StatusServiceUnavailable)

			m.say(empty(wordA, false))
			time.Sleep(5 * m.times.look)
			c.mend(m)
			m.await(c.mended)
			if len(m.launches()) > 0 {
				t.Errorf("etcd started as %v, want no start", m.launches())
			}
		})
	}
}

func TestAWordThatCannotBeReadIsNeitherObeyedNorAbsent(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.hides()
	m.start()
	eventually(t, "the page says what it waits for", func() bool { return strings.Contains(m.page().Waits, m.cfg.Word) })
	time.Sleep(5 * m.times.look)
	if page := m.page(); page.State != "" {
		t.Errorf("the page says %+v, want no decision yet", page)
	}

	m.say(empty(wordA, false))
	m.await(etcdpage.StateTried)
	m.hides()
	eventually(t, "the page says what it waits for", func() bool { return strings.Contains(m.page().Waits, m.cfg.Word) })
	time.Sleep(5 * m.times.look)
	if page := m.page(); page.State != etcdpage.StateTried || page.Word != wordA || len(m.launches()) > 0 {
		t.Errorf("the page says %+v after %v, want what it said before", page, m.launches())
	}
}

func TestAWordStartsItsClusterOverWhatABrokenStartLeft(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		head bool
		word string
	}{
		{"a database, the same word", false, wordA},
		{"a database, another word", false, wordB},
		{"a database and the head of its log, the same word", true, wordA},
		{"a database and the head of its log, another word", true, wordB},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.brokeOff(c.head)
			m.remove(filepath.Join(m.claim, noteFile), filepath.Join(m.cfg.Own, noteFile), m.cfg.Word)
			before := sums(t, m.claim)
			m.start()
			if page := m.await(etcdpage.StateNoData); page.Waits != "a word" {
				t.Errorf("the page says %+v, want that it waits for a word", page)
			}
			m.say(empty(c.word, false))
			page := m.await(etcdpage.StateTried)
			if page.Tried == nil || page.Tried.Cluster != m.cluster(c.word) {
				t.Fatalf("the page says %+v, want the cluster %s", page, m.cluster(c.word))
			}
			time.Sleep(5 * m.times.look)
			m.unchanged(before)
			if len(m.launches()) != 1 || m.deletions() != 0 {
				t.Errorf("etcd started as %v and the log names %d deletions, want the first start alone", m.launches(), m.deletions())
			}

			m.say(empty(c.word, true))
			m.awaitReady()
			if m.deletions() != 1 {
				t.Errorf("the log names %d deletions of %s, want one", m.deletions(), filepath.Join(m.claim, "etcd"))
			}
			status, err := m.dial().Status(soon(t), m.client)
			if err != nil {
				t.Fatal(err)
			}
			if got := etcdpage.ID(status.Header.GetClusterId()); got != page.Tried.Cluster {
				t.Errorf("etcd says that its cluster is %s, and the page said %s", got, page.Tried.Cluster)
			}
			if got, err := m.dial().Get(soon(t), "/held"); err != nil || len(got.Kvs) > 0 {
				t.Errorf("the new cluster has %v, %v, want nothing of the database that lay there", got, err)
			}
			m.noted(m.claim, c.word)
		})
	}
}

func (m *member) deletions() int {
	m.t.Helper()
	out, err := os.ReadFile(m.output)
	if err != nil {
		m.t.Fatal(err)
	}
	return strings.Count(string(out), `"msg":"what is no data is deleted","path":"`+filepath.Join(m.claim, "etcd")+`"`)
}

func TestAWordServesWhereverItsStartWasKilled(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.say(empty(wordA, true))
	for i := range 8 {
		m.remove(filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, noteFile), filepath.Join(m.cfg.Own, noteFile), m.starts)
		m.start()
		eventually(t, "etcd has started", func() bool { return m.pid() > 0 })
		time.Sleep(time.Duration(i) * 40 * time.Millisecond)
		m.signal(syscall.SIGKILL)
		page, code := m.ended()
		if code != 137 {
			t.Fatalf("the helper ended with %d and %+v, want etcd's SIGKILL", code, page)
		}

		m.start()
		m.awaitReady()
		if page := m.page(); page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
			t.Errorf("after a kill %d ms into the start the page says %+v, want the cluster %s", i*40, page, m.cluster(wordA))
		}
		m.stop()
	}
}

func TestAWordServesWhereverItsStartOverDataThatItGivesUpWasKilled(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.born()
	m.put()
	m.stop()
	kept := m.claim + ".kept"
	copied(t, m.claim, kept)
	m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromEmpty, GiveUp: new(m.cluster(wordA)), Go: true}))
	for i := range 12 {
		m.remove(m.claim, filepath.Join(m.cfg.Own, noteFile), m.starts)
		copied(t, kept, m.claim)
		m.start()
		eventually(t, "etcd has started", func() bool { return m.pid() > 0 })
		time.Sleep(time.Duration(i) * 5 * time.Millisecond)
		m.signal(syscall.SIGKILL)
		m.ended()

		m.start()
		var page etcdpage.Page
		eventually(t, "the member runs or says why not", func() bool {
			page = m.page()
			return page.State == etcdpage.StateRuns && page.Cluster != nil || page.State == etcdpage.StateFailed
		})
		if page.State != etcdpage.StateRuns || *page.Cluster != m.cluster(wordB) {
			t.Errorf("after a kill %d ms into the start the page says %+v, want the cluster %s", 5*i, page, m.cluster(wordB))
		}
		m.stop()
	}
}

func TestAStartThatBrokeOffWhereAClusterHadLivedIsNoClusterThatHas(t *testing.T) {
	t.Parallel()
	over := func(id string, from etcdpage.From) func(*member) etcdpage.Word {
		return func(m *member) etcdpage.Word {
			w := etcdpage.Word{ID: id, From: from, GiveUp: new(m.cluster(wordA)), Go: true}
			if from == etcdpage.FromSnapshot {
				w.Source = "a/key"
			}
			return w
		}
	}
	gaveUp := func(m *member) { m.holds("etcd", wordA) }
	wasSetAside := func(m *member) { m.holds("etcd.aside", wordA) }
	database := func(m *member) { m.write("etcd/member/snap/db", "begun") }
	head := func(m *member) { database(m); m.log(func(*logged) {}) }
	for _, c := range []struct {
		name     string
		had      func(*member)
		left     func(*member)
		then     func(*member) etcdpage.Word
		restored bool
	}{
		{"a database, and the same word", gaveUp, database, over(wordC, etcdpage.FromEmpty), false},
		{"the head of a log, and the same word", gaveUp, head, over(wordC, etcdpage.FromEmpty), false},
		{"a database, and another word", gaveUp, database, over(wordB, etcdpage.FromEmpty), false},
		{"a database, and a word for a save", gaveUp, database, over(wordB, etcdpage.FromSnapshot), true},
		{"a database where data had been set aside before, and the same word", wasSetAside, database, over(wordC, etcdpage.FromEmpty), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := memberOn(t, "127.0.0.1", sleeps, "")
			c.had(m)
			m.notes(m.claim, wordA)
			m.say(written(over(wordC, etcdpage.FromEmpty)(m)))
			if h := m.helper(); h.look(soon(t)) == nil {
				t.Fatalf("the word starts no etcd, and the page says %+v", h.current())
			}
			c.left(m)
			aside := sums(t, filepath.Join(m.claim, "etcd.aside"))

			m.say("")
			before, h := sums(t, m.claim), m.helper()
			if l := h.look(soon(t)); l != nil || h.current().State != etcdpage.StateNoData {
				t.Errorf("without a word etcd is to start with %+v, and the page says %+v, want NoData", l, h.current())
			}
			m.unchanged(before)

			then := c.then(m)
			if c.restored {
				m.holds("etcd.trial-"+wordB+"/restored", wordB)
				m.foundB(false)
			}
			m.say(written(then))
			h = m.helper()
			l := h.look(soon(t))
			if l == nil || l.trial != nil {
				t.Fatalf("what is to run is %+v, and the page says %+v, want etcd as the word has it", l, h.current())
			}
			m.isGone(filepath.Join(m.claim, "etcd", "member", "snap", "db"))
			if !c.restored {
				m.holds("etcd", then.ID)
			}
			if _, err := h.follow(l); err != nil {
				t.Fatal(err)
			}
			m.noted(m.claim, wordA, then.ID)
			if after := sums(t, filepath.Join(m.claim, "etcd.aside")); !maps.Equal(aside, after) {
				t.Errorf("set aside lay\n%v\nand lies\n%v", aside, after)
			}
		})
	}
}

func TestWhatIsNoDataIsKeptWhereAClusterHasLived(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		head bool
	}{{"a database", false}, {"a database and the head of its log", true}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.brokeOff(c.head)
			m.remove(filepath.Join(m.cfg.Own, noteFile), m.cfg.Word)
			before := sums(t, m.claim)
			m.start()
			m.await(etcdpage.StateNoData)
			for _, goes := range []bool{false, true} {
				m.say(empty(wordB, goes))
				m.await(etcdpage.StateFailed)
				time.Sleep(5 * m.times.look)
				if page := m.page(); page.State != etcdpage.StateFailed || page.Failed == "" || page.Word != wordB {
					t.Errorf("the page says %+v, want why the word does not hold", page)
				}
			}
			m.unchanged(before)
			if len(m.launches()) != 1 {
				t.Errorf("etcd started as %v, want the first start alone", m.launches())
			}
		})
	}
}

func TestAWordThatDoesNotHoldEndsNoEtcdAndStartsNone(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.born()
	m.put()
	for _, word := range []etcdpage.Word{
		{ID: "save", From: etcdpage.FromSnapshot, Source: "a/key", Go: true},
		{ID: "save-over-another", From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(m.cluster(wordB)), Go: true},
		{ID: "empty-over-another", From: etcdpage.FromEmpty, GiveUp: new(m.cluster(wordB)), Go: true},
		{ID: wordB, From: etcdpage.FromEmpty, Go: true},
	} {
		m.say(written(word))
		eventually(t, "the page names what failed", func() bool { page := m.page(); return page.Word == word.ID && page.Failed != "" })
		time.Sleep(5 * m.times.look)
		if page := m.page(); page.State != etcdpage.StateRuns || page.Word != word.ID || page.Failed == "" || len(m.launches()) != 1 {
			t.Errorf("the page says %+v after %v, want the etcd that runs to go on, and the word as failed", page, m.launches())
		}
		m.says(readyPath, http.StatusOK)
	}
	m.stop()

	before := sums(t, m.claim)
	m.start()
	m.await(etcdpage.StateFailed)
	time.Sleep(5 * m.times.look)
	if page := m.page(); page.State != etcdpage.StateFailed || page.Word != wordB || len(m.launches()) != 1 {
		t.Errorf("the page says %+v after %v, want no etcd under the word", page, m.launches())
	}
	m.unchanged(before)

	m.say("")
	m.awaitReady()
	if page := m.page(); page.State != etcdpage.StateRuns || page.Failed != "" || page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
		t.Errorf("the page says %+v, want etcd on the data of %s", page, m.cluster(wordA))
	}
	if got, err := m.dial().Get(soon(t), "/held"); err != nil || len(got.Kvs) != 1 {
		t.Errorf("etcd has %v, %v, want the key that was written before", got, err)
	}
}

func TestAMemberIsNotReadyAndNamesNoClusterBeforeBothNotesAreWritten(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		dir  func(*member) string
	}{
		{"the claim's", func(m *member) string { return m.claim }},
		{"the pod's own", func(m *member) string { return m.cfg.Own }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			inTheWay := filepath.Join(c.dir(m), noteFile+".new")
			if err := os.Mkdir(inTheWay, 0o700); err != nil {
				t.Fatal(err)
			}
			m.say(empty(wordA, true))
			m.start()
			eventually(t, "etcd is ready by its own word", func() bool {
				got, err := get(m.etcd + readyPath)
				return err == nil && got.code == http.StatusOK
			})
			eventually(t, "the page says why", func() bool { return strings.Contains(m.page().Failed, inTheWay) })
			if page := m.page(); page.State != etcdpage.StateRuns || page.Cluster != nil {
				t.Errorf("the page says %+v, want no cluster named", page)
			}
			m.says(readyPath, http.StatusServiceUnavailable)
			m.says(livePath, http.StatusOK)

			m.remove(inTheWay)
			m.awaitReady()
			m.noted(m.claim, wordA)
			m.noted(m.cfg.Own, wordA)
			if page := m.page(); page.Failed != "" || page.Waits != "" || page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
				t.Errorf("the page says %+v, want nothing wrong and the cluster %s", page, m.cluster(wordA))
			}
		})
	}
}

func TestNoWordIsNotedBeforeItsDataIsOnTheDisk(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads everywhere")
	}
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.holds("etcd", wordA)
	files, err := filesIn(filepath.Join(m.claim, "etcd", "member", "wal"))
	if err != nil || len(files) != 1 {
		t.Fatalf("the log has the files %v, %v, want one", files, err)
	}
	if err := os.Chmod(files[0], 0); err != nil {
		t.Fatal(err)
	}
	m.say(empty(wordA, true))
	h := m.helper()
	l := &launch{words: []string{wordA}, data: &identity{member: etcdpage.ID(mine), cluster: m.cluster(wordA)}}
	if leaves, err := h.follow(l); leaves || err != nil {
		t.Fatalf("etcd is ended: %t, %v, want it to run on", leaves, err)
	}
	if page := h.current(); page.State != etcdpage.StateRuns || page.Cluster != nil || !strings.Contains(page.Failed, files[0]) || page.Waits != "etcd's log to be on the disk" {
		t.Errorf("the page says %+v, want what could not be flushed and no cluster named", page)
	}
	m.isGone(filepath.Join(m.claim, noteFile), filepath.Join(m.cfg.Own, noteFile))

	if err := os.Chmod(files[0], 0o600); err != nil {
		t.Fatal(err)
	}
	if leaves, err := h.follow(l); leaves || err != nil {
		t.Fatalf("etcd is ended: %t, %v, want it to run on", leaves, err)
	}
	m.noted(m.claim, wordA)
	m.noted(m.cfg.Own, wordA)
}

func TestTheWordThatMadeTheDataIsNotedThoughItsFileHasAnotherByThen(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, word, id string
		listed         bool
	}{
		{"empty, in silence", empty(wordA, true), wordA, false},
		{"empty, by the list", empty(wordA, true), wordA, true},
		{"cluster, in silence", join("0000000000000007"), "join-0000000000000007", false},
		{"cluster, by the list", join("0000000000000007"), "join-0000000000000007", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			cluster := m.cluster(wordA)
			oneEntry(makeLogOf(t, filepath.Join(m.claim, "etcd", "member", "wal"), identity{member: etcdpage.ID(mine), cluster: cluster}))
			if c.listed {
				all.answer(t, 1, lists(cluster, all.listed(0, mine, m.name, false)))
			}
			m.say(c.word)
			h := m.helper()
			l := h.look(soon(t))
			if l == nil {
				t.Fatalf("no etcd starts beside the word of its data: the page says %+v", h.current())
			}
			m.say(empty(wordB, false))
			if leaves, err := h.follow(l); leaves || err != nil {
				t.Fatalf("etcd is ended: %t, %v, want it to run on", leaves, err)
			}
			m.noted(m.claim, c.id)
			m.noted(m.cfg.Own, c.id)
			if page := h.current(); page.Word != wordB || page.Cluster == nil || *page.Cluster != cluster || page.Failed == "" {
				t.Errorf("the page says %+v, want the cluster %s and that %s does not hold", page, cluster, wordB)
			}
		})
	}
}

func TestAWordThatComesLateToItsOwnClusterIsNoted(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.born()
	m.stop()
	m.remove(filepath.Join(m.claim, noteFile), filepath.Join(m.cfg.Own, noteFile), m.cfg.Word)
	m.start()
	m.awaitReady()
	m.say(empty(wordA, true))
	eventually(t, "the claim's note names the word", func() bool {
		n, err := readNote(m.claim)
		return err == nil && n != nil && slices.Equal(n.Words, []string{wordA})
	})
	m.awaitReady()
	m.noted(m.cfg.Own, wordA)
	if page := m.page(); page.Failed != "" {
		t.Errorf("the page says %+v, want the word to hold", page)
	}
}
