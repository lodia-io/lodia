// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/bbolt"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

const wordC = "2dac7b20-8f20-4e75-9b80-3b4f5e6d7c8b"

func (m *member) holds(dir, id string) {
	m.t.Helper()
	l := makeLogOf(m.t, filepath.Join(m.claim, dir, "member", "wal"), identity{member: etcdpage.ID(mine), cluster: m.cluster(id)})
	oneEntry(l)
	if err := l.Close(); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) foundB(goes bool) {
	m.t.Helper()
	dir := m.trialOf(wordB)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		m.t.Fatal(err)
	}
	if err := write(dir, factsFile, facts{ID: wordB, Tried: m.sawBefore(), Go: goes}); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) sawBefore() etcdpage.Trial {
	return etcdpage.Trial{Cluster: m.cluster(wordB), Revision: 7, Bump: aBillion, Keys: 3, Took: 2}
}

func TestWhatATrialLeftIsSettledAtTheNextLook(t *testing.T) {
	t.Parallel()
	const etcd, aside, trialB, trialC = "etcd", "etcd.aside", "etcd.trial-" + wordB, "etcd.trial-" + wordC
	word := func(id, givesUp string, goes bool) func(*member) string {
		return func(m *member) string {
			w := etcdpage.Word{ID: id, From: etcdpage.FromSnapshot, Source: "a/key", Go: goes}
			if givesUp != "" {
				w.GiveUp = new(m.cluster(givesUp))
			}
			return written(w)
		}
	}
	none := func(*member) string { return "" }
	tried := func(goes bool) func(*member) {
		return func(m *member) {
			m.holds(trialB+"/restored", wordB)
			m.foundB(goes)
		}
	}
	data := func(m *member) { m.holds(etcd, wordA) }
	older := func(m *member) { m.write(aside+"/member/snap/db", "older") }
	wasSetAside := func(m *member) { m.holds(aside, wordA) }
	placed := func(m *member) { m.holds(etcd, wordB); m.foundB(true) }
	text := func(facts string) func(*member) {
		return func(m *member) {
			m.holds(trialB+"/restored", wordB)
			m.write(trialB+"/trial.json", facts)
		}
	}
	remains := func(m *member) { m.write("etcd/member/snap/db", "begun") }
	for _, c := range []struct {
		name   string
		has    []func(*member)
		word   func(*member) string
		runs   string
		trial  string
		state  etcdpage.State
		failed string
		gone   []string
		moved  [][2]string
		noted  []string
		done   bool
	}{
		{name: "go in the facts, data, and the word", done: true, has: []func(*member){data, older, tried(true)}, word: word(wordB, wordA, true), runs: wordB, gone: []string{aside, trialB}, moved: [][2]string{{etcd, aside}, {trialB + "/restored", etcd}}, noted: []string{wordB}},
		{name: "go in the facts, data, and the word without go", done: true, has: []func(*member){data, older, tried(true)}, word: word(wordB, wordA, false), state: etcdpage.StateTried},
		{name: "go in the facts, data, and no word", has: []func(*member){data, older, tried(true)}, word: none, runs: wordA, gone: []string{trialB}},
		{name: "go in the facts, no data, and the word", has: []func(*member){tried(true)}, word: word(wordB, "", true), runs: wordB, gone: []string{trialB}, moved: [][2]string{{trialB + "/restored", etcd}}, noted: []string{wordB}},
		{name: "go in the facts, what is no data, and the word", done: true, has: []func(*member){remains, tried(true)}, word: word(wordB, "", true), runs: wordB, gone: []string{etcd, trialB}, moved: [][2]string{{trialB + "/restored", etcd}}, noted: []string{wordB}},

		{name: "between the renames, and the word", has: []func(*member){wasSetAside, tried(true)}, word: word(wordB, wordA, true), runs: wordB, gone: []string{trialB}, moved: [][2]string{{trialB + "/restored", etcd}}, noted: []string{wordB}},
		{name: "between the renames, and no word", has: []func(*member){wasSetAside, tried(true)}, word: none, runs: wordB, gone: []string{trialB}, moved: [][2]string{{trialB + "/restored", etcd}}, noted: []string{wordB}},
		{name: "between the renames, and another word", has: []func(*member){wasSetAside, tried(true)}, word: word(wordC, wordA, true), state: etcdpage.StateFailed, failed: "gives up", gone: []string{trialB}, moved: [][2]string{{trialB + "/restored", etcd}}, noted: []string{wordB}},

		{name: "after the renames, and the word", has: []func(*member){wasSetAside, placed}, word: word(wordB, wordA, true), runs: wordB, gone: []string{trialB}, noted: []string{wordB}},
		{name: "after the renames, and no word", has: []func(*member){wasSetAside, placed}, word: none, runs: wordB, gone: []string{trialB}, noted: []string{wordB}},
		{name: "after the renames, and a word that gives it up", has: []func(*member){wasSetAside, placed}, word: word(wordC, wordB, false), trial: wordC, gone: []string{trialB}, noted: []string{wordB}},

		{name: "a finished trial, and its word", done: true, has: []func(*member){data, older, tried(false)}, word: word(wordB, wordA, false), state: etcdpage.StateTried},
		{name: "a finished trial, and go", done: true, has: []func(*member){data, older, tried(false)}, word: word(wordB, wordA, true), runs: wordB, gone: []string{aside, trialB}, moved: [][2]string{{etcd, aside}, {trialB + "/restored", etcd}}, noted: []string{wordB}},
		{name: "a finished trial, and no word", has: []func(*member){data, older, tried(false)}, word: none, runs: wordA, gone: []string{trialB}},
		{name: "a finished trial, no data, and no word", has: []func(*member){older, tried(false)}, word: none, state: etcdpage.StateNoData, gone: []string{trialB}},
		{name: "a finished trial, and another word", has: []func(*member){data, older, tried(false)}, word: word(wordC, wordA, true), trial: wordC, gone: []string{trialB}},
		{name: "a finished trial, and another word that does not hold", has: []func(*member){data, tried(false)}, word: word(wordC, wordC, true), state: etcdpage.StateFailed, failed: "gives up", gone: []string{trialB}},
		{name: "a finished trial over data that its word does not give up", done: true, has: []func(*member){data, tried(false)}, word: word(wordB, "", true), state: etcdpage.StateFailed, failed: "gives up none"},

		{name: "a finished trial, and go over what is left of a cluster that has lived here", done: true, has: []func(*member){func(m *member) { m.notes(m.claim, wordA) }, remains, tried(false)}, word: word(wordB, "", true), state: etcdpage.StateFailed, failed: "has lived here"},

		{name: "a directory without facts", has: []func(*member){data, older, func(m *member) { m.holds(trialB+"/restored", wordB) }}, word: word(wordB, wordA, true), trial: wordB, gone: []string{trialB}},
		{name: "a directory without facts, and no word", has: []func(*member){data, older, func(m *member) { m.holds(trialB+"/restored", wordB) }}, word: none, runs: wordA, gone: []string{trialB}},
		{name: "facts without a directory", has: []func(*member){data, func(m *member) { m.foundB(false) }}, word: word(wordB, wordA, true), trial: wordB, gone: []string{trialB}},
		{name: "facts with go and without a directory, over other data", has: []func(*member){data, func(m *member) { m.foundB(true) }}, word: word(wordB, wordA, true), trial: wordB, gone: []string{trialB}},
		{name: "facts that were cut", has: []func(*member){data, text(`{"id":"` + wordB + `","tried":{"clus`)}, word: word(wordB, wordA, true), trial: wordB, gone: []string{trialB}},
		{name: "facts that are null", has: []func(*member){text(`null`)}, word: word(wordB, "", true), trial: wordB, gone: []string{trialB}},
		{name: "two that are not the word's", has: []func(*member){data, tried(false), func(m *member) { m.holds(trialC+"/restored", wordC) }}, word: none, runs: wordA, gone: []string{trialB, trialC}},
		{name: "a directory of a word that was obeyed", has: []func(*member){func(m *member) { m.holds(etcd, wordB); m.holds(trialB+"/restored", wordB); m.notes(m.claim, wordB) }}, word: word(wordB, wordA, true), runs: wordB, gone: []string{trialB}},

		{name: "facts that cannot be read", has: []func(*member){data, tried(false), func(m *member) { m.holds(trialC+"/restored", wordC); m.write(trialC+"/trial.json/x", "") }}, word: none, state: etcdpage.StateUnreadable, failed: "is a directory"},
		{name: "another tenant's volume", has: []func(*member){data, tried(false), func(m *member) { m.write(noteFile, `{"controlPlane":"another","member":"cp-etcd-0","words":[]}`) }}, word: none, state: etcdpage.StateForeign, failed: "another"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := memberOn(t, "127.0.0.1", sleeps, "")
			for _, has := range c.has {
				has(m)
			}
			m.write("fetch/"+wordA+".db.part", "half")
			m.write("fetch/"+wordB+".db", "a save")
			m.write("fetch/"+wordC+".db", "a save")
			m.say(c.word(m))
			at := func(name string) string { return filepath.Join(m.claim, name) }
			before := sums(t, m.claim)
			after := map[string]string{}
			for file, sum := range before {
				to := file
				for _, move := range c.moved {
					if rest, in := strings.CutPrefix(file, at(move[0])); in && (rest == "" || rest[0] == '/') {
						to = at(move[1]) + rest
					}
				}
				lost := slices.ContainsFunc(c.gone, func(dir string) bool { return file == at(dir) || strings.HasPrefix(file, at(dir)+"/") })
				if to != file || !lost {
					after[to] = sum
				}
			}
			if c.done {
				delete(after, at("fetch/"+wordB+".db"))
			}

			h := m.helper()
			l, page := h.look(soon(t)), h.current()
			if got := lacking(sums(t, m.claim), at(noteFile)); !maps.Equal(got, lacking(after, at(noteFile))) {
				t.Errorf("the claim held\n%v\nand holds\n%v\nwant\n%v", before, got, after)
			}
			if c.noted != nil {
				m.noted(m.claim, c.noted...)
				m.noted(m.cfg.Own, c.noted...)
			}
			switch {
			case c.runs != "":
				if l == nil || l.trial != nil || !slices.Equal(l.flags, []string{existing}) || l.data == nil || l.data.cluster != m.cluster(c.runs) {
					t.Errorf("etcd is to start with %+v, and the page says %+v, want it on the data of %s", l, page, m.cluster(c.runs))
				}
			case c.trial != "":
				if l == nil || l.trial == nil || l.trial.ID != c.trial || page.State != etcdpage.StateTrying {
					t.Errorf("what is to run is %+v, and the page says %+v, want the trial of %s", l, page, c.trial)
				}
			default:
				if l != nil || page.State != c.state || !strings.Contains(page.Failed, c.failed) || (c.failed == "") != (page.Failed == "") {
					t.Errorf("etcd is to start with %+v, and the page says %+v, want %s", l, page, c.state)
				}
				if c.state == etcdpage.StateTried && (page.Tried == nil || *page.Tried != m.sawBefore()) {
					t.Errorf("the page says %+v, want what the facts say", page.Tried)
				}
			}
		})
	}
}

func TestAWordThatCannotBeReadDeletesNoTrial(t *testing.T) {
	t.Parallel()
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.holds("etcd.trial-"+wordB+"/restored", wordB)
	m.foundB(false)
	if err := os.Mkdir(m.cfg.Word, 0o700); err != nil {
		t.Fatal(err)
	}
	before, h := sums(t, m.claim), m.helper()
	if l, page := h.look(soon(t)), h.current(); l != nil || !strings.Contains(page.Waits, m.cfg.Word) {
		t.Errorf("etcd is to start with %+v, and the page says %+v, want it to wait for the word's file", l, page)
	}
	m.unchanged(before)
}

func TestADeletionThatBreaksOffLeavesNoFinishedTrial(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root writes everywhere")
	}
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.holds("etcd", wordA)
	m.holds("etcd.trial-"+wordB+"/restored", wordB)
	m.write("etcd.trial-"+wordB+"/restored/member/snap/db", "restored")
	m.foundB(false)
	m.fetch(wordB, []byte("a save"))
	locked := filepath.Join(m.trialOf(wordB), "restored", "member", "wal")
	if err := os.Chmod(locked, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = errors.Join(os.Chmod(m.trialOf(wordB), 0o700), os.Chmod(locked, 0o700)) })
	word := etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(m.cluster(wordA))}
	data := sums(t, filepath.Join(m.claim, "etcd"))
	h := m.helper()
	whole := sums(t, m.claim)
	if err := os.Chmod(m.trialOf(wordB), 0o500); err != nil {
		t.Fatal(err)
	}
	if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || !strings.Contains(page.Failed, "permission denied") {
		t.Errorf("etcd is to start with %+v, and the page says %+v, want what could not be deleted", l, page)
	}
	if err := os.Chmod(m.trialOf(wordB), 0o700); err != nil {
		t.Fatal(err)
	}
	m.unchanged(whole)
	for _, said := range []string{"", written(word)} {
		m.say(said)
		if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || !strings.Contains(page.Failed, "permission denied") || page.Waits != writable {
			t.Errorf("etcd is to start with %+v, and the page says %+v, want what could not be deleted", l, page)
		}
		m.isGone(filepath.Join(m.trialOf(wordB), factsFile))
	}
	if err := os.Chmod(locked, 0o700); err != nil {
		t.Fatal(err)
	}
	if l := h.look(soon(t)); l == nil || l.trial == nil || l.trial.ID != wordB {
		t.Errorf("what is to run is %+v, and the page says %+v, want the trial anew", l, h.current())
	}
	m.isGone(m.trialOf(wordB))
	if after := sums(t, filepath.Join(m.claim, "etcd")); !maps.Equal(data, after) {
		t.Errorf("etcd's directory held\n%v\nand holds\n%v", data, after)
	}
}

func TestAStepOfGoThatFailsIsTakenUpAtTheNextLook(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root writes everywhere")
	}
	for _, c := range []struct{ name, locked string }{
		{"the facts", "etcd.trial-" + wordB},
		{"what was set aside before", "etcd.aside/member"},
		{"the name of etcd's directory", "."},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := memberOn(t, "127.0.0.1", sleeps, "")
			m.holds("etcd", wordA)
			m.write("etcd.aside/member/db", "older")
			m.holds("etcd.trial-"+wordB+"/restored", wordB)
			m.foundB(false)
			locked := filepath.Join(m.claim, c.locked)
			if err := os.Chmod(locked, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
			m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(m.cluster(wordA)), Go: true}))
			data, h := sums(t, filepath.Join(m.claim, "etcd")), m.helper()
			if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || !strings.Contains(page.Failed, "permission denied") || page.Waits != writable || page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
				t.Errorf("etcd is to start with %+v, and the page says %+v, want what could not be done", l, page)
			}
			if after := sums(t, filepath.Join(m.claim, "etcd")); !maps.Equal(data, after) {
				t.Errorf("etcd's directory held\n%v\nand holds\n%v", data, after)
			}
			if err := os.Chmod(locked, 0o700); err != nil {
				t.Fatal(err)
			}
			if l := h.look(soon(t)); l == nil || l.data == nil || l.data.cluster != m.cluster(wordB) {
				t.Errorf("etcd is to start with %+v, and the page says %+v, want it on what was tried", l, h.current())
			}
		})
	}
}

func TestASwapWhoseSecondRenameFailedGoesThroughWithoutItsWord(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root writes everywhere")
	}
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.holds("etcd", wordA)
	m.holds("etcd.trial-"+wordB+"/restored", wordB)
	m.foundB(false)
	etcd, aside, tried := filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, "etcd.aside"), filepath.Join(m.trialOf(wordB), "restored")
	data, restored := sums(t, etcd), sums(t, tried)
	if err := os.Chmod(tried, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(tried, 0o700) })
	m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(m.cluster(wordA)), Go: true}))
	h := m.helper()
	if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || page.Waits != writable || page.Cluster != nil {
		t.Errorf("etcd is to start with %+v, and the page says %+v, want what could not be done, and no data in its place", l, page)
	}
	m.isGone(etcd)
	m.say("")
	for range 2 {
		if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || page.Waits != writable {
			t.Errorf("without the word etcd is to start with %+v, and the page says %+v, want what could not be done", l, page)
		}
	}
	if err := os.Chmod(tried, 0o700); err != nil {
		t.Fatal(err)
	}
	if l := h.look(soon(t)); l == nil || l.data == nil || l.data.cluster != m.cluster(wordB) {
		t.Errorf("etcd is to start with %+v, and the page says %+v, want it on what was tried", l, h.current())
	}
	if got := sums(t, etcd); !maps.Equal(got, moved(restored, tried, etcd)) {
		t.Errorf("etcd's directory holds\n%v\nwant\n%v", got, moved(restored, tried, etcd))
	}
	if got := sums(t, aside); !maps.Equal(got, moved(data, etcd, aside)) {
		t.Errorf("set aside lies\n%v\nwant\n%v", got, moved(data, etcd, aside))
	}
	m.noted(m.claim, wordB)
}

func TestASwapThatIsTakenUpLaterStartsEtcdWhateverTheClusterSaidBefore(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	h := m.helper()
	lost := all.answer(t, 1, lists(inLog, all.listed(0, another, "cp-etcd-0", false)))
	if h.look(soon(t)); h.current().State != etcdpage.StateDataLost {
		t.Fatalf("the page says %+v, want DataLost", h.current())
	}
	lost.Stop()
	m.holds("etcd.trial-"+wordB+"/restored", wordB)
	m.foundB(false)
	m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", Go: true}))
	inTheWay := filepath.Join(m.claim, noteFile+".new")
	if err := os.Mkdir(inTheWay, 0o700); err != nil {
		t.Fatal(err)
	}
	if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || page.Waits != writable || page.Cluster == nil || *page.Cluster != m.cluster(wordB) {
		t.Fatalf("etcd is to start with %+v, and the page says %+v, want what could not be written beside the data of %s", l, page, m.cluster(wordB))
	}
	m.remove(inTheWay)
	if l := h.look(soon(t)); l == nil || l.data == nil || l.data.cluster != m.cluster(wordB) {
		t.Errorf("once the volume can be written etcd is to start with %+v, and the page says %+v, want it on what was tried", l, h.current())
	}
}

func copied(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rest, err := filepath.Rel(from, file)
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(to, rest), 0o700)
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(to, rest), bytes.TrimRight(raw, "\x00"), 0o600); err != nil {
			return err
		}
		return os.Truncate(filepath.Join(to, rest), int64(len(raw)))
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAHelperThatIsKilledDuringATrialEndsInOneCluster(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	for _, c := range []struct {
		name    string
		etcdutl string
		goes    bool
		until   func(*member)
	}{
		{"once the save is restored", pauses, false, func(m *member) {
			eventually(m.t, "the save is restored", m.pausedYet)
		}},
		{"once the trial's etcd has started", restores, false, func(m *member) {
			eventually(m.t, "the trial's etcd has started", func() bool { return len(m.launches()) == 2 })
			time.Sleep(100 * time.Millisecond)
		}},
		{"once it is tried", restores, false, func(m *member) { m.tries(wordB, s, 0) }},
		{"once etcd has started on it", restores, true, func(m *member) {
			eventually(m.t, "etcd has started", func() bool { return len(m.launches()) == 3 })
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.stands("etcd", alone+runs, testetcd.EngineBinary(t))
			m.born()
			m.put()
			m.stop()
			data := sums(t, filepath.Join(m.claim, "etcd"))
			word := s.word(wordB, c.goes)
			word.GiveUp = new(m.cluster(wordA))
			m.say(written(word))
			m.fetch(wordB, s.raw)
			m.stands("etcdutl", c.etcdutl, testetcd.EngineBinary(t))
			p := m.spawn(&m.trial)
			c.until(m)
			p.kill()
			m.stands("etcdutl", restores, testetcd.EngineBinary(t))
			kept := m.claim + ".kept"
			copied(t, m.claim, kept)

			again := word
			again.Go = true
			for _, way := range []struct{ name, word string }{{"the word as it was", written(word)}, {"go", written(again)}, {"no word", ""}} {
				m.remove(m.claim, filepath.Join(m.cfg.Own, noteFile))
				copied(t, kept, m.claim)
				m.say(way.word)
				m.start()
				switch {
				case c.goes || way.word == written(again):
					m.serves(wordB, s, 0)
					m.noted(m.claim, wordA, wordB)
					m.isGone(m.trialOf(wordB))
				case way.word != "":
					m.tries(wordB, s, 0)
				default:
					m.awaitReady()
					if got, err := m.dial().Get(soon(t), "/held"); err != nil || len(got.Kvs) != 1 || etcdpage.ID(got.Header.GetClusterId()) != m.cluster(wordA) {
						t.Errorf("with %s etcd answers %v, %v, want the member's own data", way.name, got, err)
					}
					m.isGone(m.trialOf(wordB))
				}
				if !c.goes && way.word == written(word) {
					if after := sums(t, filepath.Join(m.claim, "etcd")); !maps.Equal(data, after) {
						t.Errorf("with %s etcd's directory held\n%v\nand holds\n%v", way.name, data, after)
					}
				}
				m.stop()
				m.noEtcdsMet()
			}
		})
	}
}

func TestTheRevisionOfADatabaseIsItsLastKeys(t *testing.T) {
	t.Parallel()
	database := func(t *testing.T, buckets []string, revisions ...uint64) string {
		t.Helper()
		file := filepath.Join(t.TempDir(), "db")
		db, err := bbolt.Open(file, 0o600, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = db.Update(func(tx *bbolt.Tx) error {
			for _, name := range buckets {
				if _, err := tx.CreateBucket([]byte(name)); err != nil {
					return err
				}
			}
			for _, revision := range revisions {
				key := append(binary.BigEndian.AppendUint64(nil, revision), "_\x00\x00\x00\x00\x00\x00\x00\x00"...)
				if err := tx.Bucket([]byte("key")).Put(key, bytes.Repeat([]byte("x"), 2000)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return file
	}
	many := make([]uint64, 300)
	for i := range many {
		many[i] = uint64(i) * 300
	}
	both := []string{"key", "meta"}
	cutShort := database(t, both, many...)
	info, err := os.Stat(cutShort)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(cutShort, info.Size()/4); err != nil {
		t.Fatal(err)
	}
	text := filepath.Join(t.TempDir(), "text")
	if err := os.WriteFile(text, []byte(strings.Repeat("no database\n", 500)), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, file, prints, fails string }{
		{"one key", database(t, both, 2), `{"revision":2}` + "\n", ""},
		{"keys on many pages", database(t, both, many...), `{"revision":89700}` + "\n", ""},
		{"no key", database(t, both), "", "it holds no key"},
		{"no record of etcd's", database(t, []string{"key"}, 2), "", "it is no database of etcd's"},
		{"no bucket of keys", database(t, []string{"meta"}), "", "it is no database of etcd's"},
		{"a file that was cut short", cutShort, "", cutShort},
		{"a text", text, "", "file size too small"},
		{"no file", filepath.Join(t.TempDir(), "none"), "", "no such file"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			err := Revision(&out, c.file)
			if out.String() != c.prints || (err == nil) != (c.fails == "") || err != nil && (!strings.Contains(err.Error(), c.fails) || strings.Contains(err.Error(), "\n")) {
				t.Errorf("it prints %q and ends with %v, want %q and %q on one line", &out, err, c.prints, c.fails)
			}
		})
	}
}

func TestAProgramsLastWordsAreItsErrorOrItsPanic(t *testing.T) {
	t.Parallel()
	const fatal = `{"level":"fatal","ts":"now","msg":"discovery failed","error":"listen tcp: address already in use"}` + "\n"
	for _, c := range []struct {
		name   string
		writes []string
		ends   error
		says   string
	}{
		{"an error among other lines", []string{"Error: first\nError: la", "st\n", "usage\n"}, fs.ErrClosed, "step: Error: last"},
		{"a panic with its trace", []string{"panic: page 3\n\ngoroutine 1\n"}, fs.ErrClosed, "step: panic: page 3"},
		{"a panic behind a line of the log", []string{`{"level":"panic","msg":"logged"}` + "\npanic: said\n"}, fs.ErrClosed, "step: panic: said"},
		{"the log's last words", []string{`{"level":"panic","msg":"first"}` + "\n" + fatal + `{"level":"info","msg":"after"}` + "\n"}, fs.ErrClosed, "step: discovery failed: listen tcp: address already in use"},
		{"the log's last words without an end", []string{strings.TrimSpace(fatal)}, fs.ErrClosed, "step: discovery failed: listen tcp: address already in use"},
		{"more than is quoted", []string{"Error: " + strings.Repeat("ї", 400) + "\n"}, fs.ErrClosed, "step: Error: " + strings.Repeat("ї", 293) + "…"},
		{"nothing of note", []string{"Errors: 0\n" + `{"level":"error","msg":"small"}` + "\n"}, fs.ErrClosed, "step: file already closed"},
		{"an end without an error", nil, nil, "step: it ended by itself"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out bytes.Buffer
			said := &lastWords{to: &out}
			for _, text := range c.writes {
				if n, err := said.Write([]byte(text)); n != len(text) || err != nil {
					t.Fatalf("%d of %d bytes are taken, %v", n, len(text), err)
				}
			}
			if got := said.of("step", c.ends); got.Error() != c.says || out.String() != strings.Join(c.writes, "") {
				t.Errorf("of the program it says %q and passes on %q, want %q", got, &out, c.says)
			}
		})
	}
}

func TestAnEtcdWhoseOwnWordIsInNoNoteIsNotEndedForAnother(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root writes everywhere")
	}
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.holds("etcd", wordA)
	h := m.helper()
	l := &launch{words: []string{wordA}, data: &identity{member: etcdpage.ID(mine), cluster: m.cluster(wordA)}}
	m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(m.cluster(wordA))}))
	if err := os.Chmod(m.claim, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(m.claim, 0o700) })
	if leaves, err := h.follow(l); leaves || err != nil || h.current().State != etcdpage.StateRuns {
		t.Errorf("etcd is to end: %t, %v, and the page says %+v, want it to run on", leaves, err, h.current())
	}
	if err := os.Chmod(m.claim, 0o700); err != nil {
		t.Fatal(err)
	}
	if leaves, err := h.follow(l); !leaves || err != nil {
		t.Errorf("etcd is to end: %t, %v, want it to once its own word is noted", leaves, err)
	}
	m.noted(m.claim, wordA)
}

func TestAnEtcdThatWasEndedForAWordStartsAgainWhateverTheClusterSaidBefore(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, `[ -e "$DIR/claim/etcd" ] || cp -R "$DIR/prepared" "$DIR/claim/etcd"
`+sleeps, "")
	l := makeLogOf(t, filepath.Join(filepath.Dir(m.claim), "prepared", "member", "wal"), identity{member: etcdpage.ID(mine), cluster: m.cluster(wordA)})
	oneEntry(l)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	lost := all.answer(t, 1, lists(inLog, all.listed(0, another, "cp-etcd-0", false)))
	m.start()
	m.await(etcdpage.StateDataLost)
	lost.Stop()
	m.say(empty(wordA, true))
	m.await(etcdpage.StateRuns)
	m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", GiveUp: new(m.cluster(wordA))}))
	m.waitsFor("the download of the save")
	m.say("")
	m.await(etcdpage.StateRuns)
	eventually(t, "etcd has started again on the member's own data", func() bool { return len(m.launches()) == 2 })
}
