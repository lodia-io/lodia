// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	mine    = uint64(7)
	another = uint64(8)
)

type answers func(ctx context.Context) (*etcdserverpb.MemberListResponse, error)

type standIn struct {
	etcdserverpb.UnimplementedClusterServer
	answers answers
}

func (s standIn) MemberList(ctx context.Context, asked *etcdserverpb.MemberListRequest) (*etcdserverpb.MemberListResponse, error) {
	if !asked.GetLinearizable() {
		return nil, status.Error(codes.InvalidArgument, "a list that is asked from a member's own state")
	}
	return s.answers(ctx)
}

func (all *tenant) answer(t *testing.T, ordinal int, with answers) *grpc.Server {
	t.Helper()
	config, err := all.tls.Client()
	if err != nil {
		t.Fatal(err)
	}
	config.ClientAuth, config.ClientCAs = tls.RequireAndVerifyClientCert, config.RootCAs
	return all.answerAs(t, ordinal, config, with)
}

func (all *tenant) answerAs(t *testing.T, ordinal int, config *tls.Config, with answers) *grpc.Server {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", strings.TrimPrefix(all.clients[ordinal], "https://"))
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)))
	etcdserverpb.RegisterClusterServer(server, standIn{answers: with})
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)
	return server
}

func lists(cluster etcdpage.ID, members ...*etcdserverpb.Member) answers {
	return func(context.Context) (*etcdserverpb.MemberListResponse, error) {
		return &etcdserverpb.MemberListResponse{Header: &etcdserverpb.ResponseHeader{ClusterId: uint64(cluster)}, Members: members}, nil
	}
}

func refuses(context.Context) (*etcdserverpb.MemberListResponse, error) {
	return nil, status.Error(codes.Unavailable, "etcdserver: no leader")
}

func hangs(ctx context.Context) (*etcdserverpb.MemberListResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (all *tenant) listed(ordinal int, id uint64, name string, learner bool) *etcdserverpb.Member {
	return &etcdserverpb.Member{ID: id, Name: name, PeerURLs: []string{all.peers[ordinal]}, IsLearner: learner}
}

func (m *member) helper() *Helper {
	m.t.Helper()
	h, _ := m.prepare()
	m.run = nil
	return h
}

func (m *member) log(write func(*logged)) {
	m.t.Helper()
	l := makeLog(m.t, filepath.Join(m.claim, "etcd", "member", "wal"))
	write(l)
	if err := l.Close(); err != nil {
		m.t.Fatal(err)
	}
}

func oneEntry(l *logged) { l.entry(1, 10) }

func (m *member) write(name, content string) {
	m.t.Helper()
	file := filepath.Join(m.claim, name)
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		m.t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		m.t.Fatal(err)
	}
}

func join(id string) string {
	return `{"id":"join-` + id + `","from":"cluster","source":"` + id + `"}`
}

func moved(files map[string]string, from, to string) map[string]string {
	out := map[string]string{}
	for file, sum := range files {
		if rest, inside := strings.CutPrefix(file, from); inside && (rest == "" || rest[0] == '/') {
			file = to + rest
		}
		out[file] = sum
	}
	return out
}

func lacking(files map[string]string, dirs ...string) map[string]string {
	out := maps.Clone(files)
	maps.DeleteFunc(out, func(file, _ string) bool {
		return slices.ContainsFunc(dirs, func(dir string) bool { return file == dir || strings.HasPrefix(file, dir+"/") })
	})
	return out
}

func soon(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	t.Cleanup(cancel)
	return ctx
}

func TestWhatTheClusterSaysAndWhatLiesThereDecide(t *testing.T) {
	t.Parallel()
	const (
		asItWas  = "as it was"
		setAside = "set aside"
		gone     = "gone"
		starts   = "--initial-cluster-state=existing"
	)
	voter := func(id uint64) func(*tenant) answers {
		return func(all *tenant) answers {
			return lists(inLog, all.listed(1, 2, "cp-etcd-1", false), all.listed(0, id, "cp-etcd-0", false))
		}
	}
	learner := func(id uint64) func(*tenant) answers {
		return func(all *tenant) answers {
			return lists(inLog, all.listed(0, id, "", true), all.listed(1, 2, "cp-etcd-1", false), all.listed(2, 3, "", false))
		}
	}
	twoAddresses := func(all *tenant) answers {
		two := all.listed(1, 2, "cp-etcd-1", false)
		two.PeerURLs = append(two.PeerURLs, "https://127.0.0.1:1")
		return lists(inLog, all.listed(0, another, "", true), two, all.listed(2, 3, "", false))
	}
	gaveItsName := func(all *tenant) answers {
		return lists(inLog, all.listed(1, 2, "cp-etcd-1", false), all.listed(0, another, "cp-etcd-0", true))
	}
	voterToBe := func(all *tenant) answers { return lists(inLog, all.listed(0, another, "", false)) }
	otherCluster := func(all *tenant) answers { return lists(inLog+1, all.listed(0, mine, "cp-etcd-0", false)) }
	unlisted := func(all *tenant) answers {
		return lists(inLog, all.listed(1, 2, "cp-etcd-1", false), all.listed(2, mine, "cp-etcd-0", false))
	}
	nothing := func(*member) {}
	data := func(m *member) { m.log(oneEntry) }
	older := func(m *member) { m.write("etcd.aside/member/snap/db", "older") }
	dataAndOlder := func(m *member) { data(m); older(m) }
	remains := func(m *member) { m.log(func(*logged) {}); older(m) }
	broken := func(m *member) {
		m.log(func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, entry int) { clear(raw[entry:512]) })
		})
	}
	brokenAfterTheWord := func(m *member) {
		broken(m)
		m.write(noteFile, `{"controlPlane":"`+controlPlane+`","member":"cp-etcd-0","words":["join-0000000000000008"]}`)
	}
	damaged := func(m *member) {
		m.log(func(l *logged) {
			l.entry(1, 10)
			l.overwrite(l.files()[0], "xxxxxxxxxx", "xxxxyxxxxx")
		})
	}
	foreign := func(m *member) {
		data(m)
		m.write(noteFile, `{"controlPlane":"`+controlPlane+`","member":"cp-etcd-1","words":[]}`)
	}
	ofItsWord := func(m *member) { m.holds("etcd", wordA) }
	overIt := written(etcdpage.Word{ID: wordA, From: etcdpage.FromEmpty, GiveUp: new(inLog)})
	save := written(etcdpage.Word{ID: wordA, From: etcdpage.FromSnapshot, Source: "a/key", Go: true})
	const (
		itsID     = "0000000000000007"
		anotherID = "0000000000000008"
		noID      = "0000000000000009"
	)
	for _, c := range []struct {
		name   string
		says   func(*tenant) answers
		has    func(*member)
		word   string
		state  etcdpage.State
		claim  string
		failed string
		waits  string
	}{
		{"its member, its data", voter(mine), data, "", starts, asItWas, "", ""},
		{"its member, its data, and a word for another", voter(mine), data, join(noID), etcdpage.StateFailed, asItWas, noID, ""},
		{"its learner, its data", learner(mine), data, "", starts, asItWas, "", ""},
		{"its learner, its data, and the word that it came of", learner(mine), data, join(itsID), starts, asItWas, "", ""},
		{"a member of its ID in another cluster", otherCluster, data, "", etcdpage.StateDataLost, setAside, itsID, ""},

		{"a learner that never ran, another's data", learner(another), dataAndOlder, "", etcdpage.StateNotListed, asItWas, "", "as the learner " + anotherID},
		{"a learner that never ran, no data", learner(another), nothing, "", etcdpage.StateNotListed, asItWas, "", ""},
		{"a learner that never ran, another's data, and its word", learner(another), dataAndOlder, join(anotherID), starts, gone, "", ""},
		{"a learner that never ran, no data, and its word", learner(another), nothing, join(anotherID), starts, gone, "", ""},
		{"a learner that never ran beside a member of two addresses, and its word", twoAddresses, nothing, join(anotherID), starts, gone, "", ""},
		{"a learner that never ran, what a deletion that broke off left, and its word", learner(another), remains, join(anotherID), starts, gone, "", ""},
		{"a learner that never ran, another's data, and another word", learner(another), dataAndOlder, join(noID), etcdpage.StateFailed, asItWas, noID, ""},
		{"a learner that never ran, another's data, and the word of that data", learner(another), dataAndOlder, join(itsID), etcdpage.StateNotListed, asItWas, "", ""},
		{"a learner that never ran, no data, and a word for a new cluster", learner(another), nothing, empty(wordA, true), etcdpage.StateNotListed, asItWas, "", ""},

		{"a member that has run, another's data", voter(another), data, "", etcdpage.StateDataLost, setAside, anotherID, ""},
		{"a member that has run, another's data beside older", voter(another), dataAndOlder, "", etcdpage.StateDataLost, setAside, anotherID, ""},
		{"a member that has run, no data", voter(another), older, "", etcdpage.StateDataLost, asItWas, anotherID, ""},
		{"a member that has run, what is no data", voter(another), remains, "", etcdpage.StateDataLost, asItWas, anotherID, ""},
		{"a member that has run, another's data, and its word", voter(another), data, join(anotherID), etcdpage.StateFailed, asItWas, anotherID, ""},
		{"a learner that has run, no data, and its word", gaveItsName, older, join(anotherID), etcdpage.StateFailed, asItWas, anotherID, ""},
		{"a voter that never ran, another's data, and its word", voterToBe, data, join(anotherID), etcdpage.StateFailed, asItWas, anotherID, ""},
		{"a member that has run, no data, and a word for a new cluster", voter(another), nothing, empty(wordA, true), etcdpage.StateDataLost, asItWas, anotherID, ""},

		{"a member that has run, its cluster's data, and a word that gives the cluster up", voter(another), dataAndOlder, overIt, etcdpage.StateTried, asItWas, "", "go"},
		{"its member, its data, and a word that gives the cluster up", voter(mine), dataAndOlder, overIt, etcdpage.StateTried, asItWas, "", "go"},
		{"a member that has run, no data, and a word that gives the cluster up", voter(another), older, overIt, etcdpage.StateTried, asItWas, "", "go"},
		{"a member that has run, what is no data, and a word that gives the cluster up", voter(another), remains, overIt, etcdpage.StateTried, asItWas, "", "go"},
		{"a member of another cluster that has run, no data, and a word that gives the cluster up", otherCluster, older, overIt, etcdpage.StateDataLost, asItWas, itsID, ""},
		{"a member that has run, no data, and a word for a save", voter(another), nothing, save, etcdpage.StateDataLost, asItWas, anotherID, ""},
		{"a member that has run, its data, and the word that it came of, which gave the cluster up", voter(another), ofItsWord, overIt, starts, asItWas, "", ""},
		{"nothing, no data, and a word for a save", nil, older, save, etcdpage.StateTrying, asItWas, "", "the download of the save"},

		{"no member, its data", unlisted, data, "", etcdpage.StateNotListed, setAside, "", ""},
		{"no member, its data beside older", unlisted, dataAndOlder, "", etcdpage.StateNotListed, setAside, "", ""},
		{"no member, no data", unlisted, older, "", etcdpage.StateNotListed, asItWas, "", ""},
		{"no member, no data, and a word", unlisted, older, join(anotherID), etcdpage.StateFailed, asItWas, anotherID, ""},

		{"nothing, its data", nil, data, "", starts, asItWas, "", ""},
		{"nothing, no data", nil, older, "", etcdpage.StateNoData, asItWas, "", ""},
		{"nothing, its data, and the word that it came of", nil, data, join(itsID), starts, asItWas, "", ""},
		{"nothing, another's data, and a word", nil, dataAndOlder, join(anotherID), "", asItWas, "", ""},
		{"nothing, no data, and a word", nil, remains, join(anotherID), etcdpage.StateNoData, asItWas, "", "an answer of the cluster that the word is to join"},

		{"a learner that never ran, a broken log, and its word", learner(another), broken, join(anotherID), starts, gone, "", ""},
		{"a learner that never ran, a broken log", learner(another), broken, "", etcdpage.StateUnreadable, asItWas, "ends", ""},
		{"a learner that never ran, a broken log, and another word", learner(another), broken, join(noID), etcdpage.StateUnreadable, asItWas, "ends", ""},
		{"a learner that never ran, a log that broke after its word", learner(another), brokenAfterTheWord, join(anotherID), etcdpage.StateUnreadable, asItWas, "ends", ""},
		{"a member that has run, a broken log, and its word", voter(another), broken, join(anotherID), etcdpage.StateUnreadable, asItWas, "ends", ""},
		{"no member, a broken log", unlisted, broken, "", etcdpage.StateUnreadable, asItWas, "ends", ""},
		{"nothing, a broken log, and a word", nil, broken, join(anotherID), etcdpage.StateUnreadable, asItWas, "ends", ""},
		{"a learner that never ran, a damaged log, and its word", learner(another), damaged, join(anotherID), etcdpage.StateUnreadable, asItWas, "crc", ""},
		{"a learner that never ran, another member's volume, and its word", learner(another), foreign, join(anotherID), etcdpage.StateForeign, asItWas, "cp-etcd-1", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			c.has(m)
			if c.says != nil {
				all.answer(t, 1, c.says(all))
			}
			m.say(c.word)
			etcd := filepath.Join(m.claim, "etcd")
			before := sums(t, m.claim)
			want := before
			switch c.claim {
			case setAside:
				want = moved(lacking(before, etcd+".aside"), etcd, etcd+".aside")
			case gone:
				want = lacking(before, etcd, etcd+".aside")
			}

			h := m.helper()
			l, page := h.look(soon(t)), h.current()
			if after := sums(t, m.claim); !maps.Equal(after, want) {
				t.Errorf("the claim held\n%v\nand holds\n%v\nwant it %s", before, after, c.claim)
			}
			if c.state == starts {
				flags := []string{starts}
				if c.claim == gone {
					flags = append(flags, "--initial-cluster=cp-etcd-0="+all.peers[0]+",cp-etcd-1="+all.peers[1]+",unstarted-0000000000000003="+all.peers[2])
				}
				if l == nil || !slices.Equal(l.flags, flags) {
					t.Fatalf("etcd is to start with %+v, and the page says %+v, want the flags %v", l, page, flags)
				}
				return
			}
			if l != nil || page.State != c.state || page.Waits == "" || !strings.Contains(page.Waits, c.waits) || !strings.Contains(page.Failed, c.failed) || (c.failed == "") != (page.Failed == "") {
				t.Fatalf("etcd is to start with %+v, and the page says %+v, want %q, with %q in why and %q in what it waits for", l, page, c.state, c.failed, c.waits)
			}

			h = m.helper()
			if l, again := h.look(soon(t)), h.current(); l != nil || again.State != page.State || (again.Cluster == nil) != (page.Cluster == nil) {
				t.Errorf("once more etcd is to start with %+v, and the page says %+v, want %+v again", l, again, page)
			}
			if after := sums(t, m.claim); !maps.Equal(after, want) {
				t.Errorf("once more the claim holds\n%v\nwant\n%v", after, want)
			}
		})
	}
}

func TestAMemberThatCannotSetAsideOrDeleteStartsNoEtcd(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root writes everywhere")
	}
	for _, c := range []struct {
		name    string
		learner bool
		word    string
		locked  string
	}{
		{"set aside", false, "", ""},
		{"delete what was set aside", false, "", "etcd.aside/member"},
		{"delete under a word", true, join("0000000000000008"), "etcd/member/wal"},
		{"delete more than the log under a word", true, join("0000000000000008"), "etcd/member/snap"},
		{"delete what was set aside under a word", true, join("0000000000000008"), "etcd.aside/member"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			m.log(oneEntry)
			m.write("etcd/member/snap/db", "a database")
			if c.locked != "" {
				m.write("etcd.aside/member/db", "older")
			}
			name := "cp-etcd-0"
			if c.learner {
				name = ""
			}
			all.answer(t, 1, lists(inLog, all.listed(0, another, name, c.learner)))
			m.say(c.word)
			locked := filepath.Join(m.claim, c.locked)
			if err := os.Chmod(locked, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = errors.Join(os.Chmod(locked, 0o700), os.Chmod(filepath.Join(m.claim, strings.Replace(c.locked, "etcd/", "etcd.aside/", 1)), 0o700))
			})
			etcd := filepath.Join(m.claim, "etcd")
			whole, h := sums(t, etcd), m.helper()
			if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || !strings.Contains(page.Failed, "permission denied") || page.Waits != "the volume to be writable" {
				t.Errorf("etcd is to start with %+v, and the page says %+v, want what could not be done", l, page)
			}
			if _, err := os.Lstat(etcd); err == nil {
				if left := sums(t, etcd); !maps.Equal(whole, left) {
					t.Errorf("of the data\n%v\nlies in its place\n%v\nwant the whole or nothing", whole, left)
				}
			}
			if data, err := ownerOf(filepath.Join(m.claim, "etcd", "member", "wal")); err != nil || (h.current().Cluster == nil) != (data == nil) {
				t.Errorf("the page says %+v, want the cluster whose data lies there now, which is %+v, %v", h.current(), data, err)
			}
		})
	}
}

func TestAFullVolumeGetsItsRoomFromWhatAWordTakesAway(t *testing.T) {
	t.Parallel()
	const tried = "etcd.trial-" + wordB
	data := func(m *member) { m.holds("etcd", wordA); m.notes(m.claim, wordA) }
	wasSetAside := func(m *member) { m.holds("etcd.aside", wordA); m.notes(m.claim, wordA) }
	older := func(m *member) { m.write("etcd.aside/older", "older") }
	remains := func(m *member) { m.write("etcd/member/snap/db", "begun") }
	restored := func(m *member) { m.holds(tried+"/restored", wordB); m.foundB(false) }
	for _, c := range []struct {
		name string
		has  []func(*member)
		from etcdpage.From
		file string
		gone []string
	}{
		{"a word to join, and data", []func(*member){data}, etcdpage.FromCluster, noteFile, []string{"etcd", "etcd.aside"}},
		{"a word to join, and data that was set aside", []func(*member){wasSetAside}, etcdpage.FromCluster, noteFile, []string{"etcd.aside"}},
		{"empty, and data beside older", []func(*member){data, older}, etcdpage.FromEmpty, noteFile, []string{"etcd", "etcd.aside/older"}},
		{"a save, and data beside older", []func(*member){data, older, restored}, etcdpage.FromSnapshot, tried + "/" + factsFile, []string{"etcd.aside"}},
		{"a save, and what is no data", []func(*member){remains, restored}, etcdpage.FromSnapshot, tried + "/" + factsFile, []string{"etcd"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			for _, has := range c.has {
				has(m)
			}
			switch c.from {
			case etcdpage.FromCluster:
				all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
				m.say(join("0000000000000008"))
			case etcdpage.FromSnapshot:
				m.say(written(etcdpage.Word{ID: wordB, From: c.from, Source: "a/key", GiveUp: new(m.cluster(wordA)), Go: true}))
			default:
				m.say(written(etcdpage.Word{ID: wordB, From: c.from, GiveUp: new(m.cluster(wordA)), Go: true}))
			}
			noRoom := filepath.Join(m.claim, c.file+".new")
			if err := os.Mkdir(noRoom, 0o700); err != nil {
				t.Fatal(err)
			}
			h := m.helper()
			if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || !strings.Contains(page.Failed, noRoom) || page.Waits != writable {
				t.Errorf("etcd is to start with %+v, and the page says %+v, want what could not be written", l, page)
			}
			for _, name := range c.gone {
				m.isGone(filepath.Join(m.claim, name))
			}
			m.remove(noRoom)
			if l := h.look(soon(t)); l == nil || l.trial != nil {
				t.Errorf("once there is room what is to run is %+v, and the page says %+v, want the member's etcd", l, h.current())
			}
		})
	}
}

func TestDataThatCouldNotBeSetAsideStartsNoEtcdInSilence(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root writes everywhere")
	}
	for name, member := range map[string]func(*tenant) *etcdserverpb.Member{
		"no member":             func(all *tenant) *etcdserverpb.Member { return all.listed(1, 2, "cp-etcd-1", false) },
		"a member that has run": func(all *tenant) *etcdserverpb.Member { return all.listed(0, another, "cp-etcd-0", false) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			m.log(oneEntry)
			before := sums(t, m.claim)
			if err := os.Chmod(m.claim, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(m.claim, 0o700) })
			answers, h := all.answer(t, 1, lists(inLog, member(all))), m.helper()
			for look := range patience + 2 {
				if l, page := h.look(soon(t)), h.current(); l != nil || page.State != etcdpage.StateFailed || !strings.Contains(page.Failed, "permission denied") {
					t.Errorf("at the look %d, of which the first alone is answered, etcd is to start with %+v, and the page says %+v, want what could not be done and no etcd", look+1, l, page)
				}
				answers.Stop()
			}
			m.unchanged(before)
		})
	}
}

func TestTheFirstAnswerCountsWhateverTheOthersDo(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		other answers
	}{{"one is not there", nil}, {"one has no quorum", refuses}, {"one does not answer", hangs}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			m.times.list = time.Minute
			if c.other != nil {
				all.answer(t, 1, c.other)
			}
			all.answer(t, 2, func(ctx context.Context) (*etcdserverpb.MemberListResponse, error) {
				time.Sleep(200 * time.Millisecond)
				return lists(inLog, all.listed(0, another, "cp-etcd-0", false))(ctx)
			})
			h, asked := m.helper(), time.Now()
			h.look(soon(t))
			if page, took := h.current(), time.Since(asked); page.State != etcdpage.StateDataLost || took > 10*time.Second {
				t.Errorf("after %s the page says %+v, want DataLost by the answer that came", took, page)
			}
		})
	}
}

func TestALongWaitKeepsNoQuestionOpen(t *testing.T) {
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	all.answer(t, 1, lists(inLog, all.listed(0, another, "cp-etcd-0", false)))
	h := m.helper()
	h.look(soon(t))
	before := runtime.NumGoroutine()
	for range 100 {
		h.look(soon(t))
	}
	eventually(t, "the goroutines of a hundred questions have ended", func() bool { return runtime.NumGoroutine() < before+50 })
}

func TestAnAnswerOfWhoeverIsNotTheMemberIsNone(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		trusted bool
		of      certs.Profile
	}{
		{"a certificate of a CA that is not the tenant's", false, certs.Profile{IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}},
		{"a certificate that does not name the member", true, certs.Profile{DNSNames: []string{"cp-etcd-9.cp-etcd.tenant.svc"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			m.times.list = 300 * time.Millisecond
			m.log(oneEntry)
			m.say(join("0000000000000008"))
			ca, err := certs.NewCA("etcd-ca", time.Now(), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if c.trusted {
				all.trusts(t, ca)
			}
			c.of.Usages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			leaf, err := ca.Issue(c.of, time.Now(), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			all.answerAs(t, 1, &tls.Config{
				Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.Cert.Raw}, PrivateKey: leaf.Key}}, MinVersion: tls.VersionTLS12,
			}, lists(inLog, all.listed(0, another, "", true)))

			h, before := m.helper(), sums(t, m.claim)
			for range patience {
				if l, page := h.look(soon(t)), h.current(); l != nil || page.State != "" {
					t.Errorf("etcd is to start with %+v, and the page says %+v, want no decision by a stranger's list", l, page)
				}
			}
			m.unchanged(before)
		})
	}
}

func (all *tenant) trusts(t *testing.T, ca *certs.Certificate) {
	t.Helper()
	pem, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(all.tls.CACert, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write(pem)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
}

func TestAPortThatAcceptsIsAskedThreeTimesBeforeItCountsAsSilent(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		data bool
		with answers
	}{
		{"no data, no quorum", false, refuses},
		{"no data, no answer", false, hangs},
		{"data, no quorum", true, refuses},
		{"data, no answer", true, hangs},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			m.times.list = 300 * time.Millisecond
			if c.data {
				m.log(oneEntry)
			}
			all.answer(t, 1, c.with)
			h := m.helper()
			for i := range 2 {
				if l, page := h.look(soon(t)), h.current(); l != nil || page.State != "" || page.Waits == "" {
					t.Fatalf("at the look %d etcd is to start with %+v, and the page says %+v, want no decision", i+1, l, page)
				}
			}
			l, page := h.look(soon(t)), h.current()
			if c.data != (l != nil) || !c.data && page.State != etcdpage.StateNoData {
				t.Errorf("at the third look etcd is to start with %+v, and the page says %+v, want no answer to count", l, page)
			}
		})
	}
}

func TestAMemberThatCannotBeReachedIsNoAnswer(t *testing.T) {
	t.Parallel()
	for name, other := range map[string]string{"a name that does not resolve": "https://cp-etcd-1.invalid:2379", "an address that nobody has": "https://198.51.100.1:2379"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := memberOn(t, "127.0.0.1", sleeps, "")
			m.cfg.Members = m.client + "," + other
			h, asked := m.helper(), time.Now()
			if h.look(soon(t)); h.current().State != etcdpage.StateNoData || time.Since(asked) > 3*time.Second {
				t.Errorf("after %s the page says %+v, want NoData at the first look", time.Since(asked), h.current())
			}
		})
	}
}

func TestSilenceTakesBackNothingThatTheClusterSaid(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	m.log(oneEntry)
	h := m.helper()
	says := func(why string, state etcdpage.State, word string) {
		t.Helper()
		for range 4 {
			if l, page := h.look(soon(t)), h.current(); l != nil || page.State != state || page.Word != word || (state == etcdpage.StateFailed) != (page.Failed != "") {
				t.Errorf("%s: etcd is to start with %+v, and the page says %+v, want %q", why, l, page, state)
			}
		}
	}
	never := all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
	before := sums(t, m.claim)
	says("another's data", etcdpage.StateNotListed, "")
	never.Stop()
	says("silence over another's data", etcdpage.StateNotListed, "")
	m.say(join("0000000000000009"))
	says("silence and a word", etcdpage.StateNotListed, "join-0000000000000009")
	never = all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
	says("a word that does not hold", etcdpage.StateFailed, "join-0000000000000009")
	never.Stop()
	says("silence after a word that did not hold", etcdpage.StateFailed, "join-0000000000000009")
	m.say(join("0000000000000008"))
	says("silence and the next word", etcdpage.StateNotListed, "join-0000000000000008")
	m.say(join("0000000000000007"))
	says("silence and the word of the data that lies there", etcdpage.StateNotListed, "join-0000000000000007")
	m.say("")
	says("silence after the word was taken off", etcdpage.StateNotListed, "join-0000000000000007")
	m.unchanged(before)

	all.answer(t, 1, lists(inLog, all.listed(0, mine, "cp-etcd-0", false)))
	if h.look(soon(t)) == nil {
		t.Errorf("the page says %+v, want etcd to start on data that is the listed member's", h.current())
	}
}

func TestAWordThatIsTakenOffInSilenceIsNoReasonAnyMore(t *testing.T) {
	t.Parallel()
	for name, word := range map[string]string{
		"a word to join": join("0000000000000009"), "no JSON": "{", "a kind that nobody knows": `{"id":"w","from":"elsewhere"}`, "a word for a new cluster": empty(wordA, false),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			m.log(oneEntry)
			h := m.helper()
			never := all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
			h.look(soon(t))
			m.say(word)
			h.look(soon(t))
			if page := h.current(); page.State != etcdpage.StateFailed {
				t.Fatalf("the page says %+v, want Failed", page)
			}
			never.Stop()
			m.say("")
			h.look(soon(t))
			if page := h.current(); page.State != etcdpage.StateNotListed || page.Failed != "" {
				t.Errorf("once the word is taken off the page says %+v, want NotListed, as the last answer said", page)
			}
		})
	}
}

func TestThePageKeepsItsStateWhenAPortBeginsToAccept(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name         string
		answered     bool
		before, then string
		state, kept  etcdpage.State
	}{
		{"no data", false, "", "", etcdpage.StateNoData, etcdpage.StateNoData},
		{"a word that is tried", false, empty(wordA, false), empty(wordA, false), etcdpage.StateTried, etcdpage.StateTried},
		{"a save that is downloaded", false, written(etcdpage.Word{ID: wordA, From: etcdpage.FromSnapshot, Source: "a/key"}), written(etcdpage.Word{ID: wordA, From: etcdpage.FromSnapshot, Source: "a/key"}), etcdpage.StateTrying, etcdpage.StateTrying},
		{"another word than the one that was tried", false, empty(wordA, false), empty(wordB, false), etcdpage.StateTried, ""},
		{"another word than the one that failed", true, join("0000000000000009"), join("0000000000000008"), etcdpage.StateFailed, etcdpage.StateNotListed},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			all := newTenant(t, "127.0.0.1")
			m := all.member(t, 0, sleeps, "")
			h := m.helper()
			m.say(c.before)
			if c.answered {
				never := all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
				h.look(soon(t))
				never.Stop()
			} else {
				h.look(soon(t))
			}
			if page := h.current(); page.State != c.state {
				t.Fatalf("the page says %+v, want %s", page, c.state)
			}
			all.answer(t, 1, refuses)
			m.say(c.then)
			h.look(soon(t))
			if page := h.current(); page.State != c.kept || page.Failed != "" || (page.Tried != nil) != (c.kept == etcdpage.StateTried) {
				t.Errorf("beside a port that accepts the page says %+v, want %q", page, c.kept)
			}
		})
	}
}

func TestAnAnswerBeginsTheCountOfSilentLooksAnew(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	h := m.helper()
	looks := []struct {
		with  answers
		state etcdpage.State
	}{
		{refuses, ""},
		{refuses, ""},
		{lists(inLog, all.listed(0, another, "cp-etcd-0", false)), etcdpage.StateDataLost},
		{refuses, etcdpage.StateDataLost},
		{refuses, etcdpage.StateDataLost},
		{refuses, etcdpage.StateNoData},
	}
	var at atomic.Int32
	all.answer(t, 1, func(ctx context.Context) (*etcdserverpb.MemberListResponse, error) { return looks[at.Load()].with(ctx) })
	for i, look := range looks {
		at.Store(int32(i))
		h.look(soon(t))
		if page := h.current(); page.State != look.state || (page.Failed != "") != (look.state == etcdpage.StateDataLost) {
			t.Errorf("at the look %d the page says %+v, want %q", i+1, page, look.state)
		}
	}
}

func TestAHelperThatIsToldToEndWhileItAsksDecidesNothing(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	m.times.list = time.Minute
	told, tell := context.WithCancel(soon(t))
	all.answer(t, 1, func(ctx context.Context) (*etcdserverpb.MemberListResponse, error) {
		tell()
		return hangs(ctx)
	})
	h, asked := m.helper(), time.Now()
	h.silent = patience
	if l, page := h.look(told), h.current(); l != nil || page.State != "" || time.Since(asked) > 10*time.Second {
		t.Errorf("after %s etcd is to start with %+v, and the page says %+v, want no decision at once", time.Since(asked), l, page)
	}
}

func TestAJoinerKeepsTheWordsThatWereObeyedBefore(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	m.log(oneEntry)
	m.write(noteFile, `{"controlPlane":"`+controlPlane+`","member":"cp-etcd-0","words":["`+wordA+`"]}`)
	all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
	m.say(join("0000000000000008"))
	h := m.helper()
	l := h.look(soon(t))
	if want := []string{wordA, "join-0000000000000008"}; l == nil || !slices.Equal(l.words, want) {
		t.Errorf("etcd is to start with %+v, and the page says %+v, want the words %v for the notes", l, h.current(), want)
	}
}

func TestALearnersStartThatBrokeOffIsNoClusterThatHasLivedHere(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, sleeps, "")
	m.holds("etcd", wordA)
	m.notes(m.claim, wordA)
	living := all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
	m.say(join("0000000000000008"))
	if h := m.helper(); h.look(soon(t)) == nil {
		t.Fatalf("the learner does not start, and the page says %+v", h.current())
	}
	m.write("etcd/member/snap/db", "begun")
	living.Stop()
	m.say(empty(wordB, true))
	h := m.helper()
	if l := h.look(soon(t)); l == nil {
		t.Errorf("after the cluster is gone the page says %+v, want the word for a new one carried out", h.current())
	}
}

func TestAJoinerThatGotAnotherIDIsEnded(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, `mkdir -p "$(dirname "$0")/claim/etcd" && cp -R "$(dirname "$0")/prepared/member" "$(dirname "$0")/claim/etcd" && `+sleeps, "")
	oneEntry(makeLog(t, filepath.Join(filepath.Dir(m.claim), "prepared", "member", "wal")))
	all.answer(t, 1, lists(inLog, all.listed(0, another, "", true)))
	m.say(join("0000000000000008"))
	for range 2 {
		m.start()
		page, code := m.ended()
		if code != ExitFault || !strings.Contains(page.Ended.Reason, "0000000000000007") || !strings.Contains(page.Ended.Reason, "0000000000000008") {
			t.Errorf("the helper ended with %d and says %+v, want 70 and both members", code, page.Ended)
		}
		if n, err := readNote(m.claim); n != nil || err != nil {
			t.Errorf("%s says %+v, %v, want none of a word that has not been obeyed", noteFile, n, err)
		}
	}
	if launches := m.launches(); len(launches) != 2 || !strings.Contains(launches[1], " --initial-cluster=cp-etcd-0=") {
		t.Errorf("etcd started as %v, want it begun anew", launches)
	}
}

func TestAWordThatIsTakenOffBeforeTheFirstDataIsStillNoted(t *testing.T) {
	t.Parallel()
	all := newTenant(t, "127.0.0.1")
	m := all.member(t, 0, `cd "$(dirname "$0")" && while [ ! -e sent ]; do sleep 0.05; done && mkdir claim/etcd && mv prepared/member claim/etcd && `+sleeps, "")
	dir := filepath.Dir(m.claim)
	oneEntry(makeLog(t, filepath.Join(dir, "prepared", "member", "wal")))
	all.answer(t, 1, lists(inLog, all.listed(0, mine, "", true)))
	m.say(join("0000000000000007"))
	m.start()
	m.await(etcdpage.StateRuns)
	m.say("")
	time.Sleep(5 * m.times.look)
	if page := m.page(); page.Cluster != nil || page.Waits == "" {
		t.Errorf("the page says %+v, want that it waits for data", page)
	}
	if err := os.WriteFile(filepath.Join(dir, "sent"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the page names the cluster", func() bool { return m.page().Cluster != nil })
	m.noted(m.claim, "join-0000000000000007")
	m.noted(m.cfg.Own, "join-0000000000000007")
}

func TestAWordToJoinThatComesWhileEtcdRunsIsNotedOrFails(t *testing.T) {
	t.Parallel()
	m := onData(t, sleeps)
	m.start()
	m.await(etcdpage.StateRuns)
	m.say(join("0000000000000008"))
	eventually(t, "the page says that the word does not hold", func() bool { return strings.Contains(m.page().Failed, "0000000000000008") })
	m.noted(m.claim)
	m.say(join("0000000000000007"))
	eventually(t, "the page says that nothing failed", func() bool { return m.page().Failed == "" })
	m.noted(m.claim, "join-0000000000000007")
	m.noted(m.cfg.Own, "join-0000000000000007")
	if page := m.page(); page.State != etcdpage.StateRuns {
		t.Errorf("the page says %+v, want the etcd that runs to go on", page)
	}
}

func TestTheHelperAsksEveryPodButItsOwn(t *testing.T) {
	m := memberOn(t, "127.0.0.1", sleeps, "")
	h, err := New(m.cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Split(m.cfg.Members, ",")
	if len(h.others) != 2 || h.others[0].String() != all[1] || h.others[1].String() != all[2] {
		t.Errorf("the helper of %s asks %v, want %v", all[0], h.others, all[1:])
	}
}
