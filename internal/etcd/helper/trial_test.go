// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	aBillion = 1_000_000_000
	alone    = `while read -r pid rest; do
	[ "$pid" = $$ ] || ! kill -0 "$pid" 2> /dev/null || echo "$pid beside $$" >> "$DIR/beside"
done < "$DIR/starts"
env > "$DIR/env.$$"
`
	paused = `touch "$DIR/paused"`
	waits  = `while [ ! -e "$DIR/goes" ]; do sleep 0.05; done
`
	pauses = `"$ETCDUTL" "$@" || exit
` + paused + `
` + sleeps
)

func asked(file string) int {
	for {
		if _, err := os.Stat(file + ".wait"); err != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := Revision(os.Stdout, file); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return ExitFault
	}
	return 0
}

type spawn struct {
	Config Config
	Trial  *ports
	End    string
}

func spawned(raw string) int {
	var s spawn
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		panic(err)
	}
	told, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	h, err := New(s.Config, slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err != nil {
		panic(err)
	}
	h.times = quick
	if s.Trial != nil {
		s.Trial.of(h)
	}
	page, code := h.Run(told)
	message, err := Message(page)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(s.End, message, 0o600); err != nil {
		panic(err)
	}
	return code
}

type process struct {
	*exec.Cmd
	t    *testing.T
	end  string
	done chan struct{}
}

func (m *member) spawn(trial *ports, env ...string) *process {
	m.t.Helper()
	self, err := os.Executable()
	if err != nil {
		m.t.Fatal(err)
	}
	p := &process{Cmd: exec.Command(self), t: m.t, end: filepath.Join(filepath.Dir(m.claim), "end"), done: make(chan struct{})}
	raw, err := json.Marshal(spawn{m.cfg, trial, p.end})
	if err != nil {
		m.t.Fatal(err)
	}
	out, err := os.OpenFile(m.output, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		m.t.Fatal(err)
	}
	p.Env, p.Stdout, p.Stderr = slices.Concat(os.Environ(), env, []string{spawnEnv + "=" + string(raw)}), out, out
	p.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := p.Start(); err != nil {
		m.t.Fatal(err)
	}
	go func() {
		_ = p.Wait()
		_ = out.Close()
		close(p.done)
	}()
	m.t.Cleanup(p.kill)
	eventually(m.t, "the page answers", func() bool {
		_, err := m.ask(etcdpage.StartPath)
		return err == nil
	})
	return p
}

func (p *process) kill() {
	_ = syscall.Kill(-p.Process.Pid, syscall.SIGKILL)
	closes(p.t, "the helper's process ends once it is killed", p.done)
}

type save struct {
	raw      []byte
	sum      string
	revision int64
	keys     map[string]string
}

var (
	oneSave  sync.Once
	theSave  save
	savedAll = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func aSave(t *testing.T) save {
	t.Helper()
	oneSave.Do(func() {
		m := newMember(t)
		m.born()
		client := m.dial()
		keys := map[string]string{}
		for i := range 30 {
			key, value := fmt.Sprintf("/registry/%d", i%20), strconv.Itoa(i)
			if _, err := client.Put(soon(t), key, value); err != nil {
				t.Fatal(err)
			}
			keys[key] = value
		}
		gone, err := client.Delete(soon(t), "/registry/0")
		if err != nil {
			t.Fatal(err)
		}
		delete(keys, "/registry/0")
		stream, err := client.Snapshot(soon(t))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(stream)
		if err := errors.Join(err, stream.Close()); err != nil {
			t.Fatal(err)
		}
		m.stop()
		theSave = save{raw: raw, sum: fmt.Sprintf("%x", raw[len(raw)-sha256.Size:]), revision: gone.Header.GetRevision(), keys: keys}
	})
	if !savedAll.MatchString(theSave.sum) {
		t.Fatal("no save was made")
	}
	return theSave
}

func (s save) word(id string, goes bool) etcdpage.Word {
	return etcdpage.Word{ID: id, From: etcdpage.FromSnapshot, Source: "a/key", SHA256: s.sum, Go: goes}
}

func written(w etcdpage.Word) string {
	raw, err := etcdpage.WriteWord(w)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func (m *member) fetch(id string, raw []byte) string {
	m.t.Helper()
	return m.hands(id+etcdpage.SaveSuffix, string(raw))
}

func (m *member) hands(name, content string) string {
	m.t.Helper()
	m.write(filepath.Join(etcdpage.FetchDir, name+".part"), content)
	file := filepath.Join(m.claim, etcdpage.FetchDir, name)
	if err := os.Rename(file+".part", file); err != nil {
		m.t.Fatal(err)
	}
	return file
}

func (m *member) trialOf(id string) string { return filepath.Join(m.claim, "etcd.trial-"+id) }

func (m *member) isGone(names ...string) {
	m.t.Helper()
	for _, name := range names {
		if _, err := os.Lstat(name); !os.IsNotExist(err) {
			m.t.Errorf("%s is there (%v), want it gone", name, err)
		}
	}
}

func (m *member) waitsFor(what string) {
	m.t.Helper()
	eventually(m.t, "the page waits for "+what, func() bool {
		page := m.page()
		return page.State == etcdpage.StateTrying && page.Waits == what
	})
}

func (m *member) tries(id string, s save, above int64) {
	m.t.Helper()
	page := m.await(etcdpage.StateTried)
	highest := max(above, s.revision)
	if page.Word != id || page.Waits != "go" || page.Failed != "" || page.Tried == nil {
		m.t.Fatalf("the page says %+v, want what was tried for the word %s", page, id)
	}
	want := etcdpage.Trial{Cluster: m.cluster(id), Revision: s.revision, Bump: highest + aBillion - s.revision, Keys: int64(len(s.keys)), Took: page.Tried.Took}
	if *page.Tried != want || want.Took < 1 || want.Took > int64(within.Seconds()) {
		m.t.Errorf("the page says %+v, want %+v, in seconds", page.Tried, want)
	}
}

func (m *member) serves(id string, s save, above int64) {
	m.t.Helper()
	m.awaitReady()
	page := m.await(etcdpage.StateRuns)
	if page.Word != id && page.Word != "" || page.Cluster == nil || *page.Cluster != m.cluster(id) || page.Failed != "" || page.Tried != nil {
		m.t.Errorf("the page says %+v, want the cluster %s", page, m.cluster(id))
	}
	got, err := m.dial().Get(soon(m.t), "\x00", clientv3.WithFromKey())
	if err != nil {
		m.t.Fatal(err)
	}
	keys := map[string]string{}
	for _, kv := range got.Kvs {
		keys[string(kv.GetKey())] = string(kv.GetValue())
	}
	if cluster := etcdpage.ID(got.Header.GetClusterId()); cluster != m.cluster(id) || !maps.Equal(keys, s.keys) {
		m.t.Errorf("etcd of the cluster %s has %v, want of %s %v", cluster, keys, m.cluster(id), s.keys)
	}
	if begins := max(above, s.revision) + aBillion; got.Header.GetRevision() != begins {
		m.t.Errorf("etcd stands at the revision %d, want %d", got.Header.GetRevision(), begins)
	}
}

func (m *member) pausedYet() bool {
	_, err := os.Stat(filepath.Join(filepath.Dir(m.claim), "paused"))
	return err == nil
}

func (m *member) goesOn() {
	m.t.Helper()
	if err := os.WriteFile(filepath.Join(filepath.Dir(m.claim), "goes"), nil, 0o600); err != nil {
		m.t.Fatal(err)
	}
}

func (m *member) nothingRuns() {
	m.t.Helper()
	for _, line := range slices.Concat(m.launches(), m.recorded("restores")) {
		pid, err := strconv.Atoi(strings.Fields(line)[0])
		if err != nil {
			m.t.Fatal(err)
		}
		if syscall.Kill(pid, 0) == nil {
			m.t.Errorf("a program of the trial runs: %s", line)
		}
	}
}

func (m *member) noEtcdsMet() {
	m.t.Helper()
	if met := m.recorded("beside"); len(met) > 0 {
		m.t.Errorf("etcds ran at one moment: %q", met)
	}
}

func (m *member) isDown() {
	m.t.Helper()
	for _, address := range []string{m.client, strings.TrimPrefix(m.cfg.Etcd[6], "--listen-peer-urls="), m.etcd} {
		_, host, _ := strings.Cut(address, "://")
		if conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(m.t.Context(), "tcp", host); err == nil {
			_ = conn.Close()
			m.t.Errorf("somebody listens at %s, want none while etcd does not run", address)
		}
	}
	m.says(livePath, http.StatusOK)
	m.says(readyPath, http.StatusServiceUnavailable)
	m.says(metricsPath, http.StatusServiceUnavailable)
}

func TestASaveIsTriedAndStartsItsClusterWithGo(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.stands("etcd", alone+runs, testetcd.EngineBinary(t))
	m.stands("etcdutl", waits+restores, testetcd.EngineBinary(t))
	m.cfg.Etcd = append(m.cfg.Etcd, "--quota-backend-bytes=67108864")
	m.say(written(s.word(wordA, false)))
	m.start()

	m.waitsFor("the download of the save")
	m.isDown()
	m.unchanged(nil)
	file := m.fetch(wordA, s.raw)
	m.waitsFor("the restore of the save")
	if page := m.page(); page.Word != wordA || page.Cluster != nil {
		t.Errorf("the page says %+v, want the word and no data", page)
	}
	m.isDown()
	m.goesOn()
	eventually(t, "the trial ends", func() bool {
		m.isDown()
		return m.page().State != etcdpage.StateTrying
	})
	m.tries(wordA, s, 0)
	m.isDown()
	said := strings.Join(m.recorded("output"), "")
	for _, by := range []string{"restored snapshot", "ready to serve client requests"} {
		if !strings.Contains(said, by) {
			t.Errorf("the container's log lacks %q, want what the trial's programs say:\n%s", by, said)
		}
	}
	m.isGone(file)
	m.nothingRuns()
	if own := sums(t, m.cfg.Own); len(own) > 0 {
		t.Errorf("the pod's own directory holds %v, want no note of a word that waits for go", own)
	}

	m.say(written(s.word(wordA, true)))
	m.serves(wordA, s, 0)
	m.noted(m.claim, wordA)
	m.noted(m.cfg.Own, wordA)
	m.isGone(m.trialOf(wordA), filepath.Join(m.claim, "etcd.aside"))
	m.noEtcdsMet()
	launches := m.launches()
	if len(launches) != 2 || !strings.HasSuffix(launches[1], strings.Join(m.cfg.Etcd[1:], " ")+" --initial-cluster-state=existing\n") {
		t.Errorf("etcd started as %q, want the trial's and the one that serves", launches)
	}
}

func TestATrialsEtcdHasTheHelpersOwnFlagsAndNoVariableOfEtcds(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	for _, port := range []int{etcdpage.PortTrialClients, etcdpage.PortTrialPeers} {
		address := loopback(port).Host
		var held net.PacketConn
		eventually(t, "no other run of this test has "+address, func() bool {
			var err error
			held, err = (&net.ListenConfig{}).ListenPacket(t.Context(), "udp", address)
			return err == nil
		})
		t.Cleanup(func() { _ = held.Close() })
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", address)
		if err != nil {
			t.Fatalf("another program has the address %s of a trial: %v", address, err)
		}
		_ = l.Close()
	}
	m := newMember(t)
	m.stands("etcd", alone+runs, testetcd.EngineBinary(t))
	m.cfg.Etcd = append(m.cfg.Etcd, "--quota-backend-bytes", "67108864")
	m.fetch(wordA, s.raw)
	m.say(written(s.word(wordA, false)))
	m.spawn(nil, "ETCD_PEER_CERT_FILE=/peer/tls.crt", "ETCD_LISTEN_PEER_URLS=https://0.0.0.0:2380", "GOMEMLIMIT=1GiB")
	m.tries(wordA, s, 0)

	launches := m.launches()
	if len(launches) != 1 {
		t.Fatalf("etcd started as %q, want the trial's alone", launches)
	}
	pid, line, _ := strings.Cut(strings.TrimSpace(launches[0]), " ")
	peer := strings.TrimPrefix(m.cfg.Etcd[7], "--initial-advertise-peer-urls=")
	want := "--name=cp-etcd-0 --data-dir=" + m.trialOf(wordA) + "/restored" +
		" --listen-client-urls=http://127.0.0.1:2384 --advertise-client-urls=http://127.0.0.1:2384 --listen-peer-urls=http://127.0.0.1:2385" +
		" --initial-advertise-peer-urls=" + peer + " --initial-cluster-state=existing --quota-backend-bytes=67108864"
	if line != want {
		t.Errorf("the trial's etcd started as\n%s\nwant\n%s", line, want)
	}
	t.Logf("the trial's etcd started as %s", line)
	var given []string
	for _, variable := range m.recorded("env." + pid) {
		if strings.HasPrefix(variable, "ETCD_") || strings.HasPrefix(variable, "GOMEMLIMIT") {
			given = append(given, variable)
		}
	}
	if !slices.Equal(given, []string{"GOMEMLIMIT=1GiB\n"}) {
		t.Errorf("the trial's etcd got %q, want the helper's environment without etcd's variables", given)
	}
	restores := m.recorded("restores")
	wantRestore := " snapshot restore " + filepath.Join(m.claim, "fetch", wordA+".db") + " --data-dir=" + m.trialOf(wordA) + "/restored" +
		" --name=cp-etcd-0 --initial-cluster=cp-etcd-0=" + peer + " --initial-advertise-peer-urls=" + peer +
		" --initial-cluster-token=" + controlPlane + "-" + wordA + " --bump-revision=1000000000 --mark-compacted\n"
	if len(restores) != 1 || !strings.HasSuffix(restores[0], wantRestore) {
		t.Errorf("etcdutl ran as %q, want %q", restores, wantRestore)
	}
}

func TestASaveReplacesTheDataThatItsWordGivesUp(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.stands("etcd", alone+runs, testetcd.EngineBinary(t))
	m.stands("etcdutl", waits+restores, testetcd.EngineBinary(t))
	m.times.serve = 10 * time.Second
	m.write("etcd.aside/member/snap/db", "older")
	m.born()
	m.put()
	etcd, aside := filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, "etcd.aside")
	older := sums(t, aside)
	m.fetch(wordB, s.raw)
	word := s.word(wordB, false)
	word.GiveUp = new(m.cluster(wordA))
	m.say(written(word))

	m.waitsFor("etcd's end")
	m.says(readyPath, http.StatusServiceUnavailable)
	if page := m.page(); page.Word != wordB || page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
		t.Errorf("the page says %+v, want the word and the cluster %s that it gives up", page, m.cluster(wordA))
	}
	while, cancel := context.WithTimeout(t.Context(), m.times.serve)
	defer cancel()
	if _, err := m.dial().Get(while, "/held"); err != nil {
		t.Errorf("etcd answers %v while it serves on, want the key", err)
	}
	m.waitsFor("the restore of the save")
	before := sums(t, etcd)
	m.goesOn()
	m.tries(wordB, s, 0)
	m.isDown()
	if page := m.page(); page.Cluster == nil || *page.Cluster != m.cluster(wordA) {
		t.Errorf("the page says %+v, want the cluster %s whose data lies there until go", page, m.cluster(wordA))
	}
	if after := sums(t, etcd); !maps.Equal(before, after) || !maps.Equal(older, sums(t, aside)) {
		t.Errorf("before go etcd's directory held\n%v\nand holds\n%v, and what was set aside\n%v", before, after, sums(t, aside))
	}

	word.Go = true
	m.say(written(word))
	m.serves(wordB, s, 0)
	m.noted(m.claim, wordA, wordB)
	m.noted(m.cfg.Own, wordA, wordB)
	m.isGone(m.trialOf(wordB))
	if after := sums(t, aside); !maps.Equal(after, moved(before, etcd, aside)) {
		t.Errorf("set aside lies\n%v\nwant\n%v", after, moved(before, etcd, aside))
	}
	m.noEtcdsMet()
	if page, code := m.stop(); code != exitTold || page.Ended.Who != etcdpage.EndedHelper {
		t.Errorf("the helper ended with %d and %+v, want its first end since it began", code, page.Ended)
	}
}

func TestAWordWhoseGoCameWithItIsTriedFirst(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.fetch(wordA, s.raw)
	m.say(written(s.word(wordA, true)))
	m.start()
	m.serves(wordA, s, 0)
	if launches := m.launches(); len(launches) != 2 || !strings.Contains(launches[0], "etcd.trial-"+wordA) {
		t.Errorf("etcd started as %q, want the trial's before the one that serves", launches)
	}
}

func TestEmptyReplacesTheDataThatItGivesUp(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.stands("etcd", alone+runs, testetcd.EngineBinary(t))
	m.born()
	m.put()
	word := etcdpage.Word{ID: wordB, From: etcdpage.FromEmpty, GiveUp: new(m.cluster(wordA))}
	m.say(written(word))
	page := m.await(etcdpage.StateTried)
	if want := (etcdpage.Trial{Cluster: m.cluster(wordB)}); page.Tried == nil || *page.Tried != want || page.Cluster == nil || *page.Cluster != m.cluster(wordA) || page.Waits != "go" {
		t.Errorf("the page says %+v, want %+v tried over the cluster %s", page, want, m.cluster(wordA))
	}
	etcd, aside := filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, "etcd.aside")
	before := sums(t, m.claim)
	time.Sleep(5 * m.times.look)
	m.unchanged(before)

	word.Go = true
	m.say(written(word))
	m.awaitReady()
	if page := m.page(); page.Cluster == nil || *page.Cluster != m.cluster(wordB) {
		t.Errorf("the page says %+v, want the cluster %s", page, m.cluster(wordB))
	}
	if got, err := m.dial().Get(soon(t), "", clientv3.WithPrefix()); err != nil || len(got.Kvs) > 0 || etcdpage.ID(got.Header.GetClusterId()) != m.cluster(wordB) {
		t.Errorf("etcd answers %v, %v, want no key and the cluster %s", got, err, m.cluster(wordB))
	}
	want := moved(lacking(before, filepath.Join(m.claim, noteFile)), etcd, aside)
	if after := lacking(sums(t, m.claim), etcd, filepath.Join(m.claim, noteFile)); !maps.Equal(after, want) {
		t.Errorf("beside etcd's directory lies\n%v\nwant\n%v", after, want)
	}
	m.noted(m.claim, wordA, wordB)
	m.noEtcdsMet()
}

func TestNoSaveIsRestoredTwice(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.fetch(wordA, s.raw)
	m.say(written(s.word(wordA, true)))
	m.start()
	m.serves(wordA, s, 0)
	for _, lost := range [][]string{nil, {filepath.Join(m.cfg.Own, noteFile)}, {filepath.Join(m.claim, noteFile)}} {
		m.stop()
		m.remove(lost...)
		m.fetch(wordA, s.raw)
		m.start()
		m.serves(wordA, s, 0)
	}
	m.stop()
	launches, restores := len(m.launches()), len(m.recorded("restores"))
	m.remove(filepath.Join(m.claim, "etcd"), filepath.Join(m.claim, noteFile))
	m.start()
	page := m.await(etcdpage.StateNoData)
	time.Sleep(5 * m.times.look)
	if now := m.launches(); page.Word != wordA || len(now) != launches || restores != 1 || len(m.recorded("restores")) != 1 {
		t.Errorf("the page says %+v, etcd started as %q and %d saves were restored, want one restore in all", page, now[launches:], len(m.recorded("restores")))
	}
}

func TestASecondWordForTheSameSaveBeginsAboveTheFirstLife(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.fetch(wordA, s.raw)
	m.say(written(s.word(wordA, true)))
	m.start()
	m.serves(wordA, s, 0)
	put, err := m.dial().Put(soon(t), "/registry/first", "life")
	if err != nil {
		t.Fatal(err)
	}
	first := put.Header.GetRevision()

	m.fetch(wordB, s.raw)
	word := s.word(wordB, false)
	word.GiveUp, word.Above = new(m.cluster(wordA)), first
	m.say(written(word))
	m.tries(wordB, s, first)
	word.Go = true
	m.say(written(word))
	m.serves(wordB, s, first)
	if answer := <-m.dial().Watch(soon(t), "/registry/", clientv3.WithPrefix(), clientv3.WithRev(first)); answer.CompactRevision == 0 {
		t.Errorf("a watch from the revision %d of the first life gets %+v, want it told that it is compacted", first, answer)
	}
}

func (m *member) fails(id string, says ...string) {
	m.t.Helper()
	page := m.await(etcdpage.StateFailed)
	for _, part := range says {
		if !strings.Contains(page.Failed, part) {
			m.t.Errorf("the page says %q, want %q in it", page.Failed, part)
		}
	}
	if page.Word != id || page.Waits != "another word, or none" || page.Tried != nil {
		m.t.Errorf("the page says %+v, want the word %s and that it waits for another", page, id)
	}
	m.isDown()
	m.nothingRuns()
	m.isGone(m.trialOf(id))
}

func TestATrialThatFailsLeavesTheVolumeAsItWas(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	changed := slices.Clone(s.raw)
	changed[len(changed)/2] ^= 1
	empty := func(t *testing.T) []byte {
		m := newMember(t)
		m.born()
		stream, err := m.dial().Snapshot(soon(t))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(stream)
		if err := errors.Join(err, stream.Close()); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	takes := func(m *member) int {
		l, err := (&net.ListenConfig{}).Listen(m.t.Context(), "tcp", loopback(m.trial.Peers).Host)
		if err != nil {
			m.t.Fatal(err)
		}
		m.t.Cleanup(func() { _ = l.Close() })
		return m.trial.Peers
	}
	for _, c := range []struct {
		name     string
		etcd     string
		etcdutl  string
		with     func(*member)
		raw      func(*testing.T) []byte
		sum      string
		above    int64
		says     []string
		restores int
	}{
		{name: "a byte of the save is another", raw: func(*testing.T) []byte { return changed }, sum: s.sum, says: []string{"the restore of the save: Error: expected sha256 "}, restores: 1},
		{name: "a byte of a save without a sum is another", raw: func(*testing.T) []byte { return changed }, says: []string{"the restore of the save: Error: expected sha256 "}, restores: 1},
		{name: "the save ends in another sum", sum: strings.Repeat("0", 64), says: []string{"the SHA-256 " + s.sum, strings.Repeat("0", 64)}},
		{name: "the save is shorter than a sum", raw: func(*testing.T) []byte { return []byte("short") }, sum: s.sum, says: []string{"the SHA-256 73686f7274,"}},
		{name: "the save is no database", raw: func(*testing.T) []byte { return []byte(strings.Repeat("no database", 700)) }, says: []string{"the revision of the save: Error: ", "file size too small 7700"}},
		{name: "the save has no key", raw: empty, says: []string{"no key"}},
		{name: "etcd has no revision so high", above: 1<<63 - 1, says: []string{"no revision 1000000000 above 9223372036854775807"}},
		{name: "the volume has not the room", with: func(m *member) {
			m.free = func(string) (uint64, error) { return uint64(len(s.raw)) + 255_999_000, nil }
		}, says: []string{"lacks 1000 bytes of the " + strconv.Itoa(len(s.raw)+256_000_000)}},
		{name: "the room cannot be told", with: func(m *member) {
			m.free = func(string) (uint64, error) { return 0, errors.New("input/output error") }
		}, says: []string{"the free room of the volume: input/output error"}},
		{name: "the restore fills the disk", etcdutl: `mkdir -p "$DIR/claim/etcd.trial-` + wordB + `/restored/member" && echo half > "$DIR/claim/etcd.trial-` + wordB + `/restored/member/db"
echo 'Error: write db: no space left on device' >&2
exit 1`, says: []string{"the restore of the save: Error: write db: no space left on device"}, restores: 1},
		{name: "the restore ends without a word", etcdutl: `kill -9 $$`, says: []string{"the restore of the save: signal: killed"}, restores: 1},
		{name: "the restore makes another cluster", etcdutl: `exec "$ETCDUTL" "$@" --initial-cluster-token=another`, says: []string{"the restored data is of the cluster "}, restores: 1},
		{name: "the restore makes nothing", etcdutl: `exit 0`, says: []string{"the restored log holds no data"}, restores: 1},
		{name: "the facts cannot be written", etcdutl: `mkdir "$DIR/claim/etcd.trial-` + wordB + `/trial.json.new"
` + restores, says: []string{"trial.json"}, restores: 1},
		{name: "another program has a port of the trial", with: func(m *member) { takes(m) }, says: []string{"etcd on what was restored: ", "address already in use"}, restores: 1},
		{name: "the trial's etcd ends in a panic", etcd: `echo '{"level":"panic","msg":"failed to recover"}' >&2
echo 'panic: failed to recover, and why' >&2
echo 'goroutine 1 [running]:' >&2
exit 2`, says: []string{"etcd on what was restored: panic: failed to recover, and why"}, restores: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.log(oneEntry)
			if c.etcd != "" {
				m.stands("etcd", c.etcd, testetcd.EngineBinary(t))
			}
			if c.etcdutl != "" {
				m.stands("etcdutl", c.etcdutl, testetcd.EngineBinary(t))
			}
			if c.with != nil {
				c.with(m)
			}
			raw := s.raw
			if c.raw != nil {
				raw = c.raw(t)
			}
			m.fetch(wordB, raw)
			before := sums(t, m.claim)
			m.say(written(etcdpage.Word{ID: wordB, From: etcdpage.FromSnapshot, Source: "a/key", SHA256: c.sum, Above: c.above, GiveUp: new(inLog), Go: true}))
			m.start()
			m.fails(wordB, c.says...)
			time.Sleep(5 * m.times.look)
			m.fails(wordB, c.says...)
			m.unchanged(before)
			if got := m.recorded("restores"); len(got) != c.restores {
				t.Errorf("etcdutl ran as %q, want %d runs", got, c.restores)
			}
		})
	}
}

func TestADownloadEndsInItsSaveOrInItsOwnLine(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.write("fetch/"+wordB+".db.part", "half")
	m.say(written(s.word(wordA, false)))
	m.start()
	m.waitsFor("the download of the save")
	m.hands(wordA+".failed", "the store answers 403:\nno access\n")
	m.fails(wordA, "the download of the save: the store answers 403: no access")

	m.say(written(s.word(wordB, false)))
	m.waitsFor("the download of the save")
	m.fetch(wordA, s.raw)
	time.Sleep(5 * m.times.look)
	m.waitsFor("the download of the save")
	m.fetch(wordB, s.raw)
	m.tries(wordB, s, 0)
	if _, err := os.Stat(filepath.Join(m.claim, "fetch", wordA+".db")); err != nil {
		t.Errorf("the save of a word that was not tried: %v, want it left to the agent", err)
	}
	if restores := m.recorded("restores"); len(restores) != 1 || !strings.Contains(restores[0], wordB+".db ") {
		t.Errorf("etcdutl ran as %q, want it for the last word alone", restores)
	}
}

func TestATrialThatHangsIsEndedAtItsBound(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	silent := func(m *member) {
		l, err := (&net.ListenConfig{}).Listen(m.t.Context(), "tcp", loopback(m.trial.Clients).Host)
		if err != nil {
			m.t.Fatal(err)
		}
		m.t.Cleanup(func() { _ = l.Close() })
	}
	for _, c := range []struct {
		name, etcd, etcdutl string
		with                func(*member)
	}{
		{"a restore", runs, sleeps, func(*member) {}},
		{"an etcd that never listens", sleeps, restores, func(*member) {}},
		{"an etcd that never answers", sleeps, restores, silent},
		{"an etcd that does not end", "trap '' TERM\n" + paused + "\nwhile :; do sleep 0.1; done", restores, func(m *member) { m.trialAnswers(m.cluster(wordA), 5) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMember(t)
			m.stands("etcd", c.etcd, testetcd.EngineBinary(t))
			m.stands("etcdutl", c.etcdutl, testetcd.EngineBinary(t))
			c.with(m)
			m.log(oneEntry)
			m.times.trial, m.times.keys = 4*time.Second, 500*time.Millisecond
			word := s.word(wordA, false)
			word.GiveUp = new(inLog)
			m.fetch(wordA, s.raw)
			before := sums(t, m.claim)
			m.say(written(word))
			m.start()
			m.fails(wordA, "the trial took longer than an hour")
			m.unchanged(before)
		})
	}
}

func TestTheNextWordIsTriedAfterOneThatHung(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.stands("etcdutl", `case "$*" in *`+wordA+`*) `+sleeps+`;; esac
`+restores, testetcd.EngineBinary(t))
	m.times.trial = 20 * time.Second
	m.fetch(wordA, s.raw)
	m.fetch(wordB, s.raw)
	m.say(written(s.word(wordA, false)))
	m.start()
	m.fails(wordA, "longer than an hour")
	m.say("")
	m.await(etcdpage.StateNoData)
	m.say(written(s.word(wordA, false)))
	m.waitsFor("the restore of the save")
	m.say(written(s.word(wordB, false)))
	m.tries(wordB, s, 0)
}

func TestAWordThatIsTakenOffEndsItsTrialAndTheMemberRunsOn(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	atPause := func(m *member) { eventually(m.t, "the program has come to its pause", m.pausedYet) }
	onTrial := func(script string) string { return "case \"$*\" in *etcd.trial-*) " + script + ";; esac\n" + runs }
	for _, c := range []struct {
		name, etcd, etcdutl string
		during              func(*member)
	}{
		{"during the download", runs, restores, func(m *member) { m.waitsFor("the download of the save") }},
		{"while the save is read", runs, restores, func(m *member) {
			m.write("fetch/"+wordB+".db.wait", "")
			m.fetch(wordB, s.raw)
			m.waitsFor("the revision of the save")
			time.Sleep(100 * time.Millisecond)
		}},
		{"while the restore runs", runs, pauses, func(m *member) { m.fetch(wordB, s.raw); atPause(m) }},
		{"while the trial's etcd runs", onTrial(paused + "; " + sleeps), restores, func(m *member) { m.fetch(wordB, s.raw); atPause(m) }},
		{"once it is tried", runs, restores, func(m *member) { m.fetch(wordB, s.raw); m.tries(wordB, s, 0) }},
	} {
		for _, other := range []bool{false, true} {
			name := c.name
			if other {
				name += ", and another that does not hold"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				m := newMember(t)
				m.stands("etcd", alone+c.etcd, testetcd.EngineBinary(t))
				m.stands("etcdutl", c.etcdutl, testetcd.EngineBinary(t))
				m.born()
				m.put()
				word := s.word(wordB, false)
				word.GiveUp = new(m.cluster(wordA))
				m.say(written(word))
				m.waitsFor("the download of the save")
				before := sums(t, filepath.Join(m.claim, "etcd"))
				c.during(m)
				if other {
					m.say(written(s.word("another", true)))
					if page := m.await(etcdpage.StateFailed); page.Word != "another" {
						t.Errorf("the page says %+v, want the word that came", page)
					}
				} else {
					m.say("")
				}
				eventually(t, "the trial is gone", func() bool {
					_, err := os.Lstat(m.trialOf(wordB))
					return os.IsNotExist(err)
				})
				if other {
					m.isDown()
					m.nothingRuns()
					if after := sums(t, filepath.Join(m.claim, "etcd")); !maps.Equal(before, after) {
						t.Errorf("etcd's directory held\n%v\nand holds\n%v", before, after)
					}
					m.say("")
				}
				m.awaitReady()
				if got, err := m.dial().Get(soon(t), "/held"); err != nil || len(got.Kvs) != 1 || etcdpage.ID(got.Header.GetClusterId()) != m.cluster(wordA) {
					t.Errorf("etcd answers %v, %v, want the member's own data", got, err)
				}
				m.noted(m.claim, wordA)
				m.isGone(filepath.Join(m.claim, "etcd.aside"))
				m.noEtcdsMet()
			})
		}
	}
}

func TestAWordThatCannotBeReadForAMomentEndsNoTrial(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.stands("etcdutl", paused+"\n"+waits+restores, testetcd.EngineBinary(t))
	m.fetch(wordA, s.raw)
	m.say(written(s.word(wordA, false)))
	m.start()
	eventually(t, "the restore has begun", m.pausedYet)
	m.hides()
	time.Sleep(20 * m.times.hurry)
	m.say(written(s.word(wordA, false)))
	m.goesOn()
	m.tries(wordA, s, 0)
	if restores := m.recorded("restores"); len(restores) != 1 {
		t.Errorf("etcdutl ran as %q, want the one trial to go on", restores)
	}
}

func TestAHelperThatIsToldToEndDuringATrialCutsItAndDeletesNothing(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	m := newMember(t)
	m.stands("etcdutl", "trap '' TERM\n"+strings.Replace(pauses, sleeps, "while :; do sleep 0.1; done", 1), testetcd.EngineBinary(t))
	m.fetch(wordA, s.raw)
	m.say(written(s.word(wordA, true)))
	p := m.spawn(&m.trial)
	eventually(t, "the save is restored", m.pausedYet)
	before, told := sums(t, m.claim), time.Now()
	if err := p.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	closes(t, "the helper ends", p.done)
	if code, took := p.ProcessState.ExitCode(), time.Since(told); code != 143 || took > 20*time.Second {
		t.Errorf("the helper ended with %d after %s, want 143 without a wait for the program, since a pod has 45 s", code, took)
	}
	m.unchanged(before)
	m.nothingRuns()
	raw, err := os.ReadFile(p.end)
	if err != nil {
		t.Fatal(err)
	}
	var page etcdpage.Page
	if err := json.Unmarshal(raw, &page); err != nil || page.State != etcdpage.StateTrying || page.Word != wordA || page.Ended == nil || page.Ended.Who != etcdpage.EndedHelper || page.Waits != "the restore of the save" {
		t.Errorf("the termination message is %s, %v, want the page of that moment and the end", raw, err)
	}

	m.stands("etcdutl", restores, testetcd.EngineBinary(t))
	m.start()
	m.serves(wordA, s, 0)
}

type counts struct {
	etcdserverpb.UnimplementedKVServer
	cluster etcdpage.ID
	keys    int64
	began   func() bool
	mu      sync.Mutex
	asked   []string
}

func (c *counts) Range(_ context.Context, r *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, fmt.Sprintf("%q to %q, count %t, serializable %t", r.GetKey(), r.GetRangeEnd(), r.GetCountOnly(), r.GetSerializable()))
	if len(c.asked) < 3 || !c.began() {
		return nil, errors.New("not yet")
	}
	return &etcdserverpb.RangeResponse{Header: &etcdserverpb.ResponseHeader{ClusterId: uint64(c.cluster)}, Count: c.keys}, nil
}

func (m *member) trialAnswers(cluster etcdpage.ID, keys int64) *counts {
	m.t.Helper()
	l, err := (&net.ListenConfig{}).Listen(m.t.Context(), "tcp", loopback(m.trial.Clients).Host)
	if err != nil {
		m.t.Fatal(err)
	}
	answers, server := &counts{cluster: cluster, keys: keys, began: m.pausedYet}, grpc.NewServer()
	etcdserverpb.RegisterKVServer(server, answers)
	go func() { _ = server.Serve(l) }()
	m.t.Cleanup(server.Stop)
	return answers
}

func TestATrialsEtcdAnswersForItsClusterHasAKeyAndEndsWell(t *testing.T) {
	t.Parallel()
	s := aSave(t)
	for _, c := range []struct {
		name  string
		etcd  string
		other bool
		keys  int64
		says  string
	}{
		{"another cluster", sleeps, true, 5, "an etcd of the cluster 0dff9075b40debe6 answers"},
		{"no key", sleeps, false, 0, "the restored database holds no key"},
		{"an end that it did not come to by the signal", `trap 'echo "{\"level\":\"fatal\",\"msg\":\"failed to commit tx\",\"error\":\"input/output error\"}" >&2; exit 1' TERM
while :; do sleep 0.05; done`, false, 5, "the end of the trial's etcd: failed to commit tx: input/output error"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := memberOn(t, "127.0.0.1", paused+"\n"+c.etcd, testetcd.EngineBinary(t))
			cluster := m.cluster(wordA)
			if c.other {
				cluster = inLog
			}
			answers := m.trialAnswers(cluster, c.keys)
			m.fetch(wordA, s.raw)
			m.say(written(s.word(wordA, true)))
			m.start()
			m.fails(wordA, c.says)
			answers.mu.Lock()
			defer answers.mu.Unlock()
			if want := `"\x00" to "\x00", count true, serializable false`; len(answers.asked) < 3 || answers.asked[0] != want {
				t.Errorf("etcd was asked %q, want %s until it answers", answers.asked, want)
			}
		})
	}
}
