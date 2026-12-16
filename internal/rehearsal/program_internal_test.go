// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/testetcd"
)

const (
	markKey   = "/lodia.io/backups/5e1f7c3a-0000-4000-8000-0000000000b1"
	markValue = "5e1f7c3a-0000-4000-8000-0000000000b1"
	restoreAs = "REHEARSAL_TEST_RESTORE"
	triesFile = "REHEARSAL_TEST_TRIES"
	etcdAs    = "REHEARSAL_TEST_ETCD"
	liveAt    = "REHEARSAL_TEST_LIVE"
)

func TestMain(m *testing.M) {
	switch os.Getenv(etcdAs) {
	case "killed":
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		time.Sleep(time.Hour)
	case "silent":
		time.Sleep(time.Hour)
	case "ends-on-the-live-dial":
		os.Exit(etcdThatEndsOnTheLiveDial())
	}
	if mode := os.Getenv(restoreAs); mode != "" {
		os.Exit(fakeRestore(mode, os.Args[1]))
	}
	os.Exit(m.Run())
}

func etcdThatEndsOnTheLiveDial() int {
	live, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", os.Getenv(liveAt))
	if err != nil {
		return 5
	}
	etcd := exec.CommandContext(context.Background(), os.Getenv(testetcd.BinaryEnv), os.Args[1:]...)
	etcd.Stdout, etcd.Stderr = os.Stdout, os.Stderr
	if err := etcd.Start(); err != nil {
		return 5
	}
	stopped := make(chan os.Signal, 1)
	signal.Notify(stopped, syscall.SIGTERM)
	dialed := make(chan struct{})
	go func() {
		if c, err := live.Accept(); err == nil {
			_ = c.Close()
		}
		close(dialed)
	}()
	select {
	case <-dialed:
	case <-stopped:
	}
	_ = etcd.Process.Kill()
	_ = etcd.Wait()
	return 2
}

func fakeRestore(mode, data string) int {
	tries := 1
	if file := os.Getenv(triesFile); file != "" {
		raw, _ := os.ReadFile(file)
		tries, _ = strconv.Atoi(string(raw))
		tries++
		_ = os.WriteFile(file, []byte(strconv.Itoa(tries)), 0o600)
	}
	if _, err := os.Stat(data); err == nil {
		fmt.Println(`level=fatal msg="the data directory was not emptied"`)
		return 7
	}
	restoring := `level=info msg="Restoring from base snapshot: Backup-1765000000/Full-00000000-00000042-1765000000.gz"`
	switch {
	case mode == "killed":
		fmt.Println(restoring)
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		time.Sleep(time.Hour)
	case mode == "slow":
		fmt.Println(restoring)
		time.Sleep(time.Hour)
	case mode == "restores", mode == "late" && tries >= 3:
		fmt.Println(restoring)
		_ = os.MkdirAll(filepath.Join(data, "member"), 0o700)
		return 0
	case mode == "nothing":
		fmt.Println(`level=info msg="No base snapshot found. Will do nothing."`)
		return 0
	case mode == "broken", mode == "late", mode == "mixed" && tries%2 == 0:
		fmt.Println(restoring)
		_ = os.MkdirAll(filepath.Join(data, "member"), 0o700)
		fmt.Println(`level=fatal msg="Failed to restore snapshot: failed to apply delta Incr-00000043-00000051-1765000300.gz: unexpected EOF"`)
		fmt.Print("goroutine 1 [running]")
		return 1
	case mode == "full":
		fmt.Println(restoring)
		_ = os.MkdirAll(filepath.Join(data, "member"), 0o700)
		fmt.Println(`level=fatal msg="Failed to restore snapshot: write /rehearsal/data/member/snap/db: no space left on device"`)
		fmt.Println("goroutine 1 [running]")
		return 1
	case mode == "sparse" && tries%2 == 1:
		fmt.Println(`level=info msg="No base snapshot found. Will do nothing."`)
		return 0
	case mode == "away", mode == "mixed", mode == "sparse":
		fmt.Println(`level=info msg="Finding latest set of snapshot to recover from..."`)
		fmt.Println(`level=fatal msg="failed to get latest snapshot: dial tcp 10.0.0.9:443: connect: connection refused"`)
		return 1
	}
	return 2
}

var nextPort = func() *atomic.Int32 {
	var n atomic.Int32
	n.Store(rand.Int32N(10000))
	return &n
}()

func freeURL(t *testing.T) string {
	t.Helper()
	for range 100 {
		address := net.JoinHostPort("127.0.0.1", strconv.Itoa(20000+int(nextPort.Add(1)%10000)))
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", address)
		if err != nil {
			continue
		}
		_ = l.Close()
		return "http://" + address
	}
	t.Fatal("no free port in 20000-29999")
	return ""
}

func testProgram(t *testing.T) program {
	t.Helper()
	binary := os.Getenv(testetcd.BinaryEnv)
	if binary == "" {
		t.Fatalf("%s is not set: `export %s=\"$(go run ./test/etcdbinary work/etcd)\"`", testetcd.BinaryEnv, testetcd.BinaryEnv)
	}
	return program{
		stdout: io.Discard, stderr: io.Discard,
		terminationLog: filepath.Join(t.TempDir(), "termination-log"),
		etcd:           binary,
		client:         freeURL(t), peer: freeURL(t), metrics: freeURL(t),
		every:       20 * time.Millisecond,
		startWithin: 30 * time.Second,
	}
}

func (p program) ran(t *testing.T, args ...string) (int, string) {
	t.Helper()
	return p.ranIn(t.Context(), t, args...)
}

func (p program) ranIn(ctx context.Context, t *testing.T, args ...string) (int, string) {
	t.Helper()
	code := p.run(ctx, args)
	words, err := os.ReadFile(p.terminationLog)
	if err != nil {
		t.Fatal(err)
	}
	return code, string(words)
}

func TestFetchTellsABrokenSetFromAStoreAwayAndFromNothing(t *testing.T) {
	for _, c := range []struct {
		mode, within string
		want         int
		words        string
	}{
		{"restores", "200ms", 0, "restored on try 1"},
		{"late", "1m", 0, "restored on try 3"},
		{"nothing", "200ms", exitFailed, "nothing is saved there: each of "},
		{"broken", "200ms", exitFailed, `found the snapshots and failed to restore them; the last: exit status 1: level=fatal msg="Failed to restore snapshot: failed to apply delta`},
		{"broken", "1ns", exitFailed, "each of 2 tries in "},
		{"away", "200ms", exitNoAnswer, `restored nothing; the last: exit status 1: level=fatal msg="failed to get latest snapshot: dial tcp 10.0.0.9:443: connect: connection refused"`},
		{"mixed", "200ms", exitNoAnswer, "restored nothing; the last: "},
		{"sparse", "200ms", exitNoAnswer, "restored nothing; the last: "},
		{"killed", "200ms", exitNoAnswer, "try 1 ended with signal: killed, which says nothing of the copy: " + `level=info msg="Restoring from base snapshot`},
		{"full", "200ms", exitNoAnswer, "restored nothing; the last: exit status 1: " + `level=fatal msg="Failed to restore snapshot: write /rehearsal/data/member/snap/db: no space left on device"`},
	} {
		t.Run(c.mode+" for "+c.within, func(t *testing.T) {
			p := testProgram(t)
			t.Setenv(restoreAs, c.mode)
			t.Setenv(triesFile, filepath.Join(t.TempDir(), "tries"))
			data := filepath.Join(t.TempDir(), "data")

			code, words := p.ran(t, "fetch", "--data", data, "--for", c.within, "--", os.Args[0], data)

			if code != c.want || !strings.Contains(words, c.words) {
				t.Errorf("fetch ended with %d and %q, want %d and words with %q", code, words, c.want, c.words)
			}
		})
	}
}

type step struct {
	key, value string
	deleted    bool
}

func put(key, value string) step { return step{key: key, value: value} }

func del(key string) step { return step{key: key, deleted: true} }

func base() []step {
	return []step{put("/registry/a", "1"), put("/registry/b", "1"), put("/registry/c", "1")}
}

func mark() step { return put(markKey, markValue) }

func createdSince(n int) []step {
	steps := make([]step, n)
	for i := range steps {
		steps[i] = put(fmt.Sprintf("/registry/k/%03d", i), "1")
	}
	return steps
}

func etcdOf(t *testing.T, steps ...step) *clientv3.Client {
	t.Helper()
	member := testetcd.Start(t, testetcd.Config{})
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{member.ClientURL}, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	write(t, c, steps...)
	return c
}

func write(t *testing.T, c *clientv3.Client, steps ...step) {
	t.Helper()
	for _, s := range steps {
		var err error
		if s.deleted {
			_, err = c.Delete(t.Context(), s.key)
		} else {
			_, err = c.Put(t.Context(), s.key, s.value)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func (p program) restored(t *testing.T, c *clientv3.Client) string {
	t.Helper()
	dir := t.TempDir()
	snapshot := filepath.Join(dir, "snapshot.db")
	stream, err := c.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(file, stream); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "data")
	etcdutl := filepath.Join(filepath.Dir(p.etcd), "etcdutl")
	if out, err := exec.CommandContext(t.Context(), etcdutl, "snapshot", "restore", snapshot, "--name", "rehearsal",
		"--initial-cluster", "rehearsal="+p.peer, "--initial-advertise-peer-urls", p.peer, "--data-dir", data).CombinedOutput(); err != nil {
		t.Fatalf("etcdutl snapshot restore: %v\n%s", err, out)
	}
	return data
}

func (p program) checked(t *testing.T, data string, more ...string) (int, string) {
	t.Helper()
	return p.ran(t, append([]string{"check", "--data", data, "--quota", strconv.Itoa(4 << 30), "--mark-key", markKey, "--mark-value", markValue}, more...)...)
}

func TestCheckHoldsTheLiveEtcdAgainstTheCopyByTheMarksRevision(t *testing.T) {
	for _, c := range []struct {
		name                string
		live, copied, after []step
		want                int
		words               string
	}{
		{name: "a good copy", live: append(base(), mark()), want: 0,
			words: "the mark came back at revision 5; 4 keys equal, 0 changed and 0 created since, 0 only in the copy"},
		{name: "a key changed since and one created since", live: append(base(), mark()), after: []step{put("/registry/a", "2"), put("/registry/d", "1")}, want: 0,
			words: "3 keys equal, 1 changed and 1 created since, 0 only in the copy"},
		{name: "a good copy with the second day's mark", live: append(base(), put(markKey, "yesterday"), put("/registry/a", "2"), mark()), want: 0,
			words: "the mark came back at revision 7; 4 keys equal, 0 changed and 0 created since, 0 only in the copy"},
		{name: "a write missing", live: append(base(), put("/registry/e", "1"), mark()), copied: append(base(), put("/pad", "1"), mark()), want: exitFailed,
			words: `1 keys of the live etcd did not come back as they were at revision 6: "/registry/e" is missing`},
		{name: "a write missing past a page of keys created since", live: append(base(), put("/registry/z", "1"), mark()), copied: append(base(), put("/pad", "1"), mark()), after: createdSince(150), want: exitFailed,
			words: `1 keys of the live etcd did not come back as they were at revision 6: "/registry/z" is missing`},
		{name: "a good copy past a page of keys created since", live: append(base(), put("/registry/z", "1"), mark()), after: createdSince(150), want: 0,
			words: "5 keys equal, 0 changed and 150 created since, 0 only in the copy"},
		{name: "a write lost and written over before the mark", live: []step{put("/registry/a", "1"), put("/registry/a", "1"), put("/registry/a", "1"), mark()},
			copied: []step{put("/registry/a", "1"), put("/pad", "1"), put("/registry/a", "1"), mark()}, want: exitFailed,
			words: `"/registry/a" is at revision 4, in the copy at 4`},
		{name: "an older write", live: append(base(), put("/registry/a", "2"), mark()), copied: append(base(), put("/pad", "1"), mark()), want: exitFailed,
			words: `"/registry/a" is at revision 5, in the copy at 2`},
		{name: "another value", live: append(base(), put("/registry/e", "live"), mark()), copied: append(base(), put("/registry/e", "copy"), mark()), want: exitFailed,
			words: `"/registry/e" holds another value in the copy`},
		{name: "a key created anew", live: append(base(), del("/registry/b"), put("/registry/b", "1"), mark()), copied: append(base(), put("/pad", "1"), put("/pad", "2"), mark()), want: exitFailed,
			words: `"/registry/b" was created at revision 6, in the copy at 3`},
		{name: "no mark", live: append(base(), mark()), copied: append(base(), put("/pad", "1")), want: exitFailed,
			words: "the mark " + markKey + " did not come back: the copy ends at revision 5"},
		{name: "another value of the mark", live: append(base(), mark()), copied: append(base(), put(markKey, "other")), want: exitFailed,
			words: `came back with "other", not "` + markValue + `"`},
		{name: "no mark, nor in the live etcd", live: base(), copied: append(base(), put("/pad", "1")), want: exitNoAnswer,
			words: "the live etcd does not hold the mark " + markKey},
		{name: "a live etcd without the mark", live: append(base(), put("/pad", "1")), copied: append(base(), mark()), want: exitNoAnswer,
			words: "the live etcd does not hold the mark " + markKey},
		{name: "a live etcd with another value of the mark at its revision", live: append(base(), put(markKey, "other")), copied: append(base(), mark()), want: exitNoAnswer,
			words: "the live etcd does not hold the mark " + markKey},
		{name: "a live etcd with the mark at another revision", live: append(base(), put("/pad", "1"), mark()), copied: append(base(), mark(), put("/pad", "1")), want: exitNoAnswer,
			words: "the live etcd holds the mark " + markKey + " at revision 6 and the copy at 5"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := testProgram(t)
			live := etcdOf(t, c.live...)
			copied := live
			if c.copied != nil {
				copied = etcdOf(t, c.copied...)
			}
			data := p.restored(t, copied)
			write(t, live, c.after...)

			code, words := p.checked(t, data, "--live", live.Endpoints()[0])

			if code != c.want || !strings.Contains(words, c.words) {
				t.Errorf("check ended with %d and %q, want %d and words with %q", code, words, c.want, c.words)
			}
		})
	}
}

type etcdThatLosesItsVolume struct {
	clientv3.KV
	after clientv3.KV
	asked int
}

func (e *etcdThatLosesItsVolume) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if e.asked++; e.asked > 1 {
		return e.after.Get(ctx, key, opts...)
	}
	return e.KV.Get(ctx, key, opts...)
}

func TestALiveEtcdThatLosesItsVolumeUnderTheComparisonSaysNothing(t *testing.T) {
	copied := etcdOf(t, append(base(), put("/registry/a", "2"), mark())...)
	live := &etcdThatLosesItsVolume{KV: copied, after: etcdOf(t, base()...)}
	f := checkFlags{markKey: markKey, markValue: markValue}
	came, err := copied.Get(t.Context(), markKey)
	if err != nil {
		t.Fatal(err)
	}

	code, words := against(t.Context(), copied, live, f, came, "")

	if want := "the live etcd lost the mark " + markKey + " while it was compared"; code != exitNoAnswer || words != want {
		t.Errorf("the comparison ended with %d and %q, want %d and %q", code, words, exitNoAnswer, want)
	}
}

type etcdThatGoesAway struct {
	clientv3.KV
	answers int
}

func (e *etcdThatGoesAway) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if e.answers--; e.answers < 0 {
		return nil, errors.New("injected: the live etcd went away")
	}
	return e.KV.Get(ctx, key, opts...)
}

func TestALiveEtcdThatGoesAwayDuringTheComparisonSaysNothing(t *testing.T) {
	copied := etcdOf(t, append(base(), put("/pad", "1"), mark())...)
	live := etcdOf(t, append(base(), put("/registry/e", "1"), mark())...)
	f := checkFlags{markKey: markKey, markValue: markValue}
	came, err := copied.Get(t.Context(), markKey)
	if err != nil {
		t.Fatal(err)
	}
	for answers, when := range []string{"before it", "under it", "before a lost key is said"} {
		code, words := against(t.Context(), copied, &etcdThatGoesAway{KV: live, answers: answers}, f, came, "")

		if code != exitNoAnswer || !strings.Contains(words, "the live etcd went away") {
			t.Errorf("a comparison whose live etcd goes away %s ended with %d and %q, want %d and that", when, code, words, exitNoAnswer)
		}
	}
}

func TestCheckSignsInToALiveEtcdThatDemandsACertificate(t *testing.T) {
	p := testProgram(t)
	files := testetcd.NewTLS(t)
	member := testetcd.Start(t, testetcd.Config{TLS: files})
	client, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	live, err := clientv3.New(clientv3.Config{Endpoints: []string{member.ClientURL}, DialTimeout: 5 * time.Second, Logger: zap.NewNop(), TLS: client})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	write(t, live, append(base(), mark())...)
	data := p.restored(t, live)

	code, words := p.checked(t, data, "--live", member.ClientURL, "--cacert", files.CACert, "--cert", files.Cert, "--key", files.Key)

	if code != 0 || !strings.Contains(words, "4 keys equal") {
		t.Errorf("check against a live etcd that demands a certificate ended with %d and %q, want 0 and 4 keys equal", code, words)
	}
}

func TestCheckComparesValuesOfAMebibytePastOnePage(t *testing.T) {
	p := testProgram(t)
	live := etcdOf(t)
	value := strings.Repeat("v", 1<<20)
	for i := range comparePage + 20 {
		write(t, live, put(fmt.Sprintf("/registry/configmaps/big/%03d", i), value))
	}
	write(t, live, mark())
	data := p.restored(t, live)

	code, words := p.checked(t, data, "--live", live.Endpoints()[0])

	if want := fmt.Sprintf("%d keys equal, 0 changed and 0 created since, 0 only in the copy", comparePage+21); code != 0 || !strings.Contains(words, want) {
		t.Errorf("check ended with %d and %q, want 0 and %q", code, words, want)
	}
}

func TestCheckRunsTheRestoresCleanupWithinItsBound(t *testing.T) {
	p := testProgram(t)
	source := etcdOf(t, mark())
	nodes := func(from, to int) {
		for start := from; start < to; start += 100 {
			var ops []clientv3.Op
			for i := start; i < min(start+100, to); i++ {
				ops = append(ops, clientv3.OpPut(fmt.Sprintf("/registry/minions/node-%05d", i), "{}"))
			}
			if _, err := source.Txn(t.Context()).Then(ops...).Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	nodes(0, 10239)
	within := p.restored(t, source)
	nodes(10239, 10240)
	over := p.restored(t, source)

	if code, words := p.checked(t, within, "--restore-cleanup"); code != 0 || !strings.Contains(words, "the restore's cleanup deletes 10239 keys") {
		t.Errorf("with 10,239 Nodes check ended with %d and %q, want 0 and the cleanup of 10239 keys", code, words)
	}
	p = testProgram(t)
	if code, words := p.checked(t, over, "--restore-cleanup"); code != exitFailed || !strings.Contains(words, "the restore's cleanup would delete 10240 keys") {
		t.Errorf("with 10,240 Nodes check ended with %d and %q, want %d and the bound", code, words, exitFailed)
	}
}

func TestAnEtcdThatEndsDuringAStepDoesNotStart(t *testing.T) {
	p := testProgram(t)
	data := p.restored(t, etcdOf(t, mark()))
	live := freeURL(t)
	p.etcd = os.Args[0]
	t.Setenv(etcdAs, "ends-on-the-live-dial")
	t.Setenv(liveAt, strings.TrimPrefix(live, "http://"))

	code, words := p.checked(t, data, "--live", live)

	if want := "the restored etcd ended: exit status 2"; code != exitNoStart || !strings.HasPrefix(words, want) {
		t.Errorf("check ended with %d and %q, want %d and %q", code, words, exitNoStart, want)
	}
}

func TestCheckSaysThatADatabaseThatDoesNotOpenDoesNotStart(t *testing.T) {
	p := testProgram(t)
	source := etcdOf(t, mark())
	data := p.restored(t, source)
	if err := os.WriteFile(filepath.Join(data, "member", "snap", "db"), []byte("cut short"), 0o600); err != nil {
		t.Fatal(err)
	}

	code, words := p.checked(t, data)

	if code != exitNoStart || !strings.HasPrefix(words, "the restored etcd ended: ") {
		t.Errorf("check ended with %d and %q, want %d and the end of the restored etcd", code, words, exitNoStart)
	}
}

func filledDir(t *testing.T) string {
	t.Helper()
	data := t.TempDir()
	if err := os.Mkdir(filepath.Join(data, "member"), 0o700); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestCheckTellsWhyItsEtcdDoesNotAnswer(t *testing.T) {
	for _, c := range []struct {
		name, etcd string
		data       func(t *testing.T) string
		want       int
		words      string
	}{
		{"killed", "killed", filledDir, exitNoAnswer, "the restored etcd ended: signal: killed"},
		{"silent", "silent", filledDir, exitNoStart, "the restored etcd did not answer within 1s"},
		{"nothing restored", "silent", func(t *testing.T) string { return t.TempDir() }, exitNoAnswer, "nothing is restored in "},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := testProgram(t)
			p.etcd, p.startWithin = os.Args[0], time.Second
			t.Setenv(etcdAs, c.etcd)

			code, words := p.checked(t, c.data(t))

			if code != c.want || !strings.HasPrefix(words, c.words) {
				t.Errorf("check ended with %d and %q, want %d and %q", code, words, c.want, c.words)
			}
		})
	}
}

func TestAStopAtTheEndOfTheWindowIsNoAnswer(t *testing.T) {
	for _, c := range []struct {
		name  string
		env   [2]string
		args  func(t *testing.T) []string
		words string
	}{
		{name: "fetch", env: [2]string{restoreAs, "slow"}, words: "stopped after 1 tries", args: func(t *testing.T) []string {
			data := filepath.Join(t.TempDir(), "data")
			return []string{"fetch", "--data", data, "--for", "100ms", "--", os.Args[0], data}
		}},
		{name: "check", env: [2]string{etcdAs, "silent"}, words: "stopped while the restored etcd started", args: func(t *testing.T) []string {
			return []string{"check", "--data", filledDir(t), "--quota", "1", "--mark-key", markKey, "--mark-value", markValue}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := testProgram(t)
			p.etcd = os.Args[0]
			t.Setenv(c.env[0], c.env[1])
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			code, words := p.ranIn(ctx, t, c.args(t)...)

			if code != exitNoAnswer || !strings.Contains(words, c.words) {
				t.Errorf("%s stopped ended with %d and %q, want %d and %q", c.name, code, words, exitNoAnswer, c.words)
			}
		})
	}
}

func TestTheWordsAreCutToWhatTheKubeletKeeps(t *testing.T) {
	p := program{stdout: io.Discard, stderr: io.Discard, terminationLog: filepath.Join(t.TempDir(), "termination-log")}
	long := strings.Repeat("a", maxWords-1) + "ї" + "tail"

	p.end(exitFailed, long)

	words, err := os.ReadFile(p.terminationLog)
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.Repeat("a", maxWords-1); string(words) != want {
		t.Errorf("the termination message has %d bytes ending in %q, want the %d before the rune that crosses %d", len(words), words[max(0, len(words)-4):], len(want), maxWords)
	}
}

func TestInstallCopiesTheRunningBinary(t *testing.T) {
	to := filepath.Join(t.TempDir(), "lodia")

	if err := install(to); err != nil {
		t.Fatal(err)
	}

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(to)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(to)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) || info.Mode().Perm()&0o111 != 0o111 {
		t.Errorf("install wrote %d bytes with mode %v, want the %d of the running binary, executable", len(got), info.Mode(), len(want))
	}
}
